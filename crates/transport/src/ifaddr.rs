//! IPv4 interface lookup using Linux routing netlink.

use rustix::net::{
    self, AddressFamily, RecvFlags, SendFlags, SocketType, netlink::SocketAddrNetlink,
};
use std::{io, net::Ipv4Addr};

const HEADER: usize = 16;
const ADDR_HEADER: usize = 8;
const RTM_NEWADDR: u16 = 20;
const NLMSG_ERROR: u16 = 2;
const NLMSG_DONE: u16 = 3;

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed netlink response")
}
fn u16_at(data: &[u8], offset: usize) -> io::Result<u16> {
    Ok(u16::from_ne_bytes(
        data.get(offset..offset + 2)
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?,
    ))
}
fn u32_at(data: &[u8], offset: usize) -> io::Result<u32> {
    Ok(u32::from_ne_bytes(
        data.get(offset..offset + 4)
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?,
    ))
}
fn aligned(n: usize) -> io::Result<usize> {
    n.checked_add(3).map(|v| v & !3).ok_or_else(invalid)
}

#[derive(Debug, PartialEq, Eq)]
enum Dump {
    More,
    Done,
    Found(Ipv4Addr),
}

// Parses complete netlink datagrams; every length is validated before slicing.
fn parse(data: &[u8], name: &[u8]) -> io::Result<Dump> {
    let mut pos = 0;
    while pos < data.len() {
        let remaining = data.get(pos..).ok_or_else(invalid)?;
        let len = usize::try_from(u32_at(remaining, 0)?).map_err(|_| invalid())?;
        if len < HEADER {
            return Err(invalid());
        }
        let msg = remaining.get(..len).ok_or_else(invalid)?;
        let kind = u16_at(msg, 4)?;
        match kind {
            NLMSG_DONE => {
                if u16_at(msg, 6)? & 0x10 != 0 {
                    return Err(io::Error::other("interrupted netlink dump"));
                }
                if msg.len() > HEADER {
                    let status = u32_at(msg, HEADER)? as i32;
                    if status != 0 {
                        return Err(io::Error::from_raw_os_error(
                            status.checked_neg().ok_or_else(invalid)?,
                        ));
                    }
                }
                return Ok(Dump::Done);
            }
            NLMSG_ERROR => {
                let status = u32_at(msg, HEADER)? as i32;
                if status != 0 {
                    return Err(io::Error::from_raw_os_error(
                        status.checked_neg().ok_or_else(invalid)?,
                    ));
                }
            }
            RTM_NEWADDR => {
                let body = msg.get(HEADER..).ok_or_else(invalid)?;
                if body.len() < ADDR_HEADER {
                    return Err(invalid());
                }
                if body[0] == 2 {
                    let mut label = None;
                    let mut local = None;
                    let mut address = None;
                    let mut attrs = &body[ADDR_HEADER..];
                    while !attrs.is_empty() {
                        let n = usize::from(u16_at(attrs, 0)?);
                        if n < 4 {
                            return Err(invalid());
                        }
                        let attr = attrs.get(..n).ok_or_else(invalid)?;
                        let value = &attr[4..];
                        match u16_at(attr, 2)? & 0x3fff {
                            3 => label = Some(value.strip_suffix(&[0]).unwrap_or(value)),
                            1 | 2 => {
                                let bytes: [u8; 4] = value
                                    .get(..4)
                                    .ok_or_else(invalid)?
                                    .try_into()
                                    .map_err(|_| invalid())?;
                                if u16_at(attr, 2)? & 0x3fff == 2 {
                                    local = Some(Ipv4Addr::from(bytes));
                                } else {
                                    address = Some(Ipv4Addr::from(bytes));
                                }
                            }
                            _ => {}
                        }
                        let step = aligned(n)?;
                        attrs = attrs.get(step..).ok_or_else(invalid)?;
                    }
                    if label == Some(name) {
                        if let Some(ip) = local.or(address) {
                            return Ok(Dump::Found(ip));
                        }
                    }
                }
            }
            _ => {}
        }
        let step = aligned(len)?;
        pos = pos.checked_add(step).ok_or_else(invalid)?;
        if pos > data.len() {
            return Err(invalid());
        }
    }
    Ok(Dump::More)
}

/// Resolve an interface name to its first IPv4 local address.
pub(crate) fn interface_ipv4(name: &str) -> io::Result<Ipv4Addr> {
    // rbus src/rtmessage/rtSocket.c:63-81: look up the interface's IPv4
    // address, and propagate a failure if the interface has no address.
    let name = name.as_bytes();
    let name = &name[..name.len().min(15)];
    let name = name.split(|b| *b == 0).next().unwrap_or_default();
    let fd = net::socket(AddressFamily::NETLINK, SocketType::RAW, None)?;
    net::connect(&fd, &SocketAddrNetlink::new(0, 0))?;
    let mut request = [0u8; 24];
    request[..4].copy_from_slice(&24u32.to_ne_bytes());
    request[4..6].copy_from_slice(&22u16.to_ne_bytes()); // RTM_GETADDR
    request[6..8].copy_from_slice(&0x301u16.to_ne_bytes()); // REQUEST | DUMP
    request[8..12].copy_from_slice(&1u32.to_ne_bytes());
    request[16] = 2; // AF_INET
    if net::send(&fd, &request, SendFlags::empty())? != request.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "short netlink request",
        ));
    }
    let mut buf = vec![0u8; 65536];
    loop {
        let (copied, total) = net::recv(&fd, &mut buf[..], RecvFlags::TRUNC)?;
        if total > buf.len() || copied == 0 {
            return Err(invalid());
        }
        match parse(&buf[..copied], name)? {
            Dump::Found(ip) => return Ok(ip),
            Dump::Done => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "interface has no IPv4 address",
                ));
            }
            Dump::More => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn attr(kind: u16, value: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&((4 + value.len()) as u16).to_ne_bytes());
        out.extend_from_slice(&kind.to_ne_bytes());
        out.extend_from_slice(value);
        out.resize((out.len() + 3) & !3, 0);
        out
    }
    fn message(kind: u16, body: &[u8]) -> Vec<u8> {
        let mut out = vec![0; 16];
        out[..4].copy_from_slice(&((16 + body.len()) as u32).to_ne_bytes());
        out[4..6].copy_from_slice(&kind.to_ne_bytes());
        out.extend_from_slice(body);
        out.resize((out.len() + 3) & !3, 0);
        out
    }
    #[test]
    fn parser_address_and_truncations() {
        let mut body = vec![2, 8, 0, 0, 1, 0, 0, 0];
        body.extend(attr(1, &[10, 0, 0, 2]));
        body.extend(attr(3, b"lo\0"));
        body.extend(attr(2, &[127, 0, 0, 1]));
        let msg = message(RTM_NEWADDR, &body);
        assert_eq!(
            parse(&msg, b"lo").unwrap(),
            Dump::Found(Ipv4Addr::LOCALHOST)
        );
        assert_eq!(parse(&msg, b"other").unwrap(), Dump::More);
        for n in 1..msg.len() {
            assert!(parse(&msg[..n], b"lo").is_err(), "length {n}");
        }
        let mut both = msg.clone();
        both.extend(message(NLMSG_DONE, &[]));
        assert_eq!(parse(&both, b"other").unwrap(), Dump::Done);
        assert!(parse(&message(NLMSG_ERROR, &(-22i32).to_ne_bytes()), b"lo").is_err());
        assert_eq!(
            parse(&message(NLMSG_ERROR, &0i32.to_ne_bytes()), b"lo").unwrap(),
            Dump::More
        );
    }
    #[test]
    fn loopback() {
        assert_eq!(interface_ipv4("lo").unwrap(), Ipv4Addr::LOCALHOST);
    }
    #[test]
    fn unknown_interface() {
        assert!(interface_ipv4("no_such_iface").is_err());
    }
}
