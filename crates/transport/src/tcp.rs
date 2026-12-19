//! TCP stream kind and C-compatible address resolution.

use crate::{Acceptor, BindError, BoxFuture, Stream, StreamKind, ifaddr::interface_ipv4};
use rbus_transport_api::Peer;
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
};
use tokio::net::{TcpListener, TcpSocket, TcpStream};

/// TCP transport using numeric addresses or IPv4 interface names.
#[derive(Debug, Default)]
pub struct TcpKind;

// rbus src/rtmessage/rtSocket.c:86-96: strtol accepts a decimal prefix,
// saturates at the signed long limits, then the result is converted to u16.
fn port_number(s: &str) -> u16 {
    let s = s.trim_start_matches(|c: char| c.is_ascii_whitespace());
    let (negative, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let mut n = 0u64;
    let limit = if negative {
        (i64::MAX as u64) + 1
    } else {
        i64::MAX as u64
    };
    for b in digits.bytes().take_while(u8::is_ascii_digit) {
        n = n
            .saturating_mul(10)
            .saturating_add(u64::from(b - b'0'))
            .min(limit);
    }
    if negative {
        (0u64.wrapping_sub(n)) as u16
    } else {
        n as u16
    }
}

fn resolve_address(
    address: &str,
    lookup: impl FnOnce(&str) -> io::Result<Ipv4Addr>,
) -> io::Result<SocketAddr> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid TCP address");
    // rbus src/rtmessage/rtSocket.c:193-210: split at the final colon and
    // limit the host to 127 bytes. C strings end at the first NUL.
    let address = address.split('\0').next().unwrap_or_default();
    let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
    if host.len() >= 128 {
        return Err(invalid());
    }
    // rbus src/rtmessage/rtSocket.c:38-52,210-250: the numeric predicate
    // tests the *first* character on every iteration, including for IPv6.
    let numeric =
        host.is_empty() || host.as_bytes()[0].is_ascii_digit() || host.bytes().all(|b| b == b'.');
    let ip = if numeric {
        host.parse::<IpAddr>().map_err(|_| invalid())?
    } else {
        IpAddr::V4(lookup(host)?)
    };
    Ok(SocketAddr::new(ip, port_number(port)))
}

struct TcpAcceptor(TcpListener);
impl TcpAcceptor {
    async fn accept_tcp(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, addr) = self.0.accept().await?;
        // rbus src/rtmessage/rtrouted.c:1876-1882: failure is nonfatal.
        let _ = stream.set_nodelay(true);
        Ok((stream, addr))
    }
}
impl Acceptor for TcpAcceptor {
    fn local_address(&self) -> String {
        self.0
            .local_addr()
            .expect("bound TCP listener has a local address")
            .to_string()
    }
    fn accept(&mut self) -> BoxFuture<'_, io::Result<(Box<dyn Stream>, Peer)>> {
        Box::pin(async move {
            let (stream, addr) = self.accept_tcp().await?;
            Ok((Box::new(stream) as Box<dyn Stream>, Peer::Tcp { addr }))
        })
    }
}
impl StreamKind for TcpKind {
    fn scheme(&self) -> &'static str {
        "tcp"
    }
    fn bind<'a>(&'a self, address: &'a str) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>> {
        Box::pin(async move {
            // rbus src/rtmessage/rtrouteBase.c:65-73,87-114: resolve before retryable binding.
            let addr = resolve_address(address, interface_ipv4).map_err(|error| BindError {
                error,
                retryable: false,
            })?;
            let bind = || -> io::Result<TcpListener> {
                let socket = if addr.is_ipv4() {
                    TcpSocket::new_v4()?
                } else {
                    TcpSocket::new_v6()?
                };
                socket.set_reuseaddr(true)?;
                socket.bind(addr)?;
                socket.listen(128)
            };
            let listener = bind().map_err(|error| BindError {
                error,
                retryable: true,
            })?;
            Ok(Box::new(TcpAcceptor(listener)) as Box<dyn Acceptor>)
        })
    }
    fn connect<'a>(&'a self, address: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Stream>>> {
        Box::pin(async move {
            let addr = resolve_address(address, interface_ipv4)?;
            let stream = TcpStream::connect(addr).await?;
            stream.set_nodelay(true)?;
            Ok(Box::new(stream) as Box<dyn Stream>)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn parser_numeric_and_ports() {
        let no_lookup = |_: &str| -> io::Result<Ipv4Addr> { panic!("unexpected lookup") };
        for (input, expected) in [
            ("127.0.0.1:123", "127.0.0.1:123"),
            ("127.0.0.1:-1tail", "127.0.0.1:65535"),
            ("127.0.0.1:65536", "127.0.0.1:0"),
            ("127.0.0.1:abc", "127.0.0.1:0"),
            ("2001:db8::1:42", "[2001:db8::1]:42"),
        ] {
            assert_eq!(
                resolve_address(input, no_lookup).unwrap().to_string(),
                expected
            );
        }
        for input in ["missing", "127.1:3", ":4", "1bad:3"] {
            assert!(resolve_address(input, no_lookup).is_err());
        }
        assert!(resolve_address(&format!("{}:1", "a".repeat(128)), no_lookup).is_err());
    }
    #[test]
    fn parser_interface_and_ipv6_forms() {
        for host in ["eth0", "::1", "[::1]", "localhost"] {
            let input = format!("{host}:44");
            assert_eq!(
                resolve_address(&input, |name| {
                    assert_eq!(name, host);
                    Ok(Ipv4Addr::LOCALHOST)
                })
                .unwrap()
                .to_string(),
                "127.0.0.1:44"
            );
        }
        assert!(
            resolve_address("missing:80", |_| Err(io::Error::new(
                io::ErrorKind::NotFound,
                "missing"
            )))
            .is_err()
        );
    }
    #[tokio::test]
    async fn socket_round_trip_peer_and_nodelay() {
        let kind = TcpKind;
        let mut listener = kind.bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_address();
        let mut client = TcpStream::connect(&addr).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let (mut accepted, peer) = listener.accept().await.unwrap();
        assert_eq!(peer, Peer::Tcp { addr: client_addr });
        client.write_all(b"ping").await.unwrap();
        let mut data = [0; 4];
        accepted.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"ping");
        accepted.write_all(b"pong").await.unwrap();
        client.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"pong");
        let raw = TcpAcceptor(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let _client = TcpStream::connect(raw.0.local_addr().unwrap())
            .await
            .unwrap();
        assert!(raw.accept_tcp().await.unwrap().0.nodelay().unwrap());
        let _connected = kind.connect(&addr).await.unwrap();
    }
    #[tokio::test]
    async fn socket_bind_errors_retryability() {
        let kind = TcpKind;
        let listener = kind.bind("127.0.0.1:0").await.unwrap();
        let err = match kind.bind(&listener.local_address()).await {
            Err(e) => e,
            Ok(_) => panic!("duplicate bind succeeded"),
        };
        assert!(err.retryable);
        let err = match kind.bind("invalid address").await {
            Err(e) => e,
            Ok(_) => panic!("invalid address accepted"),
        };
        assert!(!err.retryable);
    }
}
