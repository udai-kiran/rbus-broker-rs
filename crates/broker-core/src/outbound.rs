//! Frames the broker originates: replies (plan 5.7) and advisories (5.5).

use bytes::Bytes;
use rbus_wire::control::{Advisory, ResultReply, TOPIC_ADVISORY, encode};
use rbus_wire::frame::{Flags, RawFrame, RawHeader};

use crate::api::{Action, ClientId, Level};
use crate::ctx::Ctx;

/// Client connection advisory event (rbus src/rtmessage/rtAdvisory.h:32).
pub(crate) const ADVISE_CONNECT: i32 = 0;
/// Client disconnection advisory event (rbus src/rtmessage/rtAdvisory.h:33).
pub(crate) const ADVISE_DISCONNECT: i32 = 1;

/// Prepares a reply header, preserving sequence and roundtrip timestamps.
///
/// rbus src/rtmessage/rtrouted.c:805-823
pub(crate) fn reply_header(request: &RawHeader) -> RawHeader {
    RawHeader {
        seq: request.seq,
        flags: Flags::RESPONSE,
        control_data: 0,
        topic: request.reply_topic.clone(),
        reply_topic: request.topic.clone(),
        roundtrip: request.roundtrip,
    }
}

/// Encodes a result reply with cJSON-compatible bytes for every i32.
pub(crate) fn result_payload(rc: i32) -> Bytes {
    match encode(&ResultReply { result: rc }) {
        Ok(payload) => Bytes::from(payload),
        Err(_) => Bytes::from(format!("{{\"result\":{rc}}}")),
    }
}

/// Sends to each client route, returning whether a destination was found.
///
/// rbus src/rtmessage/rtrouted.c:541-612
pub(crate) fn send_message(
    ctx: &mut Ctx<'_>,
    header: &RawHeader,
    payload: &Bytes,
    skip: Option<ClientId>,
) -> bool {
    let mut found = false;
    for id in ctx.state.lookup(&header.topic).unwrap_or_default() {
        let Some(route) = ctx.state.route(id) else {
            continue;
        };
        let Some(owner) = route.owner else {
            continue;
        };
        let expression = route.expression.clone();
        found = true;
        ctx.log(Level::Debug, || {
            format!(
                "SendMessage topic={} expression={}",
                String::from_utf8_lossy(&header.topic),
                String::from_utf8_lossy(&expression)
            )
        });
        if Some(owner.client) != skip {
            ctx.out.push(Action::Send {
                client: owner.client,
                frame: RawFrame::new(
                    RawHeader {
                        control_data: owner.route_id,
                        ..header.clone()
                    },
                    payload.clone(),
                ),
            });
        }
    }
    let topic = header
        .topic
        .split(|&byte| byte == 0)
        .next()
        .unwrap_or_default();
    if !found && topic != TOPIC_ADVISORY.as_bytes() {
        ctx.log(Level::Warn, || {
            format!(
                "Could not find route to destination. Topic={} ",
                String::from_utf8_lossy(&header.topic)
            )
        });
        return false;
    }
    true
}

/// Sends an advisory about `client` to the other subscribers.
///
/// rbus src/rtmessage/rtrouted.c:1362-1380
pub(crate) fn send_advisory(ctx: &mut Ctx<'_>, client: ClientId, event: i32) {
    let inbox = ctx
        .state
        .client(client)
        .map(|c| c.inbox.clone())
        .unwrap_or_default();
    let payload = match encode(&Advisory {
        event,
        inbox: String::from_utf8_lossy(&inbox).into_owned(),
    }) {
        Ok(payload) => Bytes::from(payload),
        Err(err) => {
            ctx.log(Level::Error, || format!("Failed to encode advisory: {err}"));
            return;
        }
    };
    let header = RawHeader {
        seq: 0,
        flags: Flags::NONE,
        control_data: 0,
        topic: Bytes::from_static(b"_RTROUTED.ADVISORY"),
        reply_topic: Bytes::new(),
        roundtrip: None,
    };
    ctx.log(Level::Debug, || "Sending advisory message".to_owned());
    if !send_message(ctx, &header, &payload, Some(client)) {
        ctx.log(Level::Info, || "Failed to send advisory".to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Effect, Peer, Timestamp};
    use crate::ctx::Logger;
    use crate::state::State;

    /// Builds a header addressed to a topic.
    fn header(topic: &'static [u8]) -> RawHeader {
        RawHeader {
            seq: 0,
            flags: Flags::NONE,
            control_data: 0,
            topic: Bytes::from_static(topic),
            reply_topic: Bytes::new(),
            roundtrip: None,
        }
    }
    /// Adds a client.
    fn client(state: &mut State, n: u64) {
        assert!(state.add_client(ClientId(n), format!("c{n}"), Peer::Unix { cred: None }));
    }
    /// Collects send actions.
    fn sends(out: &[Action]) -> Vec<(ClientId, &RawFrame)> {
        out.iter()
            .filter_map(|a| match a {
                Action::Send { client, frame } => Some((*client, frame)),
                _ => None,
            })
            .collect()
    }
    /// Runs a callback with a test context and returns its actions.
    fn run(state: &mut State, f: impl FnOnce(&mut Ctx<'_>)) -> Vec<Action> {
        let mut log = Logger::new(Level::Debug);
        let mut out = Vec::new();
        f(&mut Ctx {
            state,
            log: &mut log,
            out: &mut out,
            now: Timestamp(0),
            traffic_monitor: false,
        });
        out
    }
    /// Registers an advisory subscriber.
    fn subscriber(state: &mut State, n: u64, route_id: u32) {
        client(state, n);
        state
            .add_route(ClientId(n), route_id, TOPIC_ADVISORY.as_bytes())
            .unwrap();
    }

    #[test]
    fn s5_7_reply_header_fields() {
        let mut request = header(b"_RTROUTED.INBOX.SUBSCRIBE");
        request.seq = 9;
        request.flags = Flags::REQUEST | Flags(0x10);
        request.control_data = 77;
        request.reply_topic = Bytes::from_static(b"a.INBOX.1");
        request.roundtrip = Some([1, 2, 3, 4, 5]);
        assert_eq!(
            reply_header(&request),
            RawHeader {
                seq: 9,
                flags: Flags::RESPONSE,
                control_data: 0,
                topic: Bytes::from_static(b"a.INBOX.1"),
                reply_topic: Bytes::from_static(b"_RTROUTED.INBOX.SUBSCRIBE"),
                roundtrip: Some([1, 2, 3, 4, 5])
            }
        );
        request.roundtrip = None;
        assert_eq!(reply_header(&request).roundtrip, None);
    }
    #[test]
    fn s5_7_reply_goes_to_every_client_route_with_its_route_id() {
        let mut state = State::new();
        for (n, id) in [(1, 3), (2, 8)] {
            client(&mut state, n);
            state.add_route(ClientId(n), id, b"a.INBOX.1").unwrap();
        }
        let payload = Bytes::from_static(b"payload");
        let out = run(&mut state, |ctx| {
            assert!(send_message(ctx, &header(b"a.INBOX.1"), &payload, None))
        });
        let sent = sends(&out);
        assert_eq!(sent.len(), 2);
        for (i, (n, id)) in [(1, 3), (2, 8)].into_iter().enumerate() {
            assert_eq!(sent[i].0, ClientId(n));
            assert_eq!(sent[i].1.header.control_data, id);
            assert_eq!(sent[i].1.payload, payload);
        }
    }
    #[test]
    fn s5_7_reply_skips_internal_route() {
        let mut state = State::new();
        let out = run(&mut state, |ctx| {
            assert!(!send_message(
                ctx,
                &header(b"_RTROUTED.INBOX.SUBSCRIBE"),
                &Bytes::new(),
                None
            ))
        });
        assert_eq!(
            out,
            vec![Action::Effect(Effect::Log {
                level: Level::Warn,
                message: "Could not find route to destination. Topic=_RTROUTED.INBOX.SUBSCRIBE "
                    .into()
            })]
        );
    }
    #[test]
    fn s5_7_no_destination_for_advisory_topic_is_ok() {
        let mut state = State::new();
        let out = run(&mut state, |ctx| {
            assert!(send_message(
                ctx,
                &header(b"_RTROUTED.ADVISORY"),
                &Bytes::new(),
                None
            ))
        });
        assert!(out.is_empty());
    }
    #[test]
    fn s5_5_advisory_bytes_and_header() {
        let mut state = State::new();
        client(&mut state, 1);
        state.client_mut(ClientId(1)).unwrap().inbox = Bytes::from_static(b"a.INBOX.1");
        subscriber(&mut state, 2, 4);
        let out = run(&mut state, |ctx| {
            send_advisory(ctx, ClientId(1), ADVISE_CONNECT)
        });
        let sent = sends(&out);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, ClientId(2));
        let mut expected = header(b"_RTROUTED.ADVISORY");
        expected.control_data = 4;
        assert_eq!(sent[0].1.header, expected);
        assert_eq!(
            sent[0].1.payload,
            &b"{\"event\":0,\"inbox\":\"a.INBOX.1\"}"[..]
        );
    }
    #[test]
    fn s5_5_advisory_excludes_client_concerned() {
        let mut state = State::new();
        subscriber(&mut state, 1, 1);
        subscriber(&mut state, 2, 2);
        let out = run(&mut state, |ctx| {
            send_advisory(ctx, ClientId(1), ADVISE_CONNECT)
        });
        let sent = sends(&out);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, ClientId(2));
    }
    #[test]
    fn s5_5_repeated_advisory_subscription_sends_twice() {
        let mut state = State::new();
        client(&mut state, 1);
        subscriber(&mut state, 2, 4);
        let id = state.find_route(ClientId(2), 4).unwrap();
        state.add_alias(id, TOPIC_ADVISORY.as_bytes()).unwrap();
        let out = run(&mut state, |ctx| {
            send_advisory(ctx, ClientId(1), ADVISE_CONNECT)
        });
        let sent = sends(&out);
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|(id, _)| *id == ClientId(2)));
    }
    #[test]
    fn s5_5_disconnect_advisory_without_inbox() {
        let mut state = State::new();
        client(&mut state, 1);
        subscriber(&mut state, 2, 4);
        let out = run(&mut state, |ctx| {
            send_advisory(ctx, ClientId(1), ADVISE_DISCONNECT)
        });
        assert_eq!(
            sends(&out)[0].1.payload,
            &b"{\"event\":1,\"inbox\":\"\"}"[..]
        );
    }
    #[test]
    fn oracle_bytes_match_cjson() {
        for rc in [0, 1, 3, 12, 1001, 1003, -1] {
            assert_eq!(result_payload(rc), format!("{{\"result\":{rc}}}"));
        }
        let mut state = State::new();
        client(&mut state, 1);
        subscriber(&mut state, 2, 4);
        for inbox in std::iter::once(b"a\"b\\c".to_vec()).chain((0x20..=0x7e).map(|b| vec![b])) {
            state.client_mut(ClientId(1)).unwrap().inbox = Bytes::from(inbox.clone());
            let out = run(&mut state, |ctx| {
                send_advisory(ctx, ClientId(1), ADVISE_CONNECT)
            });
            let mut expected = b"{\"event\":0,\"inbox\":\"".to_vec();
            for b in inbox {
                if b == b'"' || b == b'\\' {
                    expected.push(b'\\');
                }
                expected.push(b);
            }
            expected.extend_from_slice(b"\"}");
            assert_eq!(sends(&out)[0].1.payload, expected);
        }
    }
    #[test]
    fn no_advisory_log_when_ok() {
        let mut state = State::new();
        client(&mut state, 1);
        let out = run(&mut state, |ctx| {
            send_advisory(ctx, ClientId(1), ADVISE_CONNECT)
        });
        assert_eq!(
            out,
            vec![Action::Effect(Effect::Log {
                level: Level::Debug,
                message: "Sending advisory message".into()
            })]
        );
    }
}
