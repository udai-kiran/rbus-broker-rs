//! `_RTROUTED.INBOX.SUBSCRIBE`: routes, aliases and unsubscribes (plan 5.2).

use bytes::Bytes;
use rbus_wire::frame::{Flags, RawHeader};

use crate::api::{ClientId, Level};
use crate::cjson;
use crate::ctx::Ctx;
use crate::outbound::{ADVISE_CONNECT, reply_header, result_payload, send_advisory, send_message};
use crate::tree::TreeError;

/// RTMSG_MAX_EXPRESSION_LEN (rbus src/rtmessage/rtrouteBase.h:21).
pub(crate) const MAX_EXPRESSION_LEN: usize = 128;

/// validate_string over the bytes before the first NUL: every byte 0x20..=0x7E and length < 128.
pub(crate) fn validate_string(topic: &[u8]) -> bool {
    // rbus src/rtmessage/rtrouted.c:184-202
    let prefix = topic.split(|&b| b == 0).next().unwrap_or_default();
    prefix.len() < MAX_EXPRESSION_LEN && prefix.iter().all(|b| (0x20..=0x7e).contains(b))
}

/// Handles one SUBSCRIBE frame. `payload` is the request body (for a bounce it is the ORIGINAL request's payload).
pub(crate) fn subscribe(ctx: &mut Ctx<'_>, sender: ClientId, header: &RawHeader, payload: &[u8]) {
    // rbus src/rtmessage/rtrouted.c:825-921
    let ident = ctx
        .state
        .client(sender)
        .map(|c| c.ident.clone())
        .unwrap_or_default();
    let rc = match cjson::parse(payload) {
        None => {
            ctx.log(Level::Warn, || "Bad Subscribe message".to_owned());
            ctx.log(Level::Warn, || format!("Sender {ident}"));
            1
        }
        Some(value) => {
            let fields = value
                .get_object_item(b"add")
                .zip(
                    value
                        .get_object_item(b"topic")
                        .and_then(|v| v.valuestring()),
                )
                .zip(value.get_object_item(b"route_id"));
            match fields {
                Some(((add, topic), route)) if validate_string(topic) => {
                    let route_id = route.valueint() as u32;
                    if add.valueint() == 1 {
                        if let Some(id) = ctx.state.find_route(sender, route_id) {
                            // rbus src/rtmessage/rtrouted.c:445-486
                            let expression = ctx
                                .state
                                .route(id)
                                .expect("route exists")
                                .expression
                                .clone();
                            ctx.log(Level::Debug, || {
                                format!(
                                    "AddAlias address=[{ident}] expression=[{}] alias=[{}]",
                                    String::from_utf8_lossy(&expression),
                                    String::from_utf8_lossy(topic)
                                )
                            });
                            match ctx.state.add_alias(id, topic) {
                                Ok(()) => 0,
                                Err(e) => {
                                    if e == TreeError::DuplicateEntry
                                        && ctx.log.should_log_duplicate(topic, ctx.now)
                                    {
                                        ctx.log(Level::Warn, || format!("Rejecting Duplicate Registration of [{}] by [{}] thro [{ident}]", String::from_utf8_lossy(topic), String::from_utf8_lossy(&expression)));
                                    }
                                    e.code()
                                }
                            }
                        } else {
                            match ctx.state.add_route(sender, route_id, topic) {
                                Err(e) => e.code(),
                                Ok(_) => {
                                    ctx.log(Level::Debug, || {
                                        format!(
                                            "AddRoute address=[{ident}] expression=[{}]",
                                            String::from_utf8_lossy(topic)
                                        )
                                    });
                                    if topic.windows(7).any(|w| w == b".INBOX.")
                                        && ctx
                                            .state
                                            .client(sender)
                                            .is_some_and(|c| c.inbox.is_empty())
                                    {
                                        ctx.state
                                            .client_mut(sender)
                                            .expect("client exists")
                                            .inbox = Bytes::copy_from_slice(topic);
                                        ctx.log(Level::Debug, || {
                                            format!(
                                                "init client inbox to {}",
                                                String::from_utf8_lossy(topic)
                                            )
                                        });
                                        send_advisory(ctx, sender, ADVISE_CONNECT);
                                    }
                                    0
                                }
                            }
                        }
                    } else {
                        let rc = match ctx.state.find_route(sender, route_id) {
                            None => 3,
                            Some(id)
                                if ctx
                                    .state
                                    .route(id)
                                    .is_some_and(|r| r.expression.as_ref() == topic) =>
                            {
                                ctx.state.remove_route(id);
                                0
                            }
                            Some(id) => ctx
                                .state
                                .remove_alias(id, topic)
                                .map_or_else(|e| e.code(), |()| 0),
                        };
                        if rc != 0 {
                            ctx.log(Level::Warn, || format!("Rejected unsubscribe for unowned topic {} from {ident} (route {route_id})", String::from_utf8_lossy(topic)));
                        }
                        rc
                    }
                }
                _ => {
                    ctx.log(Level::Warn, || {
                        format!("Bad subscription message from {ident}")
                    });
                    3
                }
            }
        }
    };
    if header.flags.contains(Flags::REQUEST) {
        let reply = reply_header(header);
        let body = result_payload(rc);
        if !send_message(ctx, &reply, &body, None) {
            ctx.log(Level::Info, || {
                "rtRouted_OnMessageSubscribe() Response couldn't be sent.".to_owned()
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Action, Effect, Peer, Timestamp};
    use crate::ctx::Logger;
    use crate::state::State;

    fn body(add: &str, topic: &str, route_id: &str) -> Vec<u8> {
        format!("{{\"add\":{add},\"topic\":{topic},\"route_id\":{route_id}}}").into_bytes()
    }
    fn header(reply: &str) -> RawHeader {
        RawHeader {
            seq: 5,
            flags: Flags::REQUEST,
            control_data: 0,
            topic: Bytes::from_static(b"_RTROUTED.INBOX.SUBSCRIBE"),
            reply_topic: Bytes::copy_from_slice(reply.as_bytes()),
            roundtrip: None,
        }
    }
    fn extract(out: &[Action]) -> (Vec<Vec<u8>>, Vec<(Level, String)>) {
        let replies = out
            .iter()
            .filter_map(|a| match a {
                Action::Send { frame, .. } if frame.header.flags.contains(Flags::RESPONSE) => {
                    Some(frame.payload.to_vec())
                }
                _ => None,
            })
            .collect();
        let logs = out
            .iter()
            .filter_map(|a| match a {
                Action::Effect(Effect::Log { level, message }) => Some((*level, message.clone())),
                _ => None,
            })
            .collect();
        (replies, logs)
    }
    struct Harness {
        state: State,
        log: Logger,
        out: Vec<Action>,
        now: Timestamp,
    }
    impl Harness {
        fn new() -> Self {
            let mut state = State::new();
            for n in 1..=2 {
                assert!(state.add_client(ClientId(n), format!("c{n}"), Peer::Unix { cred: None }));
            }
            Self {
                state,
                log: Logger::new(Level::Debug),
                out: Vec::new(),
                now: Timestamp(0),
            }
        }
        fn call(&mut self, client: u64, hdr: &RawHeader, payload: &[u8]) {
            self.out.clear();
            subscribe(
                &mut Ctx {
                    state: &mut self.state,
                    log: &mut self.log,
                    out: &mut self.out,
                    now: self.now,
                    traffic_monitor: false,
                },
                ClientId(client),
                hdr,
                payload,
            );
        }
        fn register_reply(&mut self, client: u64) {
            let mut h = header("");
            h.flags = Flags::NONE;
            self.call(
                client,
                &h,
                &body("1", &format!("\"c{client}.INBOX.r\""), "100"),
            );
        }
        fn req(&mut self, client: u64, add: &str, topic: &str, id: &str) -> i32 {
            self.call(
                client,
                &header(&format!("c{client}.INBOX.r")),
                &body(add, topic, id),
            );
            let (r, _) = extract(&self.out);
            let value = cjson::parse(&r[0]).unwrap();
            value.get_object_item(b"result").unwrap().valueint()
        }
    }
    #[test]
    fn s5_2_validate_string() {
        for t in [&b""[..], &b"A.B"[..], &[b'A'; 127]] {
            assert!(validate_string(t));
        }
        for t in [&[b'A'; 128][..], &b"\x1f"[..], &b"\x7f"[..], &b"\xff"[..]] {
            assert!(!validate_string(t));
        }
    }
    #[test]
    fn s5_2_parse_failure_is_rt_error() {
        let mut h = Harness::new();
        h.register_reply(1);
        for b in [&b"{\"add\":1"[..], &b""[..]] {
            h.call(1, &header("c1.INBOX.r"), b);
            let (r, l) = extract(&h.out);
            assert_eq!(r, vec![b"{\"result\":1}".to_vec()]);
            assert!(l.contains(&(Level::Warn, "Bad Subscribe message".into())));
            assert!(l.contains(&(Level::Warn, "Sender c1".into())));
        }
    }
    #[test]
    fn s5_2_field_validation_is_invalid_arg() {
        let mut h = Harness::new();
        h.register_reply(1);
        let cases = vec![
            b"{\"add\":1,\"route_id\":1}".to_vec(),
            body("1", "5", "1"),
            body("1", "\"A\x01B\"", "1"),
            body("1", &format!("\"{}\"", "A".repeat(128)), "1"),
            b"[1,2]".to_vec(),
            b"5".to_vec(),
        ];
        for b in cases {
            h.call(1, &header("c1.INBOX.r"), &b);
            let (r, l) = extract(&h.out);
            assert_eq!(r, vec![b"{\"result\":3}".to_vec()]);
            assert!(l.contains(&(Level::Warn, "Bad subscription message from c1".into())));
        }
        assert_eq!(h.req(1, "1", &format!("\"{}\"", "A".repeat(127)), "1"), 0);
    }
    #[test]
    fn s5_2_add_is_valueint() {
        let mut h = Harness::new();
        h.register_reply(1);
        for (a, t, id) in [("1.5", "\"A\"", "1"), ("true", "\"B\"", "2")] {
            assert_eq!(h.req(1, a, t, id), 0);
            assert!(h.state.lookup(t.trim_matches('"').as_bytes()).is_some());
        }
        for a in ["2", "\"1\"", "false", "null"] {
            assert_eq!(h.req(1, a, "\"C\"", "3"), 3);
            assert!(
                extract(&h.out)
                    .1
                    .iter()
                    .any(|(_, s)| s.starts_with("Rejected unsubscribe for unowned topic"))
            );
        }
    }
    #[test]
    fn s5_2_route_alias_and_duplicate() {
        let mut h = Harness::new();
        h.register_reply(1);
        for (t, rc) in [
            ("X.A", 0),
            ("X.B", 0),
            ("X.B", 1001),
            ("X..C", 12),
            ("T.{i}", 0),
            ("T.x", 1003),
        ] {
            assert_eq!(h.req(1, "1", &format!("\"{t}\""), "1"), rc);
            if t == "X.B" && rc == 0 {
                assert_eq!(h.state.lookup(b"X.A"), h.state.lookup(b"X.B"));
            }
        }
    }
    #[test]
    fn s5_2_advisory_alias_not_duplicate() {
        let mut h = Harness::new();
        h.register_reply(1);
        for _ in 0..2 {
            assert_eq!(h.req(1, "1", "\"_RTROUTED.ADVISORY\"", "7"), 0);
        }
        let id = h.state.find_route(ClientId(1), 7).unwrap();
        assert_eq!(h.state.lookup(b"_RTROUTED.ADVISORY"), Some(vec![id, id]));
    }
    #[test]
    fn s5_2_inbox_and_connect_advisory_before_reply() {
        let mut h = Harness::new();
        let mut no = header("");
        no.flags = Flags::NONE;
        h.call(2, &no, &body("1", "\"_RTROUTED.ADVISORY\"", "9"));
        h.call(
            1,
            &header("c1.INBOX.main"),
            &body("1", "\"c1.INBOX.main\"", "1"),
        );
        let sends: Vec<_> = h
            .out
            .iter()
            .filter_map(|a| {
                if let Action::Send { client, frame } = a {
                    Some((client, frame))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(sends.len(), 2);
        assert_eq!(*sends[0].0, ClientId(2));
        assert_eq!(sends[0].1.header.topic, b"_RTROUTED.ADVISORY"[..]);
        assert_eq!(sends[0].1.header.control_data, 9);
        assert_eq!(
            sends[0].1.payload,
            b"{\"event\":0,\"inbox\":\"c1.INBOX.main\"}"[..]
        );
        assert_eq!(*sends[1].0, ClientId(1));
        assert_eq!(sends[1].1.header.topic, b"c1.INBOX.main"[..]);
        assert_eq!(sends[1].1.header.flags, Flags::RESPONSE);
        assert_eq!(sends[1].1.payload, b"{\"result\":0}"[..]);
        assert_eq!(
            h.state.client(ClientId(1)).unwrap().inbox,
            b"c1.INBOX.main"[..]
        );
    }
    #[test]
    fn s5_2_second_inbox_route_sends_no_advisory() {
        let mut h = Harness::new();
        let mut no = header("");
        no.flags = Flags::NONE;
        h.call(2, &no, &body("1", "\"_RTROUTED.ADVISORY\"", "9"));
        h.call(1, &no, &body("1", "\"c1.INBOX.main\"", "1"));
        h.call(1, &no, &body("1", "\"c1.INBOX.two\"", "2"));
        assert!(!h.out.iter().any(|a| matches!(a, Action::Send { .. })));
        assert_eq!(
            h.state.client(ClientId(1)).unwrap().inbox,
            b"c1.INBOX.main"[..]
        );
    }
    #[test]
    fn s5_2_inbox_kept_after_route_removed() {
        let mut h = Harness::new();
        h.register_reply(2);
        h.call(
            1,
            &header("c1.INBOX.main"),
            &body("1", "\"c1.INBOX.main\"", "1"),
        );
        assert_eq!(extract(&h.out).0, vec![b"{\"result\":0}".to_vec()]);
        h.call(
            1,
            &header("c2.INBOX.r"),
            &body("0", "\"c1.INBOX.main\"", "1"),
        );
        assert_eq!(extract(&h.out).0, vec![b"{\"result\":0}".to_vec()]);
        assert!(h.state.lookup(b"c1.INBOX.main").is_none());
        assert_eq!(
            h.state.client(ClientId(1)).unwrap().inbox,
            b"c1.INBOX.main"[..]
        );
    }
    #[test]
    fn s5_2_unsubscribe_is_owner_scoped() {
        let mut h = Harness::new();
        h.register_reply(1);
        h.register_reply(2);
        assert_eq!(h.req(1, "1", "\"X.A\"", "1"), 0);
        assert_eq!(h.req(1, "1", "\"X.B\"", "1"), 0);
        assert_eq!(h.req(2, "0", "\"X.A\"", "1"), 3);
        assert!(extract(&h.out).1.contains(&(
            Level::Warn,
            "Rejected unsubscribe for unowned topic X.A from c2 (route 1)".into()
        )));
        assert_eq!(h.req(1, "0", "\"X.B\"", "1"), 0);
        assert!(h.state.lookup(b"X.B").is_none());
        assert!(h.state.lookup(b"X.A").is_some());
        assert_eq!(h.req(1, "0", "\"X.A\"", "1"), 0);
        assert!(h.state.find_route(ClientId(1), 1).is_none());
    }
    #[test]
    fn s5_2_instance_alias_removed_by_table_name() {
        let mut h = Harness::new();
        h.register_reply(1);
        for (add, t, rc) in [
            ("1", "A.{i}.Seed", 0),
            ("1", "A.1.Name", 0),
            ("1", "A.2.Name", 1001),
            ("0", "A.1.Name", 3),
            ("0", "A.{i}.Name", 0),
        ] {
            assert_eq!(h.req(1, add, &format!("\"{t}\""), "1"), rc);
        }
    }
    #[test]
    fn s5_2_empty_expression_has_no_tree_entry() {
        let mut h = Harness::new();
        h.register_reply(1);
        assert_eq!(h.req(1, "1", "\"\"", "4"), 0);
        let id = h.state.find_route(ClientId(1), 4).unwrap();
        assert_eq!(h.state.tree().route_topics(id), None);
        assert_eq!(h.req(1, "1", "\"\"", "4"), 0);
    }
    #[test]
    fn s5_2_nul_in_topic_registers_prefix() {
        let mut h = Harness::new();
        h.register_reply(1);
        assert_eq!(h.req(1, "1", "\"A\\u0000B\"", "3"), 0);
        let id = h.state.lookup(b"A").unwrap()[0];
        assert_eq!(h.state.route(id).unwrap().expression, b"A"[..]);
    }
    #[test]
    fn s5_2_non_utf8_body_as_c() {
        let mut h = Harness::new();
        h.register_reply(1);
        for (b, rc) in [
            (
                &b"{\"add\":1,\"topic\":\"A\",\"route_id\":1,\"x\":\"\xff\"}"[..],
                0,
            ),
            (&b"{\"add\":1,\"topic\":\"\xff\",\"route_id\":2}"[..], 3),
        ] {
            h.call(1, &header("c1.INBOX.r"), b);
            assert_eq!(
                extract(&h.out).0,
                vec![format!("{{\"result\":{rc}}}").into_bytes()]
            );
        }
    }
    #[test]
    fn s5_2_duplicate_warning_throttled() {
        let mut h = Harness::new();
        h.register_reply(1);
        assert_eq!(h.req(1, "1", "\"X.A\"", "1"), 0);
        for (time, expected) in [(0, 1), (1, 0), (60_000, 1)] {
            h.now = Timestamp(time);
            assert_eq!(h.req(1, "1", "\"X.A\"", "1"), 1001);
            assert_eq!(
                extract(&h.out)
                    .1
                    .iter()
                    .filter(|(l, s)| *l == Level::Warn
                        && s == "Rejecting Duplicate Registration of [X.A] by [X.A] thro [c1]")
                    .count(),
                expected
            );
        }
    }
    #[test]
    fn s5_2_no_reply_without_request() {
        let mut h = Harness::new();
        let mut no = header("");
        no.flags = Flags::NONE;
        h.call(1, &no, &body("1", "\"X.A\"", "1"));
        assert!(!h.out.iter().any(|a| matches!(a, Action::Send { .. })));
        // The registration still took effect: route 1 exists and X.A routes
        // to it.
        let id = h.state.find_route(ClientId(1), 1);
        assert!(id.is_some());
        assert!(h.state.lookup(b"X.A").unwrap().contains(&id.unwrap()));
    }
    #[test]
    fn s5_2_reply_without_destination_logs_info() {
        let mut h = Harness::new();
        for (dest, expected) in [("nobody.here", true), ("_RTROUTED.ADVISORY", false)] {
            h.call(1, &header(dest), &body("1", "\"A\"", "1"));
            let logs = extract(&h.out).1;
            assert_eq!(
                logs.contains(&(
                    Level::Warn,
                    "Could not find route to destination. Topic=nobody.here ".into()
                )),
                expected
            );
            assert_eq!(
                logs.contains(&(
                    Level::Info,
                    "rtRouted_OnMessageSubscribe() Response couldn't be sent.".into()
                )),
                expected
            );
        }
    }
    #[test]
    fn s5_2_route_id_cast() {
        let mut h = Harness::new();
        h.register_reply(1);
        assert_eq!(h.req(1, "1", "\"A\"", "4294967295"), 0);
        assert!(h.state.find_route(ClientId(1), 2147483647).is_some());
        assert_eq!(h.req(1, "1", "\"B\"", "-1"), 0);
        assert!(h.state.find_route(ClientId(1), 0xffff_ffff).is_some());
    }
}
