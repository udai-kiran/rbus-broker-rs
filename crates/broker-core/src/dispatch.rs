//! Routing one client frame: forwarding, broker handlers and the undeliverable bounce (plan 5.4).

use bytes::Bytes;
use rbus_wire::frame::{Flags, RawFrame, RawHeader};

use crate::api::{Action, ClientId, Effect, Level};
use crate::ctx::Ctx;
use crate::state::RouteId;

/// Routes one frame from `sender` (rtRouter_DispatchMessageFromClient).
pub(crate) fn dispatch(ctx: &mut Ctx<'_>, sender: ClientId, frame: &RawFrame) {
    let original = frame.payload.clone();
    let mut header = frame.header.clone();
    let mut forward_payload = frame.payload.clone();
    // rbus src/rtmessage/rtrouted.c:1537
    if !walk(ctx, sender, &header, &forward_payload, &original) {
        ctx.log(Level::Debug, || {
            format!(
                "no client found for match:{}",
                String::from_utf8_lossy(&header.topic)
            )
        });
        // rbus src/rtmessage/rtrouted.c:1587
        if header.flags.contains(Flags::REQUEST) {
            header.topic = header.reply_topic.clone();
            header.flags = Flags(
                (header.flags.0 & !Flags::REQUEST.0) | Flags::RESPONSE.0 | Flags::UNDELIVERABLE.0,
            );
            forward_payload = Bytes::new();
            walk(ctx, sender, &header, &forward_payload, &original);
        }
    }
}

/// Walks the selected live route list, prefetching the successor.
fn walk(
    ctx: &mut Ctx<'_>,
    sender: ClientId,
    header: &RawHeader,
    forward_payload: &Bytes,
    handler_payload: &Bytes,
) -> bool {
    let Some(list) = ctx.state.lookup_list(&header.topic) else {
        return false;
    };
    let Some(mut cur) = ctx
        .state
        .list(list)
        .and_then(|entries| entries.first())
        .copied()
    else {
        return false;
    };
    let mut idx = 0;
    // rbus src/rtmessage/rtrouted.c:1552
    loop {
        let succ = ctx
            .state
            .list(list)
            .and_then(|live| live.get(idx + 1))
            .copied();
        let is_internal = ctx
            .state
            .route(cur)
            .is_some_and(|route| route.owner.is_none());
        run_target(ctx, sender, cur, header, forward_payload, handler_payload);
        let Some(s) = succ else { break };
        if !is_internal {
            idx += 1;
            cur = s;
            continue;
        }
        match ctx.state.list(list) {
            // D16: Defensive: lists containing the internal route live for the broker's lifetime.
            None => break,
            Some(live) => match live.iter().position(|r| *r == s) {
                Some(p) => {
                    idx = p;
                    cur = s;
                }
                None if ctx.state.route(s).is_some() => {
                    // The prefetched C list item retains its data after recycling; its next ends the walk.
                    // rbus src/rtmessage/rtList.c:64
                    run_target(ctx, sender, s, header, forward_payload, handler_payload);
                    break;
                }
                // D16: C would read a deleted route through the recycled list item.
                None => break,
            },
        }
    }
    true
}

/// Dispatches to the internal handler or forwards to the route owner.
fn run_target(
    ctx: &mut Ctx<'_>,
    sender: ClientId,
    id: RouteId,
    header: &RawHeader,
    forward_payload: &Bytes,
    handler_payload: &Bytes,
) {
    let Some(route) = ctx.state.route(id) else {
        return;
    };
    let owner = route.owner;
    let expression = route.expression.clone();
    ctx.log(Level::Debug, || {
        format!(
            "DispatchMessage topic={} expression={}",
            String::from_utf8_lossy(&header.topic),
            String::from_utf8_lossy(&expression)
        )
    });
    match owner {
        // rbus src/rtmessage/rtrouted.c:1462
        None => match header.topic.as_ref() {
            b"_RTROUTED.INBOX.SUBSCRIBE" => {
                crate::handlers::subscribe::subscribe(ctx, sender, header, handler_payload)
            }
            b"_RTROUTED.INBOX.QUERY" => {
                crate::handlers::discovery::query(ctx, sender, header, handler_payload)
            }
            b"_registered_components" => {
                crate::handlers::discovery::components(ctx, sender, header, handler_payload)
            }
            b"_enumerate_elements" => {
                crate::handlers::discovery::enumerate(ctx, sender, header, handler_payload)
            }
            b"_trace_origin_object" => {
                crate::handlers::discovery::trace(ctx, sender, header, handler_payload)
            }
            _ => ctx.log(Level::Info, || {
                format!(
                    "no handler for message:{}",
                    String::from_utf8_lossy(&header.topic)
                )
            }),
        },
        // rbus src/rtmessage/rtrouted.c:697
        Some(owner) => {
            if ctx.traffic_monitor {
                let sender_inbox = ctx
                    .state
                    .client(sender)
                    .map(|c| c.inbox.clone())
                    .unwrap_or_default();
                let dest_inbox = ctx
                    .state
                    .client(owner.client)
                    .map(|c| c.inbox.clone())
                    .unwrap_or_default();
                ctx.out.push(Action::Effect(Effect::TrafficLog {
                    sender_inbox,
                    dest_inbox,
                    topic: header.topic.clone(),
                    reply_topic: header.reply_topic.clone(),
                    payload: forward_payload.clone(),
                }));
            }
            ctx.out.push(Action::Send {
                client: owner.client,
                frame: RawFrame::new(
                    RawHeader {
                        control_data: owner.route_id,
                        ..header.clone()
                    },
                    forward_payload.clone(),
                ),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Peer, Timestamp};
    use crate::ctx::Logger;
    use crate::state::State;

    const SUB: &str = "_RTROUTED.INBOX.SUBSCRIBE";
    fn state() -> State {
        let mut s = State::new();
        for n in 1..=3 {
            assert!(s.add_client(ClientId(n), format!("c{n}"), Peer::Unix { cred: None }));
        }
        s
    }
    fn frame(flags: u32, topic: &str, reply_topic: &str, payload: &str) -> RawFrame {
        RawFrame::new(
            RawHeader {
                seq: 3,
                flags: Flags(flags),
                control_data: 99,
                topic: Bytes::copy_from_slice(topic.as_bytes()),
                reply_topic: Bytes::copy_from_slice(reply_topic.as_bytes()),
                roundtrip: None,
            },
            Bytes::copy_from_slice(payload.as_bytes()),
        )
    }
    fn run(s: &mut State, f: &RawFrame, traffic_monitor: bool) -> Vec<Action> {
        let mut log = Logger::new(Level::Debug);
        let mut out = Vec::new();
        dispatch(
            &mut Ctx {
                state: s,
                log: &mut log,
                out: &mut out,
                now: Timestamp(0),
                traffic_monitor,
            },
            ClientId(1),
            f,
        );
        out
    }
    fn sends(out: &[Action]) -> Vec<(ClientId, Bytes, u32, u32, Bytes)> {
        out.iter()
            .filter_map(|a| match a {
                Action::Send { client, frame } => Some((
                    *client,
                    frame.header.topic.clone(),
                    frame.header.flags.0,
                    frame.header.control_data,
                    frame.payload.clone(),
                )),
                _ => None,
            })
            .collect()
    }
    fn logs(out: &[Action]) -> Vec<(Level, &str)> {
        out.iter()
            .filter_map(|a| match a {
                Action::Effect(Effect::Log { level, message }) => Some((*level, message.as_str())),
                _ => None,
            })
            .collect()
    }
    fn route(s: &mut State, n: u64, id: u32, topic: &str) {
        s.add_route(ClientId(n), id, topic.as_bytes()).unwrap();
    }
    #[test]
    fn s5_4_forward_header_rewrite() {
        let mut s = state();
        route(&mut s, 2, 7, "A.B");
        let mut f = frame(0x11, "A.B", "c1.INBOX.r", "xyz");
        f.header.roundtrip = Some([1, 2, 3, 4, 5]);
        let out = run(&mut s, &f, false);
        let mut expected = f.clone();
        expected.header.control_data = 7;
        assert!(out.contains(&Action::Send {
            client: ClientId(2),
            frame: expected
        }));
        assert_eq!(sends(&out).len(), 1);
    }
    #[test]
    fn s5_4_multiple_routes_in_tree_order() {
        let mut s = state();
        route(&mut s, 3, 1, "A.B");
        route(&mut s, 2, 2, "A.B");
        assert_eq!(
            sends(&run(&mut s, &frame(0, "A.B", "", ""), false))
                .iter()
                .map(|x| x.0)
                .collect::<Vec<_>>(),
            vec![ClientId(3), ClientId(2)]
        );
    }
    #[test]
    fn s5_4_sender_receives_own_frame() {
        let mut s = state();
        route(&mut s, 1, 1, "A.B");
        assert_eq!(
            sends(&run(&mut s, &frame(0, "A.B", "", ""), false))[0].0,
            ClientId(1)
        );
    }
    #[test]
    fn s5_4_bounce_to_sender() {
        let mut s = state();
        route(&mut s, 1, 100, "c1.INBOX.r");
        let out = run(&mut s, &frame(0x11, "No.Such", "c1.INBOX.r", "abc"), false);
        assert_eq!(
            sends(&out),
            vec![(
                ClientId(1),
                Bytes::from_static(b"c1.INBOX.r"),
                0x16,
                100,
                Bytes::new()
            )]
        );
        if let Action::Send { frame, .. } = out
            .iter()
            .find(|a| matches!(a, Action::Send { .. }))
            .unwrap()
        {
            assert_eq!(frame.header.seq, 3);
            assert_eq!(frame.header.reply_topic, "c1.INBOX.r");
        }
    }
    #[test]
    fn s5_4_bounce_to_another_client() {
        let mut s = state();
        route(&mut s, 2, 1, "c2.INBOX.r");
        assert_eq!(
            sends(&run(
                &mut s,
                &frame(1, "No.Such", "c2.INBOX.r", "abc"),
                false
            ))[0]
                .0,
            ClientId(2)
        );
    }
    #[test]
    fn s5_4_bounce_to_nobody() {
        let out = run(&mut state(), &frame(1, "No.Such", "No.Reply", ""), false);
        assert!(sends(&out).is_empty());
        assert_eq!(
            logs(&out),
            vec![(Level::Debug, "no client found for match:No.Such")]
        );
    }
    #[test]
    fn s5_4_no_request_dropped() {
        let out = run(&mut state(), &frame(0, "No.Such", "", ""), false);
        assert!(sends(&out).is_empty());
        assert_eq!(
            logs(&out),
            vec![(Level::Debug, "no client found for match:No.Such")]
        );
    }
    #[test]
    fn s5_4_internal_route_without_handler_is_a_match() {
        let mut s = state();
        route(&mut s, 1, 1, "c1.INBOX.r");
        let out = run(
            &mut s,
            &frame(1, "{x}.INBOX.SUBSCRIBE", "c1.INBOX.r", ""),
            false,
        );
        assert!(sends(&out).is_empty());
        assert!(logs(&out).contains(&(Level::Info, "no handler for message:{x}.INBOX.SUBSCRIBE")));
    }
    #[test]
    fn s5_4_diag_topic_hits_stub() {
        {
            let topic = "_RTROUTED.INBOX.DIAG";
            let mut s = state();
            route(&mut s, 1, 1, "c1.INBOX.r");
            let out = run(&mut s, &frame(1, topic, "c1.INBOX.r", ""), false);
            assert!(sends(&out).is_empty());
            assert!(logs(&out).contains(&(
                Level::Info,
                format!("no handler for message:{topic}").as_str()
            )));
        }
    }
    #[test]
    fn s5_6_hello_is_bounced() {
        let mut s = state();
        route(&mut s, 1, 1, "c1.INBOX.r");
        let out = run(
            &mut s,
            &frame(1, "_RTROUTED.INBOX.HELLO", "c1.INBOX.r", ""),
            false,
        );
        assert_eq!(
            sends(&out),
            vec![(
                ClientId(1),
                Bytes::from_static(b"c1.INBOX.r"),
                6,
                1,
                Bytes::new()
            )]
        );
    }
    #[test]
    fn s5_4_traffic_log_before_send() {
        let mut s = state();
        s.client_mut(ClientId(1)).unwrap().inbox = Bytes::from_static(b"c1.INBOX.r");
        s.client_mut(ClientId(2)).unwrap().inbox = Bytes::from_static(b"c2.INBOX.r");
        route(&mut s, 2, 1, "A.B");
        let f = frame(0, "A.B", "reply", "p");
        let out = run(&mut s, &f, true);
        let relevant: Vec<_> = out
            .iter()
            .filter(|a| !matches!(a, Action::Effect(Effect::Log { .. })))
            .collect();
        assert_eq!(relevant.len(), 2);
        assert_eq!(
            relevant[0],
            &Action::Effect(Effect::TrafficLog {
                sender_inbox: Bytes::from_static(b"c1.INBOX.r"),
                dest_inbox: Bytes::from_static(b"c2.INBOX.r"),
                topic: f.header.topic.clone(),
                reply_topic: f.header.reply_topic.clone(),
                payload: f.payload.clone()
            })
        );
        assert!(matches!(
            relevant[1],
            Action::Send {
                client: ClientId(2),
                ..
            }
        ));
        assert!(
            !run(&mut s, &f, false)
                .iter()
                .any(|a| matches!(a, Action::Effect(Effect::TrafficLog { .. })))
        );
    }
    #[test]
    fn d1_empty_payload_is_dispatched() {
        let mut s = state();
        route(&mut s, 2, 1, "A.B");
        route(&mut s, 1, 1, "c1.INBOX.r");
        assert_eq!(
            sends(&run(&mut s, &frame(0, "A.B", "", ""), false))[0].4,
            Bytes::new()
        );
        assert_eq!(
            sends(&run(&mut s, &frame(1, SUB, "c1.INBOX.r", ""), false))[0].4,
            Bytes::from_static(b"{\"result\":1}")
        );
    }
    #[test]
    fn s5_4_bounce_to_subscribe_reads_original_payload() {
        let mut s = state();
        let out = run(
            &mut s,
            &frame(1, "No.Such", SUB, r#"{"add":1,"topic":"Z.Q","route_id":5}"#),
            false,
        );
        assert!(sends(&out).is_empty());
        assert!(s.find_route(ClientId(1), 5).is_some());
        assert!(s.lookup(b"Z.Q").is_some());
    }
    #[test]
    fn s5_4_route_added_during_dispatch_not_visited_from_tail() {
        let mut s = state();
        let out = run(
            &mut s,
            &frame(
                0,
                SUB,
                "",
                r#"{"add":1,"topic":"_RTROUTED.INBOX.SUBSCRIBE","route_id":2}"#,
            ),
            false,
        );
        assert!(sends(&out).is_empty());
        let out = run(
            &mut s,
            &frame(0, SUB, "", r#"{"add":1,"topic":"Q.R","route_id":3}"#),
            false,
        );
        assert_eq!(sends(&out)[0].3, 2);
    }
    #[test]
    fn s5_4_route_added_during_dispatch_visited_after_tail() {
        let mut s = state();
        route(&mut s, 3, 1, SUB);
        let out = run(
            &mut s,
            &frame(
                0,
                SUB,
                "",
                r#"{"add":1,"topic":"_RTROUTED.INBOX.SUBSCRIBE","route_id":2}"#,
            ),
            false,
        );
        assert_eq!(
            sends(&out).iter().map(|x| (x.0, x.3)).collect::<Vec<_>>(),
            vec![(ClientId(3), 1), (ClientId(1), 2)]
        );
    }
    #[test]
    fn s5_4_later_removal_observed_by_walk() {
        let mut s = state();
        route(&mut s, 2, 1, SUB);
        route(&mut s, 1, 2, SUB);
        route(&mut s, 3, 1, SUB);
        let out = run(
            &mut s,
            &frame(
                0,
                SUB,
                "",
                r#"{"add":0,"topic":"_RTROUTED.INBOX.SUBSCRIBE","route_id":2}"#,
            ),
            false,
        );
        assert_eq!(
            sends(&out).iter().map(|x| x.0).collect::<Vec<_>>(),
            vec![ClientId(2), ClientId(3)]
        );
    }
    #[test]
    fn s5_4_successor_alias_removed_delivered_then_stop() {
        let mut s = state();
        route(&mut s, 1, 1, SUB);
        route(&mut s, 2, 1, SUB);
        let out = run(
            &mut s,
            &frame(
                0,
                SUB,
                "",
                r#"{"add":0,"topic":"_RTROUTED.INBOX.SUBSCRIBE.","route_id":1}"#,
            ),
            false,
        );
        assert_eq!(
            sends(&out).iter().map(|x| x.0).collect::<Vec<_>>(),
            vec![ClientId(1)]
        );
        assert!(s.find_route(ClientId(1), 1).is_some());
    }
    #[test]
    fn d16_whole_route_removal_of_successor_stops() {
        let mut s = state();
        route(&mut s, 1, 1, SUB);
        route(&mut s, 2, 1, SUB);
        let out = run(
            &mut s,
            &frame(
                0,
                SUB,
                "",
                r#"{"add":0,"topic":"_RTROUTED.INBOX.SUBSCRIBE","route_id":1}"#,
            ),
            false,
        );
        assert!(sends(&out).is_empty());
    }
    #[test]
    /// Divergence D16 (b): in C, removing an alias recycles its list item onto
    /// the node's free list. If B's alias was removed earlier and then A's alias
    /// is removed while A is the prefetched successor, C delivers to A and then
    /// follows A's recycled item into B's stale one, delivering to B as well. We
    /// deliver only to A and stop
    /// (rbus src/rtmessage/rtList.c:64-77, src/rtmessage/rtrouted.c:1554-1577).
    fn d16_recycled_free_list_item_not_followed() {
        let mut s = state();
        route(&mut s, 1, 1, SUB);
        route(&mut s, 2, 1, SUB);
        let b = s.find_route(ClientId(2), 1).unwrap();
        s.remove_alias(b, b"_RTROUTED.INBOX.SUBSCRIBE.").unwrap();
        assert!(s.route(b).is_some());
        let f = frame(
            0,
            SUB,
            "",
            r#"{"add":0,"topic":"_RTROUTED.INBOX.SUBSCRIBE.","route_id":1}"#,
        );
        let out = run(&mut s, &f, false);
        assert_eq!(
            sends(&out).iter().map(|x| x.0).collect::<Vec<_>>(),
            vec![ClientId(1)]
        );
        assert!(s.find_route(ClientId(1), 1).is_some());
        assert!(s.route(b).is_some());
        assert_eq!(
            s.lookup(SUB.as_bytes()),
            Some(vec![crate::state::INTERNAL_ROUTE])
        );
    }
    #[test]
    fn s5_4_doubled_advisory_entries_walk_by_index() {
        let mut s = state();
        route(&mut s, 2, 1, "_RTROUTED.ADVISORY");
        let id = s.find_route(ClientId(2), 1).unwrap();
        s.add_alias(id, b"_RTROUTED.ADVISORY").unwrap();
        let out = run(&mut s, &frame(0, "_RTROUTED.ADVISORY", "", ""), false);
        assert_eq!(
            sends(&out).iter().map(|x| x.0).collect::<Vec<_>>(),
            vec![ClientId(2), ClientId(2)]
        );
    }
}
