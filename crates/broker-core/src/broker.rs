//! The broker: [`Core`] over [`State`] (plan 3.3).

use crate::api::{Action, BrokerConfig, CloseReason, Core, Effect, Event, EventKind, Level};
use crate::ctx::{Ctx, Logger};
use crate::dispatch::dispatch;
use crate::outbound::{ADVISE_DISCONNECT, send_advisory};
use crate::state::State;

/// The rtrouted broker core.
pub struct Broker {
    state: State,
    log: Logger,
    traffic_monitor: bool,
    #[allow(dead_code)] // Used by the diag handlers (M7).
    euid: u32,
}

impl Broker {
    /// Creates a broker with the internal route registered (rtrouted.c:1966-1978).
    pub fn new(config: BrokerConfig) -> Self {
        Self {
            state: State::new(),
            log: Logger::new(config.log_level),
            traffic_monitor: config.traffic_monitor,
            euid: config.euid,
        }
    }
}

impl Core for Broker {
    type Effect = Effect;

    fn handle(&mut self, event: Event) -> Vec<Action> {
        let mut out = Vec::new();
        let mut ctx = Ctx {
            state: &mut self.state,
            log: &mut self.log,
            out: &mut out,
            now: event.now,
            traffic_monitor: self.traffic_monitor,
        };
        match event.kind {
            EventKind::Connected {
                client,
                peer,
                ident,
            } => {
                // rbus src/rtmessage/rtrouted.c:1832-1850
                if ctx.state.add_client(client, ident.clone(), peer) {
                    ctx.log(Level::Debug, || format!("new client:{ident}"));
                } else {
                    ctx.log(Level::Debug, || {
                        format!("ignoring duplicate Connected for {ident}")
                    });
                }
            }
            EventKind::Frame { client, frame } => {
                if ctx.state.client(client).is_none() {
                    ctx.log(Level::Debug, || {
                        format!("ignoring frame from unknown client {}", client.0)
                    });
                } else {
                    dispatch(&mut ctx, client, &frame);
                }
            }
            EventKind::Closed { client, reason } => {
                if ctx.state.client(client).is_none() {
                    ctx.log(Level::Debug, || {
                        format!("ignoring Closed for unknown client {}", client.0)
                    });
                } else {
                    // rbus src/rtmessage/rtrouted.c:2152-2165
                    // rbus src/rtmessage/rtrouted.c:2171
                    if reason != CloseReason::Stopping {
                        send_advisory(&mut ctx, client, ADVISE_DISCONNECT);
                    }
                    ctx.state.clear_client_routes(client);
                    ctx.state.remove_client(client);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::Broker;
    use crate::api::{
        Action, BrokerConfig, ClientId, CloseReason, Core, Effect, Event, EventKind, Level, Peer,
        Timestamp,
    };
    use bytes::Bytes;
    use rbus_wire::frame::{Flags, RawFrame, RawHeader};

    fn cfg(monitor: bool) -> BrokerConfig {
        BrokerConfig {
            euid: 0,
            traffic_monitor: monitor,
            log_level: Level::Debug,
        }
    }
    fn connect(b: &mut Broker, id: u64, ident: &str) -> Vec<Action> {
        b.handle(Event {
            now: Timestamp(0),
            kind: EventKind::Connected {
                client: ClientId(id),
                peer: Peer::Unix { cred: None },
                ident: ident.into(),
            },
        })
    }
    fn frame(flags: Flags, topic: &str, reply: &str, payload: &str) -> RawFrame {
        RawFrame::new(
            RawHeader {
                seq: 0,
                flags,
                control_data: 0,
                topic: Bytes::copy_from_slice(topic.as_bytes()),
                reply_topic: Bytes::copy_from_slice(reply.as_bytes()),
                roundtrip: None,
            },
            Bytes::copy_from_slice(payload.as_bytes()),
        )
    }
    fn subscribe_frame(
        flags: Flags,
        add: u32,
        topic: &str,
        route_id: u32,
        reply_topic: &str,
    ) -> RawFrame {
        frame(
            flags,
            "_RTROUTED.INBOX.SUBSCRIBE",
            reply_topic,
            &format!(r#"{{"add":{add},"topic":"{topic}","route_id":{route_id}}}"#),
        )
    }
    fn send(b: &mut Broker, client: u64, frame: RawFrame, now: u64) -> Vec<Action> {
        b.handle(Event {
            now: Timestamp(now),
            kind: EventKind::Frame {
                client: ClientId(client),
                frame,
            },
        })
    }
    fn sends(actions: &[Action]) -> Vec<(u64, Vec<u8>, u32, Vec<u8>)> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Send { client, frame } => Some((
                    client.0,
                    frame.header.topic.to_vec(),
                    frame.header.control_data,
                    frame.payload.to_vec(),
                )),
                _ => None,
            })
            .collect()
    }
    fn close(b: &mut Broker, id: u64, reason: CloseReason) -> Vec<Action> {
        b.handle(Event {
            now: Timestamp(0),
            kind: EventKind::Closed {
                client: ClientId(id),
                reason,
            },
        })
    }
    fn sub(b: &mut Broker, client: u64, topic: &str, route_id: u32) -> Vec<Action> {
        send(
            b,
            client,
            subscribe_frame(Flags::NONE, 1, topic, route_id, ""),
            0,
        )
    }
    fn setup() -> Broker {
        let mut b = Broker::new(cfg(false));
        connect(&mut b, 1, "c1");
        connect(&mut b, 2, "c2");
        b
    }
    #[test]
    fn s5_1_internal_route_registered_first() {
        let mut b = setup();
        sub(&mut b, 1, "c1.INBOX.r", 100);
        let out = send(
            &mut b,
            1,
            subscribe_frame(Flags::REQUEST, 1, "A.B", 1, "c1.INBOX.r"),
            0,
        );
        assert_eq!(
            sends(&out),
            vec![(1, b"c1.INBOX.r".to_vec(), 100, br#"{"result":0}"#.to_vec())]
        );
        let out = send(
            &mut b,
            1,
            frame(Flags::REQUEST, "_RTROUTED.INBOX.QUERY", "c1.INBOX.r", ""),
            0,
        );
        assert!(sends(&out).is_empty());
    }
    #[test]
    fn s5_1_closed_sends_disconnect_advisory_then_clears_routes() {
        let mut b = setup();
        sub(&mut b, 2, "_RTROUTED.ADVISORY", 9);
        let out = sub(&mut b, 1, "c1.INBOX.main", 1);
        assert_eq!(sends(&out)[0].3, br#"{"event":0,"inbox":"c1.INBOX.main"}"#);
        let out = close(&mut b, 1, CloseReason::Eof);
        assert_eq!(
            sends(&out),
            vec![(
                2,
                b"_RTROUTED.ADVISORY".to_vec(),
                9,
                br#"{"event":1,"inbox":"c1.INBOX.main"}"#.to_vec()
            )]
        );
        assert!(
            sends(&send(
                &mut b,
                2,
                frame(Flags::NONE, "c1.INBOX.main", "", ""),
                0
            ))
            .is_empty()
        );
    }
    #[test]
    fn s5_1_disconnect_advisory_without_inbox() {
        let mut b = setup();
        sub(&mut b, 2, "_RTROUTED.ADVISORY", 9);
        assert_eq!(
            sends(&close(&mut b, 1, CloseReason::ReadError))[0].3,
            br#"{"event":1,"inbox":""}"#
        );
    }
    #[test]
    fn s5_1_closed_client_does_not_get_its_own_advisory() {
        let mut b = setup();
        sub(&mut b, 1, "_RTROUTED.ADVISORY", 9);
        assert!(sends(&close(&mut b, 1, CloseReason::Eof)).is_empty());
    }
    #[test]
    fn s5_1_stopping_clears_routes_silently() {
        let mut b = setup();
        sub(&mut b, 2, "_RTROUTED.ADVISORY", 9);
        sub(&mut b, 1, "c1.INBOX.main", 1);
        assert!(close(&mut b, 1, CloseReason::Stopping).is_empty());
        assert!(
            sends(&send(
                &mut b,
                2,
                frame(Flags::NONE, "c1.INBOX.main", "", ""),
                0
            ))
            .is_empty()
        );
    }
    #[test]
    fn s5_1_unknown_and_duplicate_events_ignored() {
        let mut b = setup();
        assert!(sends(&send(&mut b, 7, frame(Flags::NONE, "x", "", ""), 0)).is_empty());
        assert!(sends(&close(&mut b, 7, CloseReason::Eof)).is_empty());
        assert!(sends(&connect(&mut b, 1, "other")).is_empty());
        let out = send(
            &mut b,
            1,
            frame(Flags::NONE, "_RTROUTED.INBOX.SUBSCRIBE", "", "{"),
            0,
        );
        assert!(out.iter().any(|a| matches!(a, Action::Effect(Effect::Log { level: Level::Warn, message }) if message.contains("Sender c1"))));
    }
    #[test]
    fn s5_1_one_closed_per_client() {
        let mut b = setup();
        sub(&mut b, 2, "_RTROUTED.ADVISORY", 9);
        sub(&mut b, 1, "c1.INBOX.main", 1);
        let out = close(&mut b, 1, CloseReason::Eof);
        assert_eq!(sends(&out).len(), 1);
        assert_eq!(sends(&out)[0].0, 2);
        assert!(sends(&close(&mut b, 1, CloseReason::Eof)).is_empty());
    }
    #[test]
    fn s5_2_throttle_uses_event_time() {
        let mut b = setup();
        sub(&mut b, 1, "X.A", 1);
        for (now, expected) in [(0, true), (1, false), (60_000, true)] {
            let out = send(
                &mut b,
                1,
                subscribe_frame(Flags::NONE, 1, "X.A", 1, ""),
                now,
            );
            assert_eq!(out.iter().any(|a| matches!(a, Action::Effect(Effect::Log { level: Level::Warn, message }) if message.starts_with("Rejecting Duplicate Registration of [X.A]"))), expected);
        }
    }
    #[test]
    fn traffic_monitor_flag_from_config() {
        for monitor in [true, false] {
            let mut b = Broker::new(cfg(monitor));
            connect(&mut b, 1, "c1");
            connect(&mut b, 2, "c2");
            sub(&mut b, 2, "X.A", 1);
            let out = send(&mut b, 1, frame(Flags::NONE, "X.A", "", "payload"), 0);
            let traffic = out
                .iter()
                .position(|a| matches!(a, Action::Effect(Effect::TrafficLog { .. })));
            let sent = out
                .iter()
                .position(|a| matches!(a, Action::Send { .. }))
                .unwrap();
            assert_eq!(traffic.is_some(), monitor);
            if let Some(index) = traffic {
                assert!(index < sent);
            }
        }
    }
    #[test]
    fn broker_is_core_object() {
        let mut core: Box<dyn Core<Effect = Effect>> = Box::new(Broker::new(cfg(false)));
        let out = core.handle(Event {
            now: Timestamp(0),
            kind: EventKind::Connected {
                client: ClientId(1),
                peer: Peer::Unix { cred: None },
                ident: "c1".into(),
            },
        });
        assert!(sends(&out).is_empty());
    }
}
