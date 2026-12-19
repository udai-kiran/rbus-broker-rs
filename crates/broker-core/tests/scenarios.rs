//! End-to-end scenarios driven through the public [`Core`] API.
//!
//! Each scenario feeds [`Event`]s to a [`Broker`] and asserts the complete
//! [`Action::Send`] list it produces: destination client and, for every frame,
//! topic, reply topic, flags, sequence, control data and payload.
#![forbid(unsafe_code)]

use bytes::Bytes;
use rbus_broker_core::{
    Broker,
    api::{
        Action, BrokerConfig, ClientId, CloseReason, Core, Event, EventKind, Level, Peer, Timestamp,
    },
};
use rbus_wire::frame::{Flags, RawFrame, RawHeader};

/// The scenario configuration: root, no traffic monitor, debug logging.
fn broker() -> Broker {
    Broker::new(BrokerConfig {
        euid: 0,
        traffic_monitor: false,
        log_level: Level::Debug,
    })
}

/// A `Connected` event for `id`.
fn connect(id: u64, ident: &str) -> Event {
    Event {
        now: Timestamp(0),
        kind: EventKind::Connected {
            client: ClientId(id),
            peer: Peer::Unix { cred: None },
            ident: ident.to_owned(),
        },
    }
}

/// A `Closed` event for `id`.
fn closed(id: u64, reason: CloseReason) -> Event {
    Event {
        now: Timestamp(0),
        kind: EventKind::Closed {
            client: ClientId(id),
            reason,
        },
    }
}

/// A frame with every header field explicit, for sent and expected frames.
fn raw(
    seq: u32,
    flags: u32,
    control_data: u32,
    topic: &str,
    reply_topic: &str,
    payload: &[u8],
) -> RawFrame {
    RawFrame::new(
        RawHeader {
            seq,
            flags: Flags(flags),
            control_data,
            topic: Bytes::copy_from_slice(topic.as_bytes()),
            reply_topic: Bytes::copy_from_slice(reply_topic.as_bytes()),
            roundtrip: None,
        },
        Bytes::copy_from_slice(payload),
    )
}

/// A `Frame` event from `id`.
fn frame(id: u64, seq: u32, flags: u32, topic: &str, reply_topic: &str, payload: &[u8]) -> Event {
    Event {
        now: Timestamp(0),
        kind: EventKind::Frame {
            client: ClientId(id),
            frame: raw(seq, flags, 0, topic, reply_topic, payload),
        },
    }
}

/// A `_RTROUTED.INBOX.SUBSCRIBE` frame with body
/// `{"add":<add>,"topic":"<topic>","route_id":<route_id>}`.
fn subscribe(
    id: u64,
    add: u32,
    topic: &str,
    route_id: u32,
    request: bool,
    reply_topic: &str,
) -> Event {
    frame(
        id,
        0,
        u32::from(request),
        "_RTROUTED.INBOX.SUBSCRIBE",
        reply_topic,
        format!(r#"{{"add":{add},"topic":"{topic}","route_id":{route_id}}}"#).as_bytes(),
    )
}

/// The `Send` actions among `actions`, as `(destination client, frame)` pairs.
fn sends(actions: &[Action]) -> Vec<(u64, RawFrame)> {
    actions
        .iter()
        .filter_map(|action| match action {
            Action::Send { client, frame } => Some((client.0, frame.clone())),
            _ => None,
        })
        .collect()
}

/// The `Send` list sorted by destination client, for multi-recipient fan-out
/// where tree order is not asserted.
fn sorted(mut sent: Vec<(u64, RawFrame)>) -> Vec<(u64, RawFrame)> {
    sent.sort_by_key(|(client, _)| *client);
    sent
}

#[test]
fn scenario_request_response_round_trip() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "provider"))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "p.INBOX.1", 1, false, ""))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "Device.Foo", 2, false, ""))).is_empty());
    assert!(sends(&b.handle(connect(2, "consumer"))).is_empty());
    assert!(sends(&b.handle(subscribe(2, 1, "c.INBOX.2", 7, false, ""))).is_empty());

    // The request is forwarded to the provider with its own route id (2) as
    // control data and the header otherwise untouched.
    let out = b.handle(frame(2, 42, 1, "Device.Foo", "c.INBOX.2", b"q"));
    assert_eq!(
        sends(&out),
        vec![(1, raw(42, 1, 2, "Device.Foo", "c.INBOX.2", b"q"))]
    );

    // The response addressed to the consumer's inbox is forwarded with the
    // consumer's route id (7) as control data and the header otherwise
    // untouched.
    let out = b.handle(frame(1, 42, 2, "c.INBOX.2", "Device.Foo", b"r"));
    assert_eq!(
        sends(&out),
        vec![(2, raw(42, 2, 7, "c.INBOX.2", "Device.Foo", b"r"))]
    );
}

#[test]
fn scenario_provider_gone_request_bounced() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "provider"))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "p.INBOX.1", 1, false, ""))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "Device.Foo", 2, false, ""))).is_empty());
    assert!(sends(&b.handle(connect(2, "consumer"))).is_empty());
    assert!(sends(&b.handle(subscribe(2, 1, "c.INBOX.2", 7, false, ""))).is_empty());

    // The provider goes away; there are no advisory subscribers.
    assert!(sends(&b.handle(closed(1, CloseReason::Eof))).is_empty());

    // No route is left for Device.Foo, so the request bounces to its own
    // reply topic with RESPONSE|UNDELIVERABLE (6) and an empty payload.
    let out = b.handle(frame(2, 42, 1, "Device.Foo", "c.INBOX.2", b"q"));
    assert_eq!(
        sends(&out),
        vec![(2, raw(42, 6, 7, "c.INBOX.2", "c.INBOX.2", b""))]
    );
}

#[test]
fn scenario_advisory_lifecycle() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(3, "monitor"))).is_empty());
    assert!(sends(&b.handle(subscribe(3, 1, "_RTROUTED.ADVISORY", 1, false, ""))).is_empty());

    assert!(sends(&b.handle(connect(1, "client1"))).is_empty());
    // Registering the inbox triggers the connect advisory (event 0) to the
    // monitor first, then the request's own result reply.
    let out = b.handle(subscribe(1, 1, "c1.INBOX.main", 1, true, "c1.INBOX.main"));
    assert_eq!(
        sends(&out),
        vec![
            (
                3,
                raw(
                    0,
                    0,
                    1,
                    "_RTROUTED.ADVISORY",
                    "",
                    br#"{"event":0,"inbox":"c1.INBOX.main"}"#,
                ),
            ),
            (
                1,
                raw(
                    0,
                    2,
                    1,
                    "c1.INBOX.main",
                    "_RTROUTED.INBOX.SUBSCRIBE",
                    br#"{"result":0}"#,
                ),
            ),
        ]
    );

    // A non-stopping close emits the disconnect advisory (event 1).
    let out = b.handle(closed(1, CloseReason::ReadError));
    assert_eq!(
        sends(&out),
        vec![(
            3,
            raw(
                0,
                0,
                1,
                "_RTROUTED.ADVISORY",
                "",
                br#"{"event":1,"inbox":"c1.INBOX.main"}"#,
            ),
        )]
    );

    // The monitor itself goes away during shutdown: no advisory, no actions.
    assert!(b.handle(closed(3, CloseReason::Stopping)).is_empty());
}

#[test]
fn scenario_event_fan_out() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "publisher"))).is_empty());
    assert!(sends(&b.handle(connect(2, "sub2"))).is_empty());
    assert!(sends(&b.handle(connect(3, "sub3"))).is_empty());
    assert!(sends(&b.handle(subscribe(2, 1, "Device.Ev", 5, false, ""))).is_empty());
    assert!(sends(&b.handle(subscribe(3, 1, "Device.Ev", 6, false, ""))).is_empty());

    // One publish, one Send per subscriber in registration order, each with
    // its own route id as control data.
    let out = b.handle(frame(1, 0, 0, "Device.Ev", "", b"p"));
    assert_eq!(
        sends(&out),
        vec![
            (2, raw(0, 0, 5, "Device.Ev", "", b"p")),
            (3, raw(0, 0, 6, "Device.Ev", "", b"p")),
        ]
    );

    // Subscriber 2 unsubscribes route 5 from Device.Ev.
    assert!(sends(&b.handle(subscribe(2, 0, "Device.Ev", 5, false, ""))).is_empty());
    // The next publish goes only to subscriber 3.
    let out = b.handle(frame(1, 0, 0, "Device.Ev", "", b"p"));
    assert_eq!(sends(&out), vec![(3, raw(0, 0, 6, "Device.Ev", "", b"p"))]);
}

/// `*` is not a wildcard subscription in rtrouted. In a lookup, a query token
/// starting with a digit, `[` or `*` matches a `{i}` table node
/// (`rbus src/rtmessage/rtRoutingTree.c:244-256`, see also the tree test
/// `s5_3_table_curly_matches_alias`), so `T.1.X`, `T.*.X` and `T.[a].X` all
/// resolve to the table subscription `T.{i}.X`, while a publish to `A.D`
/// matches nothing. A partial path ending in `.` (an interior node) selects
/// the routes registered below it, each once.
#[test]
fn scenario_table_instances_and_alias() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "c1"))).is_empty());
    assert!(sends(&b.handle(connect(2, "c2"))).is_empty());
    assert!(sends(&b.handle(connect(3, "publisher"))).is_empty());
    // Only the non-instance path (with {i}) gets registered.
    assert!(sends(&b.handle(subscribe(1, 1, "T.{i}.X", 1, false, ""))).is_empty());
    assert!(sends(&b.handle(subscribe(2, 1, "A.B", 1, false, ""))).is_empty());
    // The second subscribe with route_id 1 adds A.C as an alias of the A.B
    // route.
    assert!(sends(&b.handle(subscribe(2, 1, "A.C", 1, false, ""))).is_empty());

    // An instance id, a `*` query token and a `[a]` alias each match the `{i}`
    // table node: exactly one Send per publish, to client 1 with its route id
    // as control data, the topic as published and the payload untouched. As
    // for multi-recipient fan-out, sent lists are compared sorted by client.
    for topic in ["T.1.X", "T.*.X", "T.[a].X"] {
        let out = sends(&b.handle(frame(3, 0, 0, topic, "", b"p")));
        assert_eq!(sorted(out), vec![(1, raw(0, 0, 1, topic, "", b"p"))]);
    }

    // Both aliases resolve to the same route (client 2's route 1).
    let out = sends(&b.handle(frame(3, 0, 0, "A.B", "", b"p")));
    assert_eq!(sorted(out), vec![(2, raw(0, 0, 1, "A.B", "", b"p"))]);
    let out = sends(&b.handle(frame(3, 0, 0, "A.C", "", b"p")));
    assert_eq!(sorted(out), vec![(2, raw(0, 0, 1, "A.C", "", b"p"))]);

    // Nothing matches A.D.
    assert!(sends(&b.handle(frame(3, 0, 0, "A.D", "", b"p"))).is_empty());

    // A partial path ending in `.` selects the routes registered below the
    // node, each once: the aliased route appears in a single Send
    // (rbus src/rtmessage/rtRoutingTree.c:586). Without the dot, `A` is an
    // ordinary topic with no route of its own.
    let out = sends(&b.handle(frame(3, 0, 0, "A.", "", b"p")));
    assert_eq!(sorted(out), vec![(2, raw(0, 0, 1, "A.", "", b"p"))]);
    assert!(sends(&b.handle(frame(3, 0, 0, "A", "", b"p"))).is_empty());
}

/// D17 divergence: a truncated SUBSCRIBE body is not completed by bytes an
/// earlier frame left in the receive buffer. The C broker hands the parser the
/// whole receive buffer (cJSON stops at the payload end, so stale bytes past
/// the payload can make it accept the registration); we parse only the
/// frame's payload, so the truncated body fails to parse and the reply is
/// `{"result":1}` instead of a completed registration.
#[test]
fn d17_truncated_body_is_not_completed_by_earlier_frame() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "c1"))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "c1.INBOX.r", 100, false, ""))).is_empty());

    let body = br#"{"add":1,"topic":"Long.Topic.Name.For.D17","route_id":3}"#;
    let out = b.handle(frame(
        1,
        0,
        1,
        "_RTROUTED.INBOX.SUBSCRIBE",
        "c1.INBOX.r",
        body,
    ));
    assert_eq!(
        sends(&out),
        vec![(
            1,
            raw(
                0,
                2,
                100,
                "c1.INBOX.r",
                "_RTROUTED.INBOX.SUBSCRIBE",
                br#"{"result":0}"#,
            ),
        )]
    );

    let truncated = &body[..body.len() / 2];
    let out = b.handle(frame(
        1,
        0,
        1,
        "_RTROUTED.INBOX.SUBSCRIBE",
        "c1.INBOX.r",
        truncated,
    ));
    assert_eq!(
        sends(&out),
        vec![(
            1,
            raw(
                0,
                2,
                100,
                "c1.INBOX.r",
                "_RTROUTED.INBOX.SUBSCRIBE",
                br#"{"result":1}"#,
            ),
        )]
    );
}

#[test]
fn scenario_subscribe_without_request_has_no_reply() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "c1"))).is_empty());
    // A valid SUBSCRIBE without the REQUEST flag gets no reply.
    assert!(sends(&b.handle(subscribe(1, 1, "Plain.Topic", 1, false, ""))).is_empty());
    // The registration still took effect: a publish (flags 0) from another
    // client is delivered to the subscriber with its route id (1) as control
    // data.
    assert!(sends(&b.handle(connect(2, "c2"))).is_empty());
    let out = b.handle(frame(2, 0, 0, "Plain.Topic", "", b"p"));
    assert_eq!(
        sends(&out),
        vec![(1, raw(0, 0, 1, "Plain.Topic", "", b"p"))]
    );
}

#[test]
fn d6_discovery_lists_no_monitor_route() {
    let mut b = Broker::new(BrokerConfig {
        euid: 0,
        traffic_monitor: true,
        log_level: Level::Debug,
    });
    assert!(sends(&b.handle(connect(1, "c1"))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "c1.INBOX.r", 100, false, ""))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "Device.Foo", 101, false, ""))).is_empty());
    let out = b.handle(frame(
        1,
        42,
        1,
        "_registered_components",
        "c1.INBOX.r",
        b"{}",
    ));
    assert_eq!(
        sends(&out),
        vec![(
            1,
            raw(
                42,
                2,
                100,
                "c1.INBOX.r",
                "_registered_components",
                br#"{"count":2,"items":["c1.INBOX.r","Device.Foo"]}"#
            )
        )]
    );
}

#[test]
fn d17_discovery_truncated_body_gets_no_reply() {
    let mut b = broker();
    assert!(sends(&b.handle(connect(1, "c1"))).is_empty());
    assert!(sends(&b.handle(subscribe(1, 1, "c1.INBOX.r", 100, false, ""))).is_empty());
    let body = br#"{"expression":"Long.Topic.Name.For.Discovery"}"#;
    let out = b.handle(frame(1, 42, 1, "_RTROUTED.INBOX.QUERY", "c1.INBOX.r", body));
    assert_eq!(
        sends(&out),
        vec![(
            1,
            raw(
                42,
                2,
                100,
                "c1.INBOX.r",
                "_RTROUTED.INBOX.QUERY",
                br#"{"result":0,"count":0}"#
            )
        )]
    );
    let out = b.handle(frame(
        1,
        43,
        1,
        "_RTROUTED.INBOX.QUERY",
        "c1.INBOX.r",
        &body[..body.len() / 2],
    ));
    assert!(sends(&out).is_empty());
}
