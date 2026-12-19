//! Hostile-input property tests for `rbus-broker-core` (plan section 7.1).
//!
//! Arbitrary payloads, flags, topics and event sequences must never panic the
//! broker core (`CLAUDE.md`: hostile input must never panic), and every
//! observable action must keep the routing invariants: sends only ever target
//! connected clients, `Closed` with reason `Stopping` is silent for a
//! connected client, and the core never emits transport-control actions.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use bytes::Bytes;
use proptest::collection::vec as prop_vec;
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::{Config as RunnerConfig, TestCaseError, TestRunner};
use rbus_broker_core::Broker;
use rbus_broker_core::api::{
    Action, BrokerConfig, ClientId, CloseReason, Core, Effect, Event, EventKind, Level, Peer,
    Timestamp,
};
use rbus_broker_core::cjson;
use rbus_wire::frame::{Flags, RawFrame, RawHeader};

/// The broker's subscribe control topic.
const SUBSCRIBE: &[u8] = b"_RTROUTED.INBOX.SUBSCRIBE";

/// Body registering `c1.INBOX.r` as client 1's reply route (route 100).
const REPLY_ROUTE: &[u8] = br#"{"add":1,"topic":"c1.INBOX.r","route_id":100}"#;

/// Broker configuration: no traffic monitor, full logging so hostile bytes
/// also flow through log formatting.
fn config() -> BrokerConfig {
    BrokerConfig {
        euid: 0,
        traffic_monitor: false,
        log_level: Level::Debug,
    }
}

/// Builds a raw frame with arbitrary header fields and payload.
fn frame(flags: u32, topic: &[u8], reply_topic: &[u8], payload: Vec<u8>) -> RawFrame {
    RawFrame::new(
        RawHeader {
            seq: 0,
            flags: Flags(flags),
            control_data: 0,
            topic: Bytes::copy_from_slice(topic),
            reply_topic: Bytes::copy_from_slice(reply_topic),
            roundtrip: None,
        },
        payload,
    )
}

/// Delivers one frame to the core and returns its actions.
fn send(broker: &mut Broker, client: u64, now: u64, frame: RawFrame) -> Vec<Action> {
    broker.handle(Event {
        now: Timestamp(now),
        kind: EventKind::Frame {
            client: ClientId(client),
            frame,
        },
    })
}

/// A broker with clients 1 and 2 connected and client 1's reply route added.
fn setup() -> Broker {
    let mut broker = Broker::new(config());
    for id in 1..=2u64 {
        broker.handle(Event {
            now: Timestamp(0),
            kind: EventKind::Connected {
                client: ClientId(id),
                peer: Peer::Unix { cred: None },
                ident: format!("c{id}"),
            },
        });
    }
    send(
        &mut broker,
        1,
        0,
        frame(0, SUBSCRIBE, b"c1.INBOX.r", REPLY_ROUTE.to_vec()),
    );
    broker
}

/// Checks that every `Send` in `actions` targets one of `known`.
fn check_sends(actions: &[Action], known: &[ClientId]) -> Result<(), String> {
    for action in actions {
        if let Action::Send { client, .. } = action {
            if !known.contains(client) {
                return Err(format!(
                    "Send to {client:?}, known {known:?}, actions {actions:?}"
                ));
            }
        }
    }
    Ok(())
}

/// Runs one hostile SUBSCRIBE payload through the [`setup`] broker.
fn hostile_subscribe(payload: Vec<u8>, flags: u32) -> Result<(), String> {
    let mut broker = setup();
    let actions = send(
        &mut broker,
        1,
        1,
        frame(flags, SUBSCRIBE, b"c1.INBOX.r", payload),
    );
    check_sends(&actions, &[ClientId(1), ClientId(2)])
}

/// Arbitrary bytes as the body of a SUBSCRIBE frame from client 1.
#[test]
fn hostile_subscribe_payload_never_panics() {
    let runner_config = RunnerConfig {
        cases: 512,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(runner_config);
    runner
        .run(
            &(prop_vec(any::<u8>(), 0..2048), any::<u32>()),
            |(payload, flags)| {
                hostile_subscribe(payload, flags).map_err(|error| TestCaseError::Fail(error.into()))
            },
        )
        .expect("hostile SUBSCRIBE payload must never panic the broker");
}

/// Random bytes drawn from a JSON-ish alphabet.
fn json_chars() -> impl Strategy<Value = Vec<u8>> {
    prop_vec(
        select(vec![
            b'{', b'}', b'[', b']', b'"', b':', b',', b'\\', b'u', b'1', b'-', b'.', b'e', b' ',
            0u8, 0xff, b'a',
        ]),
        0..512,
    )
}

/// JSON-shaped hostile payloads: raw alphabet noise, and the same noise after
/// a subscribe prefix that opens a string.
fn json_shaped() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        json_chars(),
        json_chars().prop_map(|tail| {
            let mut payload = b"{\"add\":1,\"topic\":\"".to_vec();
            payload.extend(tail);
            payload
        }),
    ]
}

/// JSON-biased hostile bytes as the body of a SUBSCRIBE frame from client 1.
#[test]
fn hostile_json_shaped_payload_never_panics() {
    let runner_config = RunnerConfig {
        cases: 512,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(runner_config);
    runner
        .run(&(json_shaped(), any::<u32>()), |(payload, flags)| {
            hostile_subscribe(payload, flags).map_err(|error| TestCaseError::Fail(error.into()))
        })
        .expect("JSON-shaped SUBSCRIBE payload must never panic the broker");
}

/// One hostile frame from client 1 or 2: arbitrary topics, flags and payload.
fn hostile_topics(
    topic: Vec<u8>,
    reply_topic: Vec<u8>,
    flags: u32,
    payload: Vec<u8>,
    sender: u64,
) -> Result<(), String> {
    let mut broker = setup();
    let actions = send(
        &mut broker,
        sender,
        1,
        frame(flags, &topic, &reply_topic, payload),
    );
    check_sends(&actions, &[ClientId(1), ClientId(2)])
}

/// Arbitrary topic and reply-topic bytes (including NUL and 0xff), arbitrary
/// flags and a short arbitrary payload.
#[test]
fn hostile_topics_never_panic() {
    let runner_config = RunnerConfig {
        cases: 512,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(runner_config);
    runner
        .run(
            &(
                prop_vec(any::<u8>(), 0..300),
                prop_vec(any::<u8>(), 0..300),
                any::<u32>(),
                prop_vec(any::<u8>(), 0..64),
                select(vec![1u64, 2]),
            ),
            |(topic, reply_topic, flags, payload, sender)| {
                hostile_topics(topic, reply_topic, flags, payload, sender)
                    .map_err(|error| TestCaseError::Fail(error.into()))
            },
        )
        .expect("hostile topics must never panic the broker");
}

const DISCOVERY_TOPICS: [&[u8]; 4] = [
    b"_RTROUTED.INBOX.QUERY",
    b"_registered_components",
    b"_enumerate_elements",
    b"_trace_origin_object",
];

fn hostile_discovery(payload: &[u8]) -> Result<(), String> {
    for topic in DISCOVERY_TOPICS {
        let mut broker = setup();
        let actions = send(
            &mut broker,
            1,
            1,
            frame(Flags::REQUEST.0, topic, b"c1.INBOX.r", payload.to_vec()),
        );
        check_sends(&actions, &[ClientId(1)])?;
        if actions
            .iter()
            .any(|action| !matches!(action, Action::Send { .. } | Action::Effect(_)))
        {
            return Err(format!("unexpected action for {topic:?}: {actions:?}"));
        }
        let reply_count = actions
            .iter()
            .filter(|action| matches!(action, Action::Send { .. }))
            .count();
        if topic == b"_registered_components" && reply_count != 1 {
            return Err(format!("expected one components reply: {actions:?}"));
        }
        if actions
            .iter()
            .filter(|action| matches!(action, Action::Send { .. }))
            .count()
            > 1
        {
            return Err(format!("multiple replies for {topic:?}: {actions:?}"));
        }
    }
    Ok(())
}

#[test]
fn discovery_valid_bodies_each_get_one_reply() {
    for (topic, payload) in [
        (DISCOVERY_TOPICS[0], br#"{"expression":"X"}"#.as_slice()),
        (DISCOVERY_TOPICS[1], b"{}".as_slice()),
        (DISCOVERY_TOPICS[2], br#"{"expression":"X"}"#.as_slice()),
        (
            DISCOVERY_TOPICS[3],
            br#"{"count":1,"items":["X"]}"#.as_slice(),
        ),
    ] {
        let mut broker = setup();
        let actions = send(
            &mut broker,
            1,
            1,
            frame(Flags::REQUEST.0, topic, b"c1.INBOX.r", payload.to_vec()),
        );
        assert!(
            actions
                .iter()
                .all(|action| matches!(action, Action::Send { .. } | Action::Effect(_)))
        );
        check_sends(&actions, &[ClientId(1)]).unwrap();
        assert_eq!(
            actions
                .iter()
                .filter(|action| matches!(action, Action::Send { .. }))
                .count(),
            1,
            "{topic:?}: {actions:?}"
        );
    }
}

#[test]
fn hostile_discovery_random_bodies_never_panic() {
    let mut runner = TestRunner::new(RunnerConfig {
        cases: 512,
        ..RunnerConfig::default()
    });
    runner
        .run(
            &prop_oneof![prop_vec(any::<u8>(), 0..4096), json_shaped()],
            |payload| {
                hostile_discovery(&payload).map_err(|error| TestCaseError::Fail(error.into()))
            },
        )
        .expect("hostile discovery bodies must not panic or produce multiple replies");
}

#[test]
fn hostile_discovery_truncated_and_extreme_bodies() {
    let inputs: &[&[u8]] = &[
        br#"{"expression":"X.A","count":2,"items":["X.A","X.B"]}"#,
        br#"{"count":2147483647,"items":["X"]}"#,
        br#"{"count":1,"items":42,"expression":false}"#,
        br#"{"count":{},"items":null,"expression":[]}"#,
    ];
    for input in inputs {
        for end in 0..=input.len() {
            hostile_discovery(&input[..end]).unwrap();
        }
    }
    let mut nested = vec![b'['; 10_000];
    hostile_discovery(&nested).unwrap();
    nested.extend(vec![b']'; 10_000]);
    hostile_discovery(&nested).unwrap();
}

/// Topic selection for sequence ops; [`TopicSel::Inbox`] materializes per op
/// client id, matching the pool `c{id}.INBOX.r`.
#[derive(Clone, Copy, Debug)]
enum TopicSel {
    /// `A.B`: a plain instance.
    Ab,
    /// `A.*`: a one-level wildcard.
    AWildcard,
    /// `A.>`: a multi-level wildcard.
    ARest,
    /// `T.{i}.X`: a table subscription.
    TableInstance,
    /// `T.1.X`: an instance under the same table.
    TableOne,
    /// `_RTROUTED.ADVISORY`: the advisory topic.
    Advisory,
    /// `_RTROUTED.INBOX.SUBSCRIBE`: the subscribe control topic.
    Subscribe,
    /// `c{id}.INBOX.r`: the sending client's reply route.
    Inbox,
    /// ``: the empty expression.
    Empty,
}

impl TopicSel {
    /// Materializes the topic for the op's client id.
    fn bytes(self, id: u64) -> Vec<u8> {
        match self {
            Self::Ab => b"A.B".to_vec(),
            Self::AWildcard => b"A.*".to_vec(),
            Self::ARest => b"A.>".to_vec(),
            Self::TableInstance => b"T.{i}.X".to_vec(),
            Self::TableOne => b"T.1.X".to_vec(),
            Self::Advisory => b"_RTROUTED.ADVISORY".to_vec(),
            Self::Subscribe => SUBSCRIBE.to_vec(),
            Self::Inbox => format!("c{id}.INBOX.r").into_bytes(),
            Self::Empty => Vec::new(),
        }
    }
}

/// One generated operation in a hostile event sequence.
#[derive(Clone, Debug)]
enum Op {
    /// `EventKind::Connected`, even for an id that is already connected.
    Connect(u64),
    /// `EventKind::Closed`, even for an id that is not connected.
    Close(u64, CloseReason),
    /// A SUBSCRIBE frame from `id` on `_RTROUTED.INBOX.SUBSCRIBE`.
    Subscribe {
        /// Sending client.
        id: u64,
        /// Requested add value.
        add: u32,
        /// Subscribed topic.
        topic: TopicSel,
        /// Requested route id.
        route_id: u32,
        /// Whether the frame carries `Flags::REQUEST`.
        request: bool,
    },
    /// A plain frame from `id` to a pool topic.
    Send {
        /// Sending client.
        id: u64,
        /// Destination topic.
        topic: TopicSel,
        /// Header flag bits.
        flags: u32,
        /// Frame body.
        payload: Vec<u8>,
    },
}

/// Client ids 1 through 4.
fn client_id() -> impl Strategy<Value = u64> {
    select(vec![1u64, 2, 3, 4])
}

/// Every [`CloseReason`] variant.
fn close_reason() -> impl Strategy<Value = CloseReason> {
    select(vec![
        CloseReason::Eof,
        CloseReason::ReadError,
        CloseReason::BadFrame,
        CloseReason::QueueFull,
        CloseReason::WriteError,
        CloseReason::Disconnected,
        CloseReason::Stopping,
    ])
}

/// Every pool topic.
fn topic_sel() -> impl Strategy<Value = TopicSel> {
    select(vec![
        TopicSel::Ab,
        TopicSel::AWildcard,
        TopicSel::ARest,
        TopicSel::TableInstance,
        TopicSel::TableOne,
        TopicSel::Advisory,
        TopicSel::Subscribe,
        TopicSel::Inbox,
        TopicSel::Empty,
    ])
}

/// One sequence operation.
fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        client_id().prop_map(Op::Connect),
        (client_id(), close_reason()).prop_map(|(id, reason)| Op::Close(id, reason)),
        (
            client_id(),
            select(vec![0u32, 1, 2]),
            topic_sel(),
            0..4u32,
            any::<bool>(),
        )
            .prop_map(|(id, add, topic, route_id, request)| Op::Subscribe {
                id,
                add,
                topic,
                route_id,
                request,
            }),
        (
            client_id(),
            topic_sel(),
            select(vec![0u32, 1, 2, 0x11]),
            prop_vec(any::<u8>(), 0..32),
        )
            .prop_map(|(id, topic, flags, payload)| Op::Send {
                id,
                topic,
                flags,
                payload,
            }),
    ]
}

/// Delivers one op's event and returns the actions; `connected` tracks the
/// ids the test has connected and not yet closed.
fn apply_op(broker: &mut Broker, op: &Op, connected: &mut BTreeSet<u64>, now: u64) -> Vec<Action> {
    match *op {
        Op::Connect(id) => {
            connected.insert(id);
            broker.handle(Event {
                now: Timestamp(now),
                kind: EventKind::Connected {
                    client: ClientId(id),
                    peer: Peer::Unix { cred: None },
                    ident: format!("c{id}"),
                },
            })
        }
        Op::Close(id, reason) => {
            connected.remove(&id);
            broker.handle(Event {
                now: Timestamp(now),
                kind: EventKind::Closed {
                    client: ClientId(id),
                    reason,
                },
            })
        }
        Op::Subscribe {
            id,
            add,
            topic,
            route_id,
            request,
        } => {
            // The pool holds no quotes or backslashes, so embedding the topic
            // raw keeps the body valid JSON.
            let body = format!(
                "{{\"add\":{add},\"topic\":\"{}\",\"route_id\":{route_id}}}",
                String::from_utf8_lossy(&topic.bytes(id))
            );
            let flags = if request {
                Flags::REQUEST.0
            } else {
                Flags::NONE.0
            };
            let reply_topic = format!("c{id}.INBOX.r").into_bytes();
            send(
                broker,
                id,
                now,
                frame(flags, SUBSCRIBE, &reply_topic, body.into_bytes()),
            )
        }
        Op::Send {
            id,
            topic,
            flags,
            ref payload,
        } => {
            let reply_topic = format!("c{id}.INBOX.r").into_bytes();
            send(
                broker,
                id,
                now,
                frame(flags, &topic.bytes(id), &reply_topic, payload.clone()),
            )
        }
    }
}

/// Checks the invariants on one op's actions: sends target connected clients
/// only (for `Close` the closed id is already excluded), the core never emits
/// transport-control actions, and a `Stopping` close is silent. The plan
/// (5.1, "no disconnect advisories for Stopping") and rule
/// `s5_1_stopping_clears_routes_silently` pin complete silence for a
/// connected client; `Closed` for an id the core does not know is logged at
/// Debug and ignored (`s5_1_unknown_and_duplicate_events_ignored`), so that
/// case may only return log effects.
fn check_actions(
    op: &Op,
    actions: &[Action],
    connected: &BTreeSet<u64>,
    was_connected: bool,
    step: usize,
) -> Result<(), String> {
    for action in actions {
        match action {
            Action::Send { client, .. } => {
                if !connected.contains(&client.0) {
                    return Err(format!(
                        "step {step} {op:?}: Send to {client:?}, connected {connected:?}"
                    ));
                }
            }
            Action::Disconnect { .. } | Action::Stop | Action::Listen { .. } => {
                return Err(format!("step {step} {op:?}: transport action {action:?}"));
            }
            Action::Effect(_) => {}
        }
    }
    if matches!(op, Op::Close(_, CloseReason::Stopping)) {
        let noisy: Vec<_> = actions
            .iter()
            .filter(|action| was_connected || !matches!(action, Action::Effect(Effect::Log { .. })))
            .collect();
        if !noisy.is_empty() {
            return Err(format!("step {step} {op:?}: Stopping returned {noisy:?}"));
        }
    }
    Ok(())
}

/// Runs one generated event sequence, checking the invariants after every op
/// with `now` advancing by 1 ms per op.
fn run_sequence(ops: &[Op]) -> Result<(), String> {
    let mut broker = Broker::new(config());
    let mut connected = BTreeSet::new();
    for (step, op) in ops.iter().enumerate() {
        let was_connected = match *op {
            Op::Close(id, _) => connected.contains(&id),
            _ => true,
        };
        let actions = apply_op(&mut broker, op, &mut connected, step as u64);
        check_actions(op, &actions, &connected, was_connected, step)?;
    }
    Ok(())
}

/// Sequences of Connect, Close, Subscribe and Send events over client ids 1
/// through 4, including duplicate connects and closes of absent ids.
#[test]
fn hostile_event_sequences_keep_invariants() {
    let runner_config = RunnerConfig {
        cases: 256,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(runner_config);
    runner
        .run(&prop_vec(op(), 0..60), |ops| {
            run_sequence(&ops).map_err(|error| TestCaseError::Fail(error.into()))
        })
        .expect("hostile event sequences must keep the broker invariants");
}

/// Deeply nested request bodies must fail or parse within a 256 KiB stack,
/// and a nested SUBSCRIBE body must get the same reply as any bad body.
#[test]
fn deep_nesting_does_not_overflow() {
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            let open = vec![b'['; 10_000];
            assert!(cjson::parse(&open).is_none(), "unclosed arrays must fail");
            let mut balanced = vec![b'['; 1_000];
            balanced.resize(2_000, b']');
            assert!(cjson::parse(&balanced).is_some(), "depth 1000 must parse");
            let mut objects = Vec::new();
            for _ in 0..10_000 {
                objects.extend_from_slice(b"{\"a\":");
            }
            assert!(
                cjson::parse(&objects).is_none(),
                "unclosed objects must fail"
            );

            let mut broker = setup();
            let actions = send(
                &mut broker,
                1,
                1,
                frame(
                    Flags::REQUEST.0,
                    SUBSCRIBE,
                    b"c1.INBOX.r",
                    vec![b'['; 10_000],
                ),
            );
            let sends: Vec<_> = actions
                .iter()
                .filter_map(|action| match action {
                    Action::Send { client, frame } => Some((client, frame)),
                    _ => None,
                })
                .collect();
            assert_eq!(sends.len(), 1, "one reply expected: {actions:?}");
            assert_eq!(*sends[0].0, ClientId(1));
            let expected: &[u8] = br#"{"result":1}"#;
            assert_eq!(sends[0].1.payload.as_ref(), expected);
        })
        .unwrap()
        .join()
        .unwrap();
}

/// Parses arbitrary bytes and touches the accessors of any result.
fn cjson_round(payload: Vec<u8>) {
    if let Some(value) = cjson::parse(&payload) {
        let keys: &[&[u8]] = &[b"add", b"topic", b"route_id", b"", b"ADD"];
        for key in keys {
            if let Some(item) = value.get_object_item(key) {
                let _ = item.valueint();
                let _ = item.valuestring();
            }
        }
        let _ = value.valueint();
        let _ = value.valuestring();
    }
}

/// Arbitrary bytes through `cjson::parse` and its accessors.
#[test]
fn cjson_parse_never_panics() {
    let runner_config = RunnerConfig {
        cases: 1024,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(runner_config);
    runner
        .run(&prop_vec(any::<u8>(), 0..4096), |payload| {
            cjson_round(payload);
            Ok(())
        })
        .expect("cjson::parse must never panic on arbitrary bytes");
}
