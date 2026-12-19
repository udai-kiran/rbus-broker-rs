//! Discovery requests handled by the internal route (plan 5.8).

use bytes::Bytes;
use rbus_wire::frame::{Flags, RawHeader};

use crate::api::{ClientId, Level};
use crate::cjson::{self, Value};
use crate::ctx::Ctx;
use crate::handlers::subscribe::validate_string;
use crate::outbound::{reply_header, send_message};
use crate::reply::Reply;

const MAX_TRACE_REPLY: usize = 16 * 1024 * 1024;

fn parse(ctx: &mut Ctx<'_>, sender: ClientId, payload: &[u8], message: &str) -> Option<Value> {
    // rbus src/rtmessage/rtrouted.c:1031-1035
    let value = cjson::parse(payload);
    if value.is_none() {
        let ident = ctx
            .state
            .client(sender)
            .map(|c| c.ident.clone())
            .unwrap_or_default();
        ctx.log(Level::Warn, || message.to_owned());
        ctx.log(Level::Warn, || format!("Sender {ident}"));
    }
    value
}

fn request(ctx: &mut Ctx<'_>, header: &RawHeader, message: &str) -> bool {
    if header.flags.contains(Flags::REQUEST) {
        true
    } else {
        ctx.log(Level::Error, || message.to_owned());
        false
    }
}

fn send(ctx: &mut Ctx<'_>, header: &RawHeader, body: Reply, failure: &str) {
    if !send_message(
        ctx,
        &reply_header(header),
        &Bytes::from(body.encode()),
        None,
    ) {
        ctx.log(Level::Info, || failure.to_owned());
    }
}

fn error() -> Reply {
    let mut reply = Reply::new();
    reply.add_int("result", 1);
    reply
}

// rbus src/rtmessage/rtrouted.c:984-1023
pub(crate) fn components(
    ctx: &mut Ctx<'_>,
    _sender: ClientId,
    header: &RawHeader,
    _payload: &[u8],
) {
    if !request(
        ctx,
        header,
        "Cannot create response message to registered components.",
    ) {
        return;
    }
    let routes: Vec<_> = ctx
        .state
        .routes()
        .iter()
        .filter(|r| !r.expression.is_empty() && !r.expression.starts_with(b"_"))
        .collect();
    let mut body = Reply::new();
    body.add_int("count", routes.len() as i32);
    for route in routes {
        body.add_string("items", &route.expression);
    }
    send(
        ctx,
        header,
        body,
        "rtRouted_OnMessageDiscoverRegisteredComponents() Response couldn't be sent.",
    );
}

// rbus src/rtmessage/rtrouted.c:1026-1078
pub(crate) fn query(ctx: &mut Ctx<'_>, sender: ClientId, header: &RawHeader, payload: &[u8]) {
    let Some(value) = parse(ctx, sender, payload, "Bad DiscoverWildcard message") else {
        return;
    };
    if !request(ctx, header, "Cannot create response message to discovery.") {
        return;
    }
    let expression = value
        .get_object_item(b"expression")
        .and_then(Value::valuestring)
        .filter(|s| validate_string(s));
    let body = if let Some(expression) = expression {
        let topics = ctx.state.tree().resolve_partial(expression);
        let mut body = Reply::new();
        body.add_int("result", 0);
        body.add_int("count", topics.len() as i32);
        for topic in topics {
            body.add_string("items", topic);
        }
        body
    } else {
        ctx.log(Level::Error, || "Bad discovery message.".to_owned());
        error()
    };
    send(
        ctx,
        header,
        body,
        "rtRouted_OnMessageDiscoverWildcardDestinations() Response couldn't be sent.",
    );
}

// rbus src/rtmessage/rtrouted.c:1082-1149
pub(crate) fn enumerate(ctx: &mut Ctx<'_>, sender: ClientId, header: &RawHeader, payload: &[u8]) {
    let Some(value) = parse(ctx, sender, payload, "Bad DiscoverObjectElements message") else {
        return;
    };
    if !request(
        ctx,
        header,
        "Cannot create response message to registered components.",
    ) {
        return;
    }
    let Some(expression) = value
        .get_object_item(b"expression")
        .and_then(Value::valuestring)
    else {
        return;
    };
    ctx.log(Level::Debug, || {
        format!(
            "ElementEnumeration expression={}",
            String::from_utf8_lossy(expression)
        )
    });
    let topics = ctx
        .state
        .routes()
        .iter()
        .find(|r| r.expression.as_ref() == expression)
        .and_then(|r| ctx.state.tree().route_topics(r.id))
        .unwrap_or_default();
    let mut body = Reply::new();
    body.add_int("count", topics.len() as i32);
    for topic in topics {
        body.add_string("items", topic);
    }
    send(
        ctx,
        header,
        body,
        "rtRouted_OnMessageDiscoverObjectElements() Response couldn't be sent.",
    );
}

// rbus src/rtmessage/rtrouted.c:1156-1242
pub(crate) fn trace(ctx: &mut Ctx<'_>, sender: ClientId, header: &RawHeader, payload: &[u8]) {
    trace_with_limit(ctx, sender, header, payload, MAX_TRACE_REPLY);
}

fn trace_with_limit(
    ctx: &mut Ctx<'_>,
    sender: ClientId,
    header: &RawHeader,
    payload: &[u8],
    limit: usize,
) {
    let Some(value) = parse(ctx, sender, payload, "Bad DiscoverElementObjects message") else {
        return;
    };
    if !request(
        ctx,
        header,
        "Cannot create response message to trace request",
    ) {
        return;
    }
    let body = trace_body(ctx, &value, limit);
    send(
        ctx,
        header,
        body,
        "Response to trace request couldn't be sent.",
    );
}

fn trace_body(ctx: &mut Ctx<'_>, value: &Value, limit: usize) -> Reply {
    let count = value.get_object_item(b"count").map_or(0, Value::valueint);
    if count <= 0 {
        ctx.log(Level::Warn, || {
            "Bad trace request. Could not get length / bad length.".to_owned()
        });
        return error();
    }
    let mut body = Reply::new();
    macro_rules! check {
        () => {
            if body.encoded_len() > limit {
                ctx.log(Level::Warn, || "Trace reply too large".to_owned());
                return error();
            }
        };
    }
    body.add_int("result", 0);
    check!();
    let items = value.get_object_item(b"items");
    for i in 0..count as usize {
        let Some(name) = items.and_then(|v| v.child(i)).and_then(Value::valuestring) else {
            ctx.log(Level::Warn, || {
                "Bad trace request. Failed to extract element name.".to_owned()
            });
            return error();
        };
        let routes = ctx.state.lookup(name);
        let mut set = false;
        if let Some(routes) = routes {
            body.add_int("count", routes.len() as i32);
            check!();
            for id in routes {
                if let Some(route) = ctx.state.route(id) {
                    body.add_string("items", &route.expression);
                    check!();
                    set = true;
                }
            }
        }
        if !set {
            body.add_int("count", 0);
            check!();
        }
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Action, Effect, Peer, Timestamp};
    use crate::ctx::Logger;
    use crate::state::State;

    struct Harness {
        state: State,
        log: Logger,
        out: Vec<Action>,
    }
    impl Harness {
        fn new() -> Self {
            let mut state = State::new();
            assert!(state.add_client(ClientId(1), "client".into(), Peer::Unix { cred: None }));
            state.add_route(ClientId(1), 1, b"reply").unwrap();
            Self {
                state,
                log: Logger::new(Level::Debug),
                out: Vec::new(),
            }
        }
        fn call(
            &mut self,
            handler: fn(&mut Ctx<'_>, ClientId, &RawHeader, &[u8]),
            payload: &[u8],
            flags: Flags,
        ) {
            self.out.clear();
            let header = RawHeader {
                seq: 1,
                flags,
                control_data: 0,
                topic: Bytes::from_static(b"topic"),
                reply_topic: Bytes::from_static(b"reply"),
                roundtrip: None,
            };
            handler(
                &mut Ctx {
                    state: &mut self.state,
                    log: &mut self.log,
                    out: &mut self.out,
                    now: Timestamp(0),
                    traffic_monitor: true,
                },
                ClientId(1),
                &header,
                payload,
            );
        }
        fn bodies(&self) -> Vec<&[u8]> {
            self.out
                .iter()
                .filter_map(|a| match a {
                    Action::Send { frame, .. } => Some(frame.payload.as_ref()),
                    _ => None,
                })
                .collect()
        }
        fn log(&self, level: Level, text: &str) -> bool {
            self.out.iter().any(|a| matches!(a, Action::Effect(Effect::Log { level: l, message }) if *l == level && message == text))
        }
    }
    #[test]
    fn s5_8_components_order_aliases_and_enumeration() {
        let mut h = Harness::new();
        let removed = h.state.add_route(ClientId(1), 2, b"remove").unwrap();
        let route = h.state.add_route(ClientId(1), 3, b"R").unwrap();
        h.state.add_alias(route, b"alias").unwrap();
        h.state.add_route(ClientId(1), 4, b"_hidden").unwrap();
        h.state.add_route(ClientId(1), 5, b"c.INBOX.x").unwrap();
        h.state.remove_route(removed);
        h.call(components, b"bad", Flags::REQUEST);
        assert_eq!(
            h.bodies(),
            [br#"{"count":3,"items":["reply","R","c.INBOX.x"]}"#.as_slice()]
        );
        h.call(enumerate, br#"{"expression":"R"}"#, Flags::REQUEST);
        assert_eq!(
            h.bodies(),
            [br#"{"count":2,"items":["R","alias"]}"#.as_slice()]
        );
        assert!(h.log(Level::Debug, "ElementEnumeration expression=R"));
        h.call(enumerate, br#"{"expression":"missing"}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"count":0}"#.as_slice()]);
        h.call(enumerate, b"{}", Flags::REQUEST);
        assert!(h.bodies().is_empty());
    }
    #[test]
    fn s5_8_internal_enumeration_and_invalid_expression() {
        let mut h = Harness::new();
        h.call(
            enumerate,
            br#"{"expression":"_RTROUTED.>"}"#,
            Flags::REQUEST,
        );
        assert_eq!(h.bodies(), [br#"{"count":6,"items":["_RTROUTED.INBOX.SUBSCRIBE","_RTROUTED.INBOX.QUERY","_registered_components","_enumerate_elements","_trace_origin_object","_RTROUTED.INBOX.DIAG"]}"#.as_slice()]);
        h.call(enumerate, br#"{"expression":42}"#, Flags::REQUEST);
        assert!(h.bodies().is_empty());
    }
    #[test]
    fn s5_8_query_items_and_invalid_strings() {
        let mut h = Harness::new();
        h.state.add_route(ClientId(1), 2, b"X.A").unwrap();
        h.state.add_route(ClientId(1), 3, b"X.B").unwrap();
        h.call(query, br#"{"expression":"X"}"#, Flags::REQUEST);
        assert_eq!(
            h.bodies(),
            [br#"{"result":0,"count":2,"items":["X.A","X.B"]}"#.as_slice()]
        );
        h.call(query, br#"{"expression":"bad\u0001"}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        let body = format!("{{\"expression\":\"{}\"}}", "a".repeat(128));
        h.call(query, body.as_bytes(), Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
    }
    #[test]
    fn s5_8_trace_invalid_count_and_items() {
        let mut h = Harness::new();
        for body in [
            br#"{"count":0}"#.as_slice(),
            br#"{"count":-1}"#,
            br#"{"count":1}"#,
            br#"{"count":1,"items":42}"#,
        ] {
            h.call(trace, body, Flags::REQUEST);
            assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        }
    }
    #[test]
    fn s5_8_empty_expression_and_alias() {
        let mut h = Harness::new();
        let id = h.state.add_route(ClientId(1), 2, b"").unwrap();
        h.call(enumerate, br#"{"expression":""}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"count":0}"#.as_slice()]);
        h.state.add_alias(id, b"alias").unwrap();
        h.call(enumerate, br#"{"expression":""}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"count":1,"items":["alias"]}"#.as_slice()]);
    }
    #[test]
    fn d6_traffic_monitor_and_client_wildcard() {
        let mut h = Harness::new();
        h.call(components, b"", Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"count":1,"items":["reply"]}"#.as_slice()]);
        h.state.add_route(ClientId(1), 2, b">").unwrap();
        h.call(components, b"", Flags::REQUEST);
        assert_eq!(
            h.bodies(),
            [br#"{"count":2,"items":["reply",">"]}"#.as_slice()]
        );
        h.call(enumerate, br#"{"expression":">"}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"count":1,"items":[">"]}"#.as_slice()]);
    }
    #[test]
    fn s5_8_query_validation_and_prefix() {
        let mut h = Harness::new();
        h.call(query, br#"{"expression":""} trailing"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":0,"count":0}"#.as_slice()]);
        h.call(query, br#"{"expression":1}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        assert!(h.log(Level::Error, "Bad discovery message."));
    }
    #[test]
    fn s5_8_trace_misses_hits_and_object_items() {
        let mut h = Harness::new();
        h.state.add_route(ClientId(1), 2, b"R").unwrap();
        h.call(
            trace,
            br#"{"count":2,"items":{"a":"missing","b":"R"}}"#,
            Flags::REQUEST,
        );
        assert_eq!(
            h.bodies(),
            [br#"{"result":0,"count":0,"count":1,"items":["R"]}"#.as_slice()]
        );
        h.call(
            trace,
            br#"{"count":2,"items":["missing","missing"]}"#,
            Flags::REQUEST,
        );
        assert_eq!(
            h.bodies(),
            [br#"{"result":0,"count":0,"count":0}"#.as_slice()]
        );
        h.call(trace, br#"{"count":2,"items":["R",1]}"#, Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        assert!(h.log(
            Level::Warn,
            "Bad trace request. Failed to extract element name."
        ));
        h.call(trace, b"{}", Flags::REQUEST);
        assert!(h.log(
            Level::Warn,
            "Bad trace request. Could not get length / bad length."
        ));
    }
    #[test]
    fn s5_8_trace_empty_list_differs_from_missing() {
        let mut h = Harness::new();
        h.state.add_route(ClientId(1), 2, b"A").unwrap();
        let id = h.state.add_route(ClientId(1), 3, b"A.B").unwrap();
        h.state.remove_alias(id, b"A.B").unwrap();
        h.call(
            trace,
            br#"{"count":2,"items":["A.","missing"]}"#,
            Flags::REQUEST,
        );
        assert_eq!(
            h.bodies(),
            [br#"{"result":0,"count":0,"count":0,"count":0}"#.as_slice()]
        );
    }
    #[test]
    fn d27_trace_limit_and_huge_count() {
        let mut h = Harness::new();
        let value = cjson::parse(br#"{"count":1,"items":["miss"]}"#).unwrap();
        for (limit, expected) in [
            (21, br#"{"result":1}"#.as_slice()),
            (22, br#"{"result":0,"count":0}"#.as_slice()),
            (23, br#"{"result":0,"count":0}"#.as_slice()),
        ] {
            let body = trace_body(
                &mut Ctx {
                    state: &mut h.state,
                    log: &mut h.log,
                    out: &mut h.out,
                    now: Timestamp(0),
                    traffic_monitor: false,
                },
                &value,
                limit,
            );
            assert_eq!(body.encode(), expected);
        }
        h.call(
            trace,
            br#"{"count":2147483647,"items":["miss"]}"#,
            Flags::REQUEST,
        );
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
    }
    #[test]
    fn trace_public_handler_enforces_full_limit() {
        let mut h = Harness::new();
        let expression = format!("R.{}", "x".repeat(100));
        for id in 2..258 {
            h.state
                .add_route(ClientId(1), id, expression.as_bytes())
                .unwrap();
        }
        let names = vec![format!("\"{expression}\""); 700].join(",");
        let input = format!("{{\"count\":700,\"items\":[{names}]}}");
        h.call(trace, input.as_bytes(), Flags::REQUEST);
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        assert!(h.log(Level::Warn, "Trace reply too large"));
    }

    #[test]
    fn trace_limit_precedes_later_invalid_item() {
        let mut h = Harness::new();
        let header = RawHeader {
            seq: 1,
            flags: Flags::REQUEST,
            control_data: 0,
            topic: Bytes::from_static(b"topic"),
            reply_topic: Bytes::from_static(b"reply"),
            roundtrip: None,
        };
        trace_with_limit(
            &mut Ctx {
                state: &mut h.state,
                log: &mut h.log,
                out: &mut h.out,
                now: Timestamp(0),
                traffic_monitor: false,
            },
            ClientId(1),
            &header,
            br#"{"count":2,"items":["reply",1]}"#,
            22,
        );
        assert_eq!(h.bodies(), [br#"{"result":1}"#.as_slice()]);
        assert!(h.log(Level::Warn, "Trace reply too large"));
        assert!(!h.log(
            Level::Warn,
            "Bad trace request. Failed to extract element name."
        ));
    }
    #[test]
    fn s5_8_failed_sends_log_exact_messages() {
        let mut h = Harness::new();
        let route = h.state.find_route(ClientId(1), 1).unwrap();
        h.state.remove_route(route);
        for (handler, payload, message) in [
            (
                components as fn(&mut Ctx<'_>, ClientId, &RawHeader, &[u8]),
                b"{}".as_slice(),
                "rtRouted_OnMessageDiscoverRegisteredComponents() Response couldn't be sent.",
            ),
            (
                query,
                br#"{"expression":""}"#.as_slice(),
                "rtRouted_OnMessageDiscoverWildcardDestinations() Response couldn't be sent.",
            ),
            (
                enumerate,
                br#"{"expression":""}"#.as_slice(),
                "rtRouted_OnMessageDiscoverObjectElements() Response couldn't be sent.",
            ),
            (
                trace,
                br#"{"count":1,"items":["missing"]}"#.as_slice(),
                "Response to trace request couldn't be sent.",
            ),
        ] {
            h.call(handler, payload, Flags::REQUEST);
            assert!(h.bodies().is_empty());
            assert!(h.log(Level::Info, message));
        }
    }
    #[test]
    fn d27_repeated_names_stop_at_limit() {
        let mut h = Harness::new();
        h.state.add_route(ClientId(1), 2, b"R").unwrap();
        let input = format!(
            "{{\"count\":100,\"items\":[{}]}}",
            vec!["\"R\""; 100].join(",")
        );
        let value = cjson::parse(input.as_bytes()).unwrap();
        let body = trace_body(
            &mut Ctx {
                state: &mut h.state,
                log: &mut h.log,
                out: &mut h.out,
                now: Timestamp(0),
                traffic_monitor: false,
            },
            &value,
            100,
        );
        assert_eq!(body.encode(), br#"{"result":1}"#);
        assert!(h.log(Level::Warn, "Trace reply too large"));
    }
    #[test]
    fn d17_truncated_and_non_request() {
        let mut h = Harness::new();
        for (handler, message, no_request) in [
            (
                query as fn(&mut Ctx<'_>, ClientId, &RawHeader, &[u8]),
                "Bad DiscoverWildcard message",
                "Cannot create response message to discovery.",
            ),
            (
                enumerate,
                "Bad DiscoverObjectElements message",
                "Cannot create response message to registered components.",
            ),
            (
                trace,
                "Bad DiscoverElementObjects message",
                "Cannot create response message to trace request",
            ),
        ] {
            h.call(handler, br#"{"expression":"long enough"}"#, Flags::REQUEST);
            h.call(handler, br#"{"expression":"#, Flags::REQUEST);
            assert!(h.bodies().is_empty());
            assert!(h.log(Level::Warn, message));
            assert!(h.log(Level::Warn, "Sender client"));
            h.call(handler, b"{}", Flags::NONE);
            assert!(h.bodies().is_empty());
            assert!(h.log(Level::Error, no_request));
        }
        h.call(components, b"bad", Flags::NONE);
        assert!(h.bodies().is_empty());
        assert!(h.log(
            Level::Error,
            "Cannot create response message to registered components."
        ));
    }
}
