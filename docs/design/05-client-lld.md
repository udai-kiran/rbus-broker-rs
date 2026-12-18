# rbus client library: low-level design (Rust)

Status: **draft 3**. Two external review rounds were run, which is the limit; the changes made for
the second round have not been reviewed. Part 4 of the design-first work, client half. The broker half is `04-broker-lld.md`.

This is a **fresh design from the use cases** (`01-use-cases.md`), by the project owner's choice. It
does not start from the existing `rbus-rs` client and was not checked against it. The owner has
agreed that `rbus-rs` can be removed. `rbus-wire` has moved out of it (section 10); the broker plan
still uses its test helpers and interop suite.

**Rule from the owner: when in doubt, keep the C behaviour.** It applies to every choice not already
decided in parts 1 and 2. Section 11 lists where this design knowingly differs from C.

**Part 3, the wire and behaviour contract, is `03-contract.md`.** Choices marked **[P3]** here are
settled in its section 12; where the two differ, part 3 wins. **[Open]** marks a choice for the project
owner.

Audience: agents and engineers. `05-client-lld.html` is generated from this file; edit only this file.

## 1. Scope

In: connection, registration, get, set, sessions (client calls), methods, tables, events and
subscriptions, discovery, raw-topic messaging, TCP. That is UC-04 to UC-33, UC-38 and UC-40 to UC-42.

Out: the broker (UC-01 to UC-03, UC-34 to UC-36), the session manager service, a command-line tool
(UC-37, later), encryption (UC-39), and source compatibility with the C API.

Must interoperate with unchanged C providers, C consumers, `rtrouted` and `rtrouted-rs`.

## 2. Crates

**Revised by `06-architecture.md`:** `rbus-link` takes its stream kinds, frame reading and writing and
queue limit from `rbus-transport`, and the client crates live in this workspace.

```text
rbus-client   async public API: Bus, consumer, provider, events, discovery       tokio
   |  \
   |   rbus-model   element tree, tables, provider dispatch, subscriptions       no I/O, no clock
   |
rbus-link     sockets, connection task, routes, request/reply, reconnect         tokio
   |
rbus-wire     frames, control messages, bodies, values, events, filters, status  no I/O (existing)
```

- `rbus-wire` is reused. It is a codec, not client behaviour, and the broker already depends on it.
  It is `crates/rbus-wire`, taken from `rbus-rs`.
- `rbus-model` follows the broker's shape: inputs in, outputs out, time passed in.
- `rbus-link` is public: it is what raw-topic programs use (UC-40 to UC-42).
- Crate names are working names; `rbus` is taken by the published crate **[Open]**. The crates live in
  this workspace.
- Rules as for the broker: `#![forbid(unsafe_code)]`, pure-Rust dependencies, Linux first.

## 3. `rbus-link`

### 3.1 Public API

Topics are bytes at this layer: a header topic need not be UTF-8 and can still match a table route.

```rust
pub struct LinkConfig {
    pub address: Address,             // unix path or tcp host:port
    pub connect_attempts: u32,        // 3, 1 s apart
    pub reconnect_interval: Duration, // 5 s, forever
    pub limits: rbus_wire::Limits,
    pub listener_queue: usize,        // frames per listener
    pub write_queue: usize,           // frames waiting for the writer task
}

pub struct Link { /* cheap to clone */ }
impl Link {
    pub async fn connect(config: LinkConfig) -> Result<Link, LinkError>;
    pub fn inbox(&self) -> &str;
    /// Frames to the inbox that are not replies (events arrive this way). One receiver.
    pub fn inbox_frames(&self) -> Listener;
    /// Register an expression as a new route with its own queue.
    pub async fn listen(&self, expression: &str) -> Result<Listener, LinkError>;
    /// The same, but delivering into the link's one dispatch queue (5.4).
    pub async fn listen_dispatch(&self, expression: &str) -> Result<RouteHandle, LinkError>;
    pub fn dispatched(&self) -> Listener; // one receiver: the provider dispatcher
    pub async fn add_alias(&self, route: &RouteHandle, name: &str) -> Result<(), LinkError>;
    pub async fn remove_alias(&self, route: &RouteHandle, name: &str) -> Result<(), LinkError>;
    // `Listener::route()` gives the handle of a listener's own route.
    pub async fn send(&self, topic: impl AsRef<[u8]>, payload: Bytes, opts: SendOptions)
        -> Result<(), LinkError>;
    pub async fn request(&self, topic: impl AsRef<[u8]>, payload: Bytes, opts: SendOptions,
        timeout: Duration) -> Result<Reply, LinkError>;
    pub fn status(&self) -> watch::Receiver<LinkStatus>;
    /// Inboxes named by disconnect advisories. Each caller gets its own set, so every provider on
    /// the link sees every notice and a slow reader loses none.
    pub async fn peers_gone(&self) -> Result<PeerGone, LinkError>;
    pub async fn close(self) -> Result<(), LinkError>;
}

pub struct SendOptions {
    pub reply_topic: Option<Bytes>, // one-way frames such as events name their sender here
    pub raw_binary: bool,
}

pub struct Incoming {
    pub route: u32,                   // from `control_data`
    pub topic: Bytes,
    pub reply_topic: Bytes,
    pub payload: Bytes,
    pub raw_binary: bool,
    pub responder: Option<Responder>, // present when the frame is a request
}

pub struct LinkStatus {
    pub state: LinkState,            // Up, Reconnecting, Closed
    pub generation: u64,             // counts connections
    pub lost: Arc<[LostName]>,       // names not registered now, with the broker's code
}

pub enum LinkError {
    Unreachable, Undeliverable, Timeout, Closed,
    Rejected(i32), Protocol(/* rbus_wire::Error */), Invalid,
}
```

`lost` is state, not an event: a reader that sees only the latest value still sees every lost name.

### 3.2 Connection task

One task owns the link state. It never waits on any single operation: one `select!` loop covers the
reader, the command channel, the deadline timer and the space in the write queue. A separate writer
task drains a bounded queue. Registrations and replay are state machines inside the loop.

```rust
struct Connection {
    inbox: String,
    routes: BTreeMap<u32, Route>,           // route id -> expression, aliases, delivery queue
    dropped_aliases: Vec<(u32, String)>,    // removed while disconnected
    pending: HashMap<u32, Pending>,         // sequence -> reply sender, deadline, what to undo
    next_seq: u32,                          // from 1, wrapping, skips numbers still pending
    next_route: u32,                        // from 10000, never reused
}
```

Rules:

- **Inbox** (UC-04): `rbus.<prog>.INBOX.<pid>`, route id 1, registered first. `<prog>` is made safe:
  printable ASCII, no `.`, braces or spaces, short enough for the whole name to be under 128 bytes.
  The **last token must stay the pid**: a C provider reads it from there
  (rbus src/rbus/rbus_subscriptions.c:398-412). A second `Link` in one process uses
  `rbus.<prog>-<n>.INBOX.<pid>`, because two connections with one inbox would receive each other's
  replies.
- **Route ids** are allocated once and kept across reconnects. The broker's alias recovery matches on
  them. The advisory listener is id 2, as in C; every other route, raw-data listeners included, takes
  the next number from 10000.
- **Incoming frames** are delivered by `control_data` (the route id), never by matching the topic
  again (UC-42).
- **Replies** (`Response` flag) are matched by sequence number in the loop and never queue behind
  application work. **`Undeliverable`** → `LinkError::Undeliverable` (UC-15).
- **Every registration is sent as a request** and its result checked. The link keeps every committed
  and pending registration by key (route id and name). A request for a key it already holds is
  answered locally and not sent; changes to one key run one at a time. So when a caller cancels or
  times out, the task undoes only what that call added: after an accepted or unanswered add of a new
  key, it sends the removal, under the name the broker stored. It never removes a registration that
  existed before. Two spellings can be one name to the broker (`A.1.Name` is stored as `A.{i}.Name`
  under a table), so no removal is sent when the link already holds a name on that route that matches
  the new one with instance numbers and `[alias]` read as `{i}`. The same rule applies to
  subscriptions, by subscription identity (4.3).
- **A full queue drops the frame with no reply**, as C does: a new message is dropped when more than
  25 are already waiting, and a warning is logged
  (rbus src/rtmessage/rtConnection.c:66, 1789-1800). This holds for the dispatch queue and for each
  listener's queue. The inbox and advisory paths are not counted: events go to per-subscription buffers
  (5.3) and advisories into a set.

### 3.3 Reconnect and replay (UC-08, G1)

On read or write failure: `Reconnecting`; retry every 5 s forever. After connecting, in this order:

1. the inbox route;
2. every other listener route, with its original id (the advisory listener is one of these, so it is
   registered once);
3. the aliases of each route that was accepted, one at a time;
4. a removal for each entry of `dropped_aliases` whose route was accepted (part 2, risk R-B);
5. publish `Up` with the next generation and the current `lost` set.

A refused route puts itself and all its aliases into `lost`. A refused alias goes into `lost` with its
code; a duplicate code does not prove who holds the name, so the status reports only that it is not
registered to us. Against `rtrouted-rs`, a name the broker already restored succeeds (broker A7).

`add_alias` refuses `_RTROUTED.ADVISORY` (use `listen`). Aliases are removed under the spelling the
broker stores; the data-model layer registers only `{i}` templates, for which both spellings are equal.
A raw-topic user who aliases an instance name under another table must remove it in `{i}` form.

**A request is re-sent only if the send itself failed**, with a new sequence number, as C does. One
already written to the socket is never sent again: its caller waits and ends with a timeout
(rbus src/rtmessage/rtConnection.c:1076-1102, 1176-1199). Calls made while disconnected wait for `Up`
until their own deadline.

## 4. `rbus-model`

Sans-I/O. Provider side only. The shell owns sockets and responders; the engine sees ids.

```rust
pub enum Input {
    Request { request: RequestId, from: String, element: String, op: Op },
    HandlerDone { call: CallId, result: HandlerResult },
    Registered { op: OpId, result: Result<(), i32> },
    Publish { element: String, data: EventData },
    PublishRaw { element: String, data: Bytes },
    PeerGone { inbox: String },
    Provide { op: OpId, model: Model },
    Withdraw { op: OpId, registration: RegistrationId },
    AddRow { table: String, instance: u32, alias: Option<String> }, // provider-owned rows
    RemoveRow { row: String },
    CacheLoaded { subscribers: Vec<CachedSubscriber> }, // those that passed the load test (7)
    Reconnected,                                            // every subscription becomes suspect
    ProbeResult { inbox: String, routed: Option<bool>,      // None: error or timeout
                  closed: Vec<u32> },                       // component ids whose marker is gone
    Tick,
}

pub enum Output {
    Call { call: CallId, request: Option<RequestId>, op: HandlerOp },
    Reply { request: RequestId, body: ReplyBody },
    SendEvent { listener: String, event_name: String, event: rbus_wire::event::Event },
    SendRaw { topic: String, data: Bytes },
    Register { op: OpId, name: String },
    Unregister { op: OpId, name: String },
    SaveCache,
    Probe { inbox: String },   // the shell asks the broker and checks the markers (5.5)
    SetTimer { at: Instant },
}
```

The engine is one call, `handle(input, now) -> Vec<Output>`; `now` is the only time it sees.

The shell maps `RequestId` to the responder with its original header and connection generation; a
reply for an old generation is dropped. `CallId` separates handler runs, so methods can finish out of
order.

### 4.1 Element tree and tables (UC-05, UC-17 to UC-19)

- Only element names and `{i}` table templates are registered with the broker. **Rows are local**: the
  C provider instantiates them without registering anything
  (rbus src/rbus/rbus.c:1232-1250).
- A row has an instance number and an optional alias; both address it. On a consumer's add-row the
  application's handler **returns** the instance number; `AddRow` carries one for provider-owned rows.
  A duplicate number is refused.
- Adding a row: create it, re-arm cached and `*` subscriptions that match, start value-change tracking,
  publish `ObjectCreated`. Removing: the reverse, then publish `ObjectDeleted` with `rowName`.
- A table may have a sync hook (dynamic tables). It runs whenever a name is resolved **through** that
  table, for every operation: get, set, names, add and remove row, method and subscribe, including
  nested tables (rbus src/rbus/rbus_element.c:557-581). The operation continues after its row changes
  are applied.
- Names requests are answered in both modes of `NamesRequest`: element information and row names.
- Partial-path and wildcard gets are expanded here (UC-10). A wildcard query is answered alone, as C
  does (rbus src/rbus/rbus.c:2063-2098).

### 4.2 Provider dispatch

| Request | Result |
| --- | --- |
| get (names, partial, wildcard) | one handler call per matching leaf, or the table handler |
| set | see below |
| commit | success |
| rpc | method handler; may finish later (UC-14) |
| add row, delete row, names | section 4.1 |
| subscribe, unsubscribe | section 4.3 |

**Set.** The request carries session id, component, `rollback` and `commit`. For each property, in
order: if `rollback`, read the old value with the get handler (if it has none or it fails, the property
is still set, is logged as not reversible, and contributes no old value); call the set handler, with `commit` true
**only on the last property of a committing request**. When a **setter** fails, if `rollback`, set the
earlier properties that have an old value back; a missing setter or element ends the request without
restoring, as C does (part 3, section 4.2). Restoring goes in the original order, with the failed
call's options. Reply with the status and the failed name. On success, reply
with the old values collected, which the caller uses to compensate across components
(rbus src/rbus/rbus.c:1568-1630, 1665-1680). The library holds no staged values, as in C.

### 4.3 Subscriptions (UC-20 to UC-29)

Identity, as in C: listener inbox, component id, event name, filter, interval, duration and the
raw-data flag. Each has a subscription id (from 3).

- A table named without its trailing `.` is refused with invalid event before the hook.
- The subscribe hook is called for **each** subscription added or removed, with the filter and
  interval. It may reject the subscription, and it decides auto-publish for it.
- **Subscribe reply.** Status; then, only if the request asked for the initial value, a presence flag
  and the event; then the subscription id. This is `rbus_wire::body::SubscribeResponse` with response
  meta, not a later event. **C has one other shape:** when the initial-value getter fails, it sends
  success and the id with no flag (rbus src/rbus/rbus.c:2749-2790). So the decoder treats a
  successful reply with exactly one remaining integer as id-only, initial value unavailable;
  `decode_for` alone would misread it. Our provider answers a failed getter with a false flag and the
  id. A rejected subscribe may also carry an id, which is ignored.
- **Event data names** follow C: a created row has `rowName`, `instNum` and `alias`; a value change
  has `value`, `oldValue` and `by`; an initial value is `initialValue`, or for a table or wildcard the
  `numberOfEntries` form (rbus src/rbus/rbus.c:1261-1275, 2702-2761,
  src/rbus/rbus_valuechange.c:216-222).
- **Filter identity and evaluation** use C's value comparison, which treats equal numbers of different
  types as equal. For date-times C returns "equal" whenever the two differ byte for byte
  (rbus src/rbus/rbus_value.c:1055-1058). `rbus-model` reproduces this comparison, date-time quirk
  included; the codec's `PartialEq` and `Value::compare` are not used for either.
- **Event delivery.** A one-way frame to the listener's inbox, `reply_topic` = our component name,
  meta event name = the name the consumer subscribed with, body = the event with its actual instance
  name, the component id, filter, interval and duration (rbus src/rbus/rbus.c:5906-5921).
- **Value change** (UC-21): a property with at least one auto-published, non-interval, non-raw
  subscription is polled every 2 s (configurable); one poll serves all of them.
- **Filters** (UC-22): for value change, publish only when the filter result **changes**, in either
  direction, with a boolean `filter` property (rbus src/rbus/rbus.c:5870-5903).
- **Interval** (UC-23), when `interval > 0` on an auto-published property: its own timer, separate
  from polling. A name ending in `.` is rejected. Each firing reads the value and sends an `Interval`
  event; a failed read sends nothing and does not count. A wildcard name sends **one** aggregate event
  named by the subscribed expression, with `numberOfEntries` and the named properties. With
  `duration > 0`, after `duration / interval` events the next firing sends `DurationComplete` and
  ends, and both sides drop the subscription. With `interval == 0`, `duration` has no effect
  (rbus src/rbus/rbus.c:1128-1202, src/rbus/rbus_intervalsubscription.c:137-226).
- **Raw data:** only events can be subscribed raw; auto-publish is off, and a hook that turns it on rejects the subscription.
  `PublishRaw` sends the bytes **once** to `rawdata.<eventName>`, not per inbox (rbus
  src/rbus/rbus.c:5790-5806).
- **Dead subscribers** (UC-25, G2): `PeerGone` marks every subscription of that inbox as suspect;
  5.5 decides removal.
- **Persistence** (UC-24, G11): on change, `SaveCache`; on start, load and re-arm each as its element
  or row appears, matching `*` against `{i}`.

## 5. `rbus-client`

### 5.1 Public API

```rust
pub struct Bus { /* one component on a shared Link */ }
impl Bus {
    pub async fn open(name: &str) -> Result<Bus>;              // shares the process Link
    pub async fn open_on(link: &Link, name: &str) -> Result<Bus>; // caller owns the link
    pub async fn close(self) -> Result<()>;

    // consumer
    pub async fn get(&self, name: &str) -> Result<Value>;
    pub async fn get_many(&self, names: &[&str]) -> Result<GetResult>;
    pub async fn set(&self, name: &str, value: Value, opts: SetOptions) -> Result<()>;
    pub async fn set_many(&self, values: Vec<(String, Value)>, opts: SetOptions) -> Result<()>;
    pub async fn invoke(&self, method: &str, args: Object) -> Result<Object>;
    pub async fn add_row(&self, table: &str, alias: Option<&str>) -> Result<u32>;
    pub async fn remove_row(&self, row: &str) -> Result<()>;
    pub async fn row_names(&self, table: &str) -> Result<Vec<RowName>>;
    pub async fn element_info(&self, path: &str, depth: i32) -> Result<Vec<ElementName>>;
    pub async fn subscribe(&self, event: &str, opts: SubscribeOptions) -> Result<Subscription>;
    pub async fn subscribe_many(&self, events: &[(String, SubscribeOptions)])
        -> Result<Vec<Subscription>>;                          // all or nothing
    pub async fn create_session(&self) -> Result<Session>;     // UC-12

    // discovery (UC-30 to UC-33)
    pub async fn owners_of(&self, names: &[&str]) -> Result<Vec<Vec<String>>>;
    pub async fn elements_of(&self, component_or_path: &str) -> Result<Vec<String>>;
    pub async fn components(&self) -> Result<Vec<String>>;
    pub async fn destinations(&self, expression: &str) -> Result<Vec<String>>;

    // provider
    pub async fn register(&self, model: Model) -> Result<Registration>; // all or nothing
}

pub struct SetOptions { pub session: u32, pub commit: bool }   // 0 = no session
pub struct Session { pub id: u32, /* holds its component, so the link stays open */ }
impl Session { pub async fn close(self) -> Result<()>; }        // Drop closes in the background

pub struct Subscription; // async fn next() -> Option<Result<Sample, EventError>>; unsubscribes on drop
pub enum Sample { Event(Event), Raw { topic: Bytes, data: Bytes } }
pub struct Model;        // builder: property, table, event, method, each with handlers
pub struct Registration; // publish, publish_raw, add_row, remove_row; unregisters on drop
```

Derive macros are left out of v1.

### 5.2 Components and the link

C shares one connection per process and gives each component a route (UC-04). So does this design:
`Bus::open` uses one shared `Link`, closed with the last `Bus` that opened it. Component ids are
unique per process. Opening a name that is already open in this process closes the old component and
opens a new one, as C does (rbus src/rbus/rbus.c:2907-2921); calls on the old `Bus` then fail as
closed.

Open, in order: register the component name as a route; create the marker file
`/tmp/.rbus/<pid>_<componentId>` (C providers drop cached subscribers that have none); for providers,
start `peers_gone`.

Close (UC-06): remove the marker, unsubscribe this component's events, unregister its names, remove
its route.

### 5.3 Consumer behaviour

- Default timeouts: get 15 s, set 15 s, multi-set 60 s, wildcard get 120 s, discovery 1 s, alias
  registration 6 s. Per `Bus` and per call. The C override files are read on each call:
  `/tmp/rbus_<progname>_timeout_get`, `_timeout_set`, `_timeout_get_wildcard_query` and
  `_timeout_setMulti`; the first line is seconds as a number above 0
  (rbus src/rbus/rbus_handle.c:234-295).
- **Events.** The inbox receiver decodes meta and body and matches on component id, meta event name,
  filter, interval, duration and the raw flag. An event for a subscription this client has abandoned
  after a timeout gets an unsubscribe (C's "dirty" subscription).
- A subscription already held returns "exists" without a request. Publishing raw data returns element
  missing or no subscribers as C does.
- **Initial value:** decoded from the subscribe reply (`SubscribeResponse::decode_for`, except for C's
  id-only reply, 4.3) and given as
  the first item of the stream, once.
- **Raw data:** subscribe with the raw flag, then `listen("rawdata.<eventName>")`; its frames are
  `Sample::Raw`. The listener is removed when the subscription drops or its setup fails.
- `subscribe` retries on destination-not-found: 1 s, doubling to 60 s, 10 minute budget (UC-26).
  Dropping the future cancels and unsubscribes if a request was already sent. `subscribe_many`
  unsubscribes the successful ones if any fails.
- An unsubscribe repeats the filter, interval, duration and raw flag of the subscribe.
- A slow `Subscription` keeps a bounded buffer and yields `EventError::Lagged(n)`.
- **Get.** A wildcard or partial path: ask `destinations`, then one request per destination carrying
  only that query. An **empty** destination list is normal for a leaf pattern such as `A.*.Name`: then
  find the owner and send the query to it, still alone. Partial success returns what arrived, but a
  malformed reply discards everything, as C does (rbus src/rbus/rbus.c:3583-3775). `get_many`: find
  owners, one request per component, merge (UC-10).
- **Set across components** (UC-11): group by owner, send with `rollback`, keep the old values each
  reply returns, and after a **reply** that reports failure (not a transport error) set those back on
  earlier components, with the original session,
  `commit = true` and `rollback = false` (rbus src/rbus/rbus.c:4264-4288), and stop there. A transport
  error is recorded and the next group is still set. Best effort; the error names
  the failed parameter, and says so when compensation failed or old values were missing.
- **Discovery.** Owners are asked **one name per request**, because a batched reply concatenates the
  owners with repeated `count` keys and cannot be split reliably
  (rbus src/rtmessage/rtrouted.c:1173-1232). A reply with `result != 0` and no `count` is decoded as an
  error before the normal reply type is tried. `_enumerate_elements` matches a route expression
  exactly, so `elements_of` on a path first finds destinations, then enumerates and filters. Replies
  with and without `result` are both accepted (G10).
- **Sessions** (UC-12): `create_session` invokes `req_new_s`; a non-zero `return_value` means a session
  already exists; the id is `sessionid`. `close` invokes `end_of_s` with input `session` and checks the
  output `result`: the call itself can succeed while the manager refuses
  (rbus src/session_manager/session_manager.c:59-140). `create_session` runs as its own task: if the
  caller cancels, the task still waits for the answer and closes a session that was created. The
  manager publishes `currentSessionIDSignal` when the session changes; session ids are reused, so a
  provider application that stages values should subscribe to it and drop them.

### 5.4 Provider behaviour

- `register` adds names one at a time, each waiting for its result; on any failure it removes the ones
  already added and returns the error (UC-05).
- Handlers of **all components on a link** run **one at a time, in arrival order**, from the dispatch
  queue and outside the connection task, as on C's one callback thread per connection
  (rbus src/rtmessage/rtConnection.c:2060). A method handler may defer its reply, as C's asynchronous
  response does; it otherwise holds the queue like any handler.
- So a handler that calls an element of its own process waits for a request queued behind itself, and
  times out, as in C. A cycle across two processes ends the same way.
- A full queue drops the request with no reply (3.2).
- A handler that panics returns an internal error for that request only.
- **Wire rules of part 3 that the codec does not apply** live in `rbus-client`: a request without all
  three meta strings is answered 9; `commit` is a case-insensitive `TRUE` prefix and false when absent;
  legacy status codes are read per operation; a handler's trace context is carried onto what it sends
  (part 3, sections 3 to 5).
- A process may have 16 components and 128 listeners, as in C.
- Names in `LinkStatus::lost` are reported on the `Registration` that owns them.

### 5.5 Removing dead subscribers

A disconnect advisory does not prove death: a consumer whose connection dropped comes back with the
same inbox and replays its routes, but does **not** subscribe again. Deleting at once would silence it
for good. And no advisory reaches a provider that was disconnected or has restarted. So there is one
rule for both:

- A subscription becomes **suspect** on an advisory for its inbox, and every subscription becomes
  suspect after the provider reconnects.
- 60 s later, and again 60 s after that, the provider asks the broker whether the inbox has a route:
  `_enumerate_elements` with the inbox as the expression answers `count: 0` when it does not. Two
  empty answers remove the subscription **[P3]**; one answer with a route clears the mark. An error or
  timeout proves nothing and is retried.
- A subscribe or a newer notice restarts the sequence, so an old result cannot remove a newer
  subscription.

This works the same for unix and TCP subscribers and on both brokers. Cost: a dead subscriber's state
lives about two minutes.

**Components that closed while the provider was away.** Their inbox may stay alive because another
component in that process uses it. For a subscriber on this host, a marker file that existed when the
subscription was accepted and is now gone means the component closed; the subscription is removed. For
a remote C subscriber this cannot be told from the inbox, and the subscription stays until the
process leaves. That limit is accepted.

## 6. Raw-topic use (UC-40 to UC-42)

`rbus-link` covers it: `listen`, `add_alias`, `send`, `request`. For confirm-receipt messages,
`rbus-client` replies with one zero byte **before** the application sees the message (UC-40). A `*` in
a listener expression is registered literally (G19); the documentation says so.

## 7. Files and configuration

| Path | Use |
| --- | --- |
| `/tmp/rtrouted` | default broker address |
| `/etc/rbus_client.conf` | first word overrides the address |
| `/nvram/rbus_disable` | if present, `open` fails |
| `/tmp/.rbus/<pid>_<componentId>` | marker, created on open, removed on close |
| `/tmp/rbus_subs_<component>` | subscription cache |

The cache uses **C's format**, so a provider can move between the C library and this one and keep its
subscribers. Each field is a type, a length and a value, little-endian, in C's order, with the filter
encoded as C does (rbus src/rbus/rbus_subscriptions.c:482-745, src/rbus/rbus_buffer.c,
src/rbus/rbus_filter.c:220-235). The message codec does not cover this encoding, so `rbus-client` has
its own. The file is opened no-follow and non-blocking, and must be a regular file, owned by the
effective user, with one link, not group or world writable. It is removed when no subscriber is left
and written by temporary file and rename.

The load test is C's: an entry is dropped unless the pid at the end of its inbox is running **and**
its marker file exists; a corrupt file is removed. So a remote subscriber is not restored, and a
reused pid can look alive (G11), both as in C. Entries that pass are suspect until the broker confirms
them (5.5).

## 8. Traceability

| Use case | Module | Test |
| --- | --- | --- |
| UC-04, UC-06 | `link::connection`, `client::bus` | `uc04_inbox_then_component`, `uc06_close_removes_routes` |
| UC-05 | `client::register` | `uc05_all_or_nothing`, `uc05_cancel_undoes` |
| UC-07, UC-25 | `link::peers`, `model::subs` | `uc25_dead_removed_after_probes`, `uc25_reconnecting_consumer_kept` |
| UC-08 | `link::replay` | `uc08_replay_order`, `uc08_lost_names_kept`, `uc08_sent_not_repeated` |
| UC-09, UC-10 | `client::consumer`, `model::dispatch` | `uc09_get`, `uc10_wildcard_alone`, `uc10_partial_merge` |
| UC-11, UC-12 | `model::dispatch`, `client::session` | `uc11_local_rollback`, `uc11_cross_rollback`, `uc12_session_fields` |
| UC-13, UC-14 | `model::dispatch` | `uc14_deferred_method_does_not_block_get` |
| UC-15, UC-16 | `link::connection` | `uc15_undeliverable`, `uc16_timeout`, `uc16_overflow_drops` |
| UC-17 to UC-19 | `model::tables` | `uc17_row_events`, `uc19_explicit_instance` |
| UC-20 to UC-24, UC-26 to UC-29 | `model::subs`, `client::events` | `uc22_filter_crossing`, `uc23_duration_end`, `uc27_initial_in_reply`, `uc2x_*` |
| UC-30 to UC-33 | `client::discover` | `uc30_one_name_per_query`, `uc3x_*` |
| UC-38 | `link::address` | `uc38_tcp` |
| UC-40 to UC-42 | `link`, `client::raw` | `uc40_confirm_receipt`, `uc42_alias_delivery` |

## 9. Testing

- `rbus-model`: unit tests with scripted inputs and a fake clock; property tests for the tree.
- `rbus-link`: a fake broker over a real socket; replay of the recorded fixtures.
- `rbus-client`: against `rtrouted-rs` in-process tests.
- Interop in a container, both directions: C provider with this consumer, C consumer with this
  provider, against both brokers, including a broker restart.
- Coverage gate 90 % lines on each crate.

## 10. Build order

0. **Done:** `rbus-wire` is in the workspace, with its tests, fixtures, license and attribution.
   Removing `rbus-rs` still needs `rbus-testkit` and its interop suite moved or replaced
   (broker plan, section 3.6).
0b. Change `rbus-wire` to keep string bytes without UTF-8 replacement (part 3, section 3).
1. `rbus-link`: connect, request, listen; then reconnect and replay.
2. `rbus-client` get and set against C providers.
3. `rbus-model` dispatch, then provider registration.
4. Events and subscriptions; then tables; then discovery, sessions, raw topics.
5. Interop suite. It needs the C build from the broker's milestone M5.

## 11. Differences from C, and open items

Where this design knowingly differs from the C library is listed once, in part 3 section 11.2
(C1 to C10).

Open:

| Item | Proposed |
| --- | --- |
| Crate names | as above |
