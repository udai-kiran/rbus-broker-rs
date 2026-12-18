# rbus broker: low-level design (Rust)

Status: **draft 3**. Two external review rounds were run, which is the limit; the changes made for
the second round have not been reviewed. Part 4 of the design-first work, broker half. The client half is `05-client-lld.md`.

Inputs: `01-use-cases.md` (UC-nn, Gn), `02-component-design.md` (requirements T, C, R, D, H, V, N, A,
P and decisions DD-n), `docs/PLAN.html` (section 5 behaviour, section 6 divergences) and the M2 code.

**Part 3, the wire and behaviour contract, is `03-contract.md`.** Choices marked **[P3]** here are
settled in its section 12; where the two differ, part 3 wins.

**Rule from the owner: when in doubt, keep the C behaviour.** It applies to every choice not already
decided in part 2 or PLAN, including the [P3] ones.

Audience: agents and engineers implementing the broker. `04-broker-lld.html` is generated from this
file; edit only this file.

## 1. Crates and modules

**Revised by `06-architecture.md`:** the crate layout, the transport's public interface (section 4.1)
and where effects are split. The modules and behaviour below still apply.

The three crates of PLAN section 3.1 stay. "M2" marks code that exists.

| Crate | Module | Holds | State |
| --- | --- | --- | --- |
| `rbus-broker-core` | `api` | `Core`, events, actions, effects, identity and snapshot types | M2, extended |
| | `broker` | `Broker`, lifecycle, expiry, persist emission | M2, extended |
| | `state` | clients, ordered routes, the tree | M2, small change |
| | `tree` | routing tree | M2, one new method |
| | `dispatch` | forwarding, bounce, internal handler selection | M2, extended for new handlers |
| | `handlers::subscribe` | SUBSCRIBE | M2, extended |
| | `handlers::discovery` | the four queries | new (PLAN M4) |
| | `handlers::diag` | diag commands | new (PLAN M7) |
| | `alias` | alias store | new |
| | `reserved` | reserved-namespace predicate | new |
| | `ctx` | per-event borrows | M2, extended |
| | `outbound`, `cjson`, `limits` | replies, advisories, parser, limits | M2 |
| | `reply` | cJSON-compatible writer with duplicate keys | new (PLAN M4) |
| `rbus-broker-net` | `server` | builder, core task, action execution, stop | new (PLAN M3a) |
| | `listener` | URI parsing, bind, retry, accept | new |
| | `conn` | reader and writer tasks, write queue | new |
| | `peer` | peer identity at accept | new |
| | `effects` | effect channels | new |
| `rbus-broker` (bin `rtrouted-rs`) | `main`, `cli`, `config`, `pidlock`, `signals`, `logsink`, `traffic`, `snapshot`, `rundir` | process shell | new (PLAN M3b) |

Dependencies: `broker-core` takes `bytes` and `rbus-wire` only. `broker-net` adds `tokio`. The binary
adds `serde`/`serde_json` (config and snapshot) and `rustix` (euid, file lock, no-follow open). No
other new dependency is needed.

## 2. Core interface changes

Only additions. `Core::handle` keeps its signature.

```rust
/// Unix peer credentials. `start_time` is new.
pub struct Cred {
    pub uid: u32,
    pub gid: u32,
    pub pid: Option<i32>,
    /// Field 22 of /proc/<pid>/stat, read by the transport at accept. None if unreadable.
    pub start_time: Option<u64>,
}

/// The part of a peer's identity used to match alias owners (A1).
pub enum PeerId {
    Unix { pid: i32, start_time: u64 },
    Tcp { ip: IpAddr },
}

impl Peer {
    /// None when credentials or start time are missing: no alias recovery for this client.
    pub fn identity(&self) -> Option<PeerId>;
}

pub struct OwnerKey {
    pub inbox: Bytes,
    pub expression: Bytes,
    pub route_id: u32,
    pub peer: PeerId,
}

pub struct AliasName {
    /// As the client spelled it.
    pub original: Bytes,
    /// As the tree stored it (`A.1.Name` under a table is stored as `A.{i}.Name`).
    pub effective: Bytes,
}

pub struct PersistedEntry {
    pub key: OwnerKey,
    /// Core time. None while the owner is connected.
    pub deadline: Option<Timestamp>,
    /// In registration order, in shared chunks of at most 64.
    pub aliases: Vec<Arc<[AliasName]>>,
}

pub struct Snapshot {
    pub entries: Vec<PersistedEntry>,
}

pub enum Effect {
    // ... existing variants ...
    /// The whole alias store after this event changed it. Latest value wins.
    Persist(Arc<Snapshot>),
}

impl Broker {
    /// `Broker::new` is unchanged; this adds entries loaded by the binary, each with a deadline (A3).
    pub fn with_restored(config: BrokerConfig, restored: Vec<PersistedEntry>) -> Self;
}
```

Choices:

- **Restore is a constructor argument,** not an event. The binary builds the core before the transport
  exists, so no new event or transport path is needed. `BrokerConfig` gains only `debug_route` (5.2).
- **Core time** comes from a clock the binary gives the transport (`Builder::clock`): milliseconds on
  the boot clock, which counts time asleep. Deadlines therefore need no conversion, and the snapshot
  stores core time as it is. The default clock, used in tests, is monotonic since `build`. The core
  reads no clock.
- `PeerId`, `OwnerKey` and `AliasName` derive `Ord`, `Eq`, `Clone` and `Debug` (they are map keys);
  `PersistedEntry` and `Snapshot` derive `Clone`, `Debug`, `PartialEq` and `Eq`, as `Effect` does.
- `peer.pid` is part of `PeerId` as well as the start time. Part 2 names the start time; the pid is
  added because the inbox name is chosen by the client and two processes can start in one clock tick.
- **Chunked alias lists.** A provider registers elements one at a time, and each registration emits a
  snapshot. With chunks, one registration copies at most 64 names plus a vector of n/64 pointers per
  entry. This cuts the quadratic cost of a flat copy by about 64; it does not remove it, and the tree
  already scans a list on each add. Measure a start-up with 10 000 elements before relying on it.

## 3. Broker core

### 3.1 `broker` and `ctx`

```rust
pub struct Broker {
    state: State,
    aliases: AliasStore,
    log: Logger,
    traffic_monitor: bool,
    euid: u32,
}
```

Handlers reach state only through `Ctx`, so it grows with it:

```rust
pub(crate) struct Ctx<'a> {
    pub(crate) state: &'a mut State,
    pub(crate) aliases: &'a mut AliasStore,   // new
    pub(crate) log: &'a mut Logger,
    pub(crate) out: &'a mut Vec<Action>,
    pub(crate) now: Timestamp,
    pub(crate) traffic_monitor: &'a mut bool, // was a copy; diag changes it
    pub(crate) euid: u32,                     // new; diag gate
}
```

`dispatch` dereferences `traffic_monitor`. Every place that builds a `Ctx`, including the unit tests
in `dispatch.rs`, `handlers/subscribe.rs`, `outbound.rs` and `ctx.rs`, gains the new fields.

`handle(event)` runs these steps in order:

1. `aliases.expire(now)`: drop pending entries whose deadline has passed (A6). Cheap: the store keeps
   the earliest deadline and returns at once when `now` is before it.
2. Handle the event:
   - `Connected`: `state.add_client` (unchanged).
   - `Frame`: `dispatch` (unchanged path).
   - `Closed { reason }`: as M2 (advisory unless `Stopping`, clear routes, remove client), then
     `aliases.closed(client, reason)`.
3. If `aliases.take_dirty()`, push `Effect::Persist(aliases.snapshot())` once.

`Closed(Stopping)` never marks the store dirty (A9), so stopping cannot overwrite a good snapshot
with an empty one.

### 3.2 `alias`

Pure data. It holds no routes and calls nothing; the SUBSCRIBE handler and `broker` drive it.

```rust
pub(crate) struct AliasStore {
    entries: Vec<Entry>,               // insertion order, so snapshots are deterministic
    by_key: BTreeMap<OwnerKey, usize>,
    /// Every connected client that holds a route with this key, with or without aliases.
    claims: BTreeMap<OwnerKey, Claim>,
    next_deadline: Option<Timestamp>,
    dirty: bool,
}

struct Entry {
    key: OwnerKey,
    holder: Holder,
    aliases: AliasList,                // chunked; each name has a `restored` flag kept beside it
}

enum Holder {
    Pending { deadline: Timestamp },
    Live { client: ClientId, route: RouteId },
}

struct Claim {
    holders: BTreeMap<ClientId, RouteId>,
    /// Set when a second client appears; cleared only when no holder is left (A1).
    ambiguous: bool,
}
```

| Operation | Called by | Effect |
| --- | --- | --- |
| `claim(key, client, route) -> Vec<AliasName>` | SUBSCRIBE, after **every** new client route | Adds a holder. A second client makes the key ambiguous: drop its entry and log. Otherwise a pending entry becomes live and its names are returned. |
| `keep_restored(route, names)` | SUBSCRIBE, after re-attaching | Stores only the names that were added, each marked restored. |
| `record(key, client, route, name)` | SUBSCRIBE, after a successful alias add | Nothing if the key is ambiguous or the store is at its size limit (below; logged). Otherwise creates the entry if needed and appends. |
| `replay(route, original) -> bool` | SUBSCRIBE, before an alias add | True if `original` is a restored name of this route; clears the mark (A7). Always false for `_RTROUTED.ADVISORY`. |
| `removed_alias(route, topic)` | SUBSCRIBE, after a successful removal | Drops names whose effective form equals `topic`, ignoring one trailing `.`. All advisory occurrences go together (A5). |
| `removed_route(route)` | SUBSCRIBE, after removing a route | Drops the entry and this holder. |
| `closed(client, reason)` | `broker` | `Stopping`: nothing. Otherwise drop this client's live entries and holds (A9). |
| `expire(now)` | `broker` | Drops overdue pending entries. |

A client gets no hold and no entry, with one log line, when `peer.identity()` is `None` or it has no
inbox. The key is built from the client's inbox, the route's stored expression, the route id and the
peer identity.

**Size limit.** The store keeps an upper bound of its encoded size: for each name,
`2 × (original + effective) + 16` bytes, and for each entry `2 × (inbox + expression) + 200`. Every
byte of a printable name encodes as at most two. The bound may not pass 32 MiB **[P3]**, so every
snapshot written can be loaded. A name over the limit is registered but not recoverable; this limits
A1 and needs a line in the README.

### 3.3 `handlers::subscribe`

The M2 flow stays. The new steps are marked **+**.

Add (`add == 1`):

1. Parse and validate as now (PLAN 5.2).
2. **+** `reserved::check(topic)`; if reserved, `rc = 1003` **[P3]**, log, and skip to the reply. A
   frame that is not a request gets the log line only (N2).
3. If the sender has a route with this `route_id` (alias):
   1. **+** If `aliases.replay(route, topic)`: `rc = 0`, change nothing.
   2. Otherwise `state.add_alias_named`, which returns the effective name. **+** On success,
      `aliases.record`.
4. Otherwise (new route): add it and send the connect advisory as now. **+** Then `claim`; for each
   returned name in order, take its **effective** form and skip it if it is `reserved`, if
   `tree.peek_name` says it would now be stored under a different name, or if the add fails (A5; log
   each skip). Pass the successful ones to `keep_restored`.
5. Reply if the frame is a request.

Removal (`add != 1`): unchanged, then **+** `removed_route` or `removed_alias` when `rc == 0`.

An effective name is built from the tree's node names, so it can grow past the 512 bytes the tree
accepts as input. Replaying such a name fails and **only that name is skipped**, with a log line; the
rest of the snapshot loads. This limits A1 and belongs in the README.

Restoring the effective form matters. A provider may hold `A.1.Name` under another provider's table,
stored as `A.{i}.Name`. If it reconnects before the table owner, adding the original spelling would
create a literal node `1` and the table could not return. The original spelling is kept only to
recognise the owner's replay (A7).

The reverse case needs the `peek_name` check. An alias stored literally as `A.1.Name` would, after
another provider has registered `A.{i}.Seed`, be stored as `A.{i}.Name` and cover every instance. It
is skipped. The check is made before adding, because removing a wrong alias afterwards would not
restore the tree's history.

The order in step 4 is: advisory, re-attach, reply. All three are in one `handle` call, so no request
can arrive between the route and its aliases.

### 3.4 `reserved`

```rust
/// True if no client may register `expression` (N1). `expression` is the bytes before the first NUL.
pub(crate) fn check(expression: &[u8]) -> bool;
```

Rules, on tokens split at `.` with one trailing `.` ignored:

- first token `_RTROUTED`, and the expression is not exactly `_RTROUTED.ADVISORY`: reserved;
- first token is `_registered_components`, `_enumerate_elements` or `_trace_origin_object`, and
  either there is no other token or the second token starts with `{`: reserved;
- everything else: allowed.

Removal is not checked.

### 3.5 `tree` and `state`

New methods, with the old ones kept so existing tests and the reference model are untouched:

```rust
impl<R: Copy + Ord> RoutingTree<R> {
    /// As `add`, returning the name as stored. `add` calls this and drops the name.
    pub fn add_named(&mut self, expr: &[u8], route: R, err_on_dup: bool)
        -> Result<Vec<u8>, TreeError>;
    /// The name `add_named` would store, without changing the tree.
    pub fn peek_name(&self, expr: &[u8]) -> Result<Vec<u8>, TreeError>;
}
```

`State` passes both on. A property test holds `peek_name` equal to the name `add_named` then returns.
Nothing else in the tree changes.

### 3.6 `handlers::discovery` and `reply`

`dispatch` selects by exact topic bytes, as it does for SUBSCRIBE:

| Topic | Function | Reads |
| --- | --- | --- |
| `_registered_components` | `registered_components` | `state.routes()` |
| `_RTROUTED.INBOX.QUERY` | `query` | `tree.resolve_partial` |
| `_enumerate_elements` | `enumerate_elements` | route by expression, `tree.route_topics` |
| `_trace_origin_object` | `trace_origin` | `tree.lookup` per name |

Each has the signature `fn(&mut Ctx, ClientId, &RawHeader, &[u8])`, replies only to requests, and
follows PLAN 5.8. `reply` provides an ordered JSON writer that can emit a key twice:

```rust
pub(crate) struct Object { /* growing buffer */ }
impl Object {
    pub fn number(&mut self, key: &str, value: i32) -> &mut Self;
    pub fn array<'a>(&mut self, key: &str, items: impl Iterator<Item = &'a [u8]>) -> &mut Self;
    pub fn finish(self) -> Bytes; // cJSON_PrintUnformatted layout, no trailing NUL
}
```

`_trace_origin_object` appends to one `items` array while adding `count` keys, so it builds the item
list first and writes the object in cJSON's final key order.

### 3.7 `handlers::diag`

`fn diag(ctx, sender, header, payload)`. Two gates in order (PLAN 5.9): the inbox starts with
`rt_diag.`; every command except `heartbeat` needs a unix peer with uid 0 or `euid`. Never replies.

| Command | Output |
| --- | --- |
| `enableVerboseLogs`, `disableVerboseLogs` | core log level, `Effect::SetLogLevel` |
| `logRoutingStats`, `logRoutingTopics`, `logRoutingRoutes` | `Effect::RoutingDump` |
| `enableTrafficMonitor`, `disableTrafficMonitor` | core flag |
| `addNewListener` | `Action::Listen { uri }` |
| `shutdown` | `Action::Stop` |
| `heartbeat`, `dumpBenchmarkData`, `resetBenchmarkData` | log only |

## 4. Transport

### 4.1 Public API

```rust
pub struct Builder { /* limits */ }
impl Builder {
    pub fn queue_frames(self, n: usize) -> Self;      // default 256
    pub fn queue_bytes(self, n: usize) -> Self;       // default 16 MiB [P3]
    pub fn max_payload(self, n: usize) -> Self;       // default 8 MiB (D3); build() rejects
                                                      // n > usize::MAX - 582
    pub fn max_clients(self, n: usize) -> Self;       // default 1024 [P3]
    pub fn drain_timeout(self, d: Duration) -> Self;  // default 1 s
    pub fn clock(self, f: impl Fn() -> Timestamp + Send + 'static) -> Self; // event time
    pub fn build<C: Core>(self, core: C) -> Result<(Server<C>, ServerHandle, Effects), BuildError>;
}

impl<C: Core> Server<C> {
    pub async fn run(self) -> Result<(), ServerError>; // returns after stop
}

#[derive(Clone)]
pub struct ServerHandle { /* sender into the core task */ }
impl ServerHandle {
    /// Resolves when bound or when the retry policy gives up.
    pub async fn listen(&self, uri: &str, retry: Retry) -> Result<Bound, ListenError>;
    pub async fn stop(&self);
}

pub struct Effects {
    pub log_level: watch::Receiver<Level>,
    pub persist: watch::Receiver<Option<Arc<Snapshot>>>,
    pub records: mpsc::Receiver<Record>, // log, traffic, routing dump; bounded, dropped and counted (D9)
}
```

`Persist` has its own `watch` channel, so a full record channel can never drop it. Receivers of the
two `watch` channels copy the value out and release the borrow at once
(`borrow_and_update().clone()`), because a held borrow blocks the core task's send. A test uses a
slow sink.

### 4.2 Tasks and channels

```text
accept task (per listener)--Accepted{stream, peer}---+
reader task (per client)  --Frame | ReadEnd---------+--> core task --try_send--> writer queue
writer task (per client)  --WriteFailed-------------+        |                  (per client)
ServerHandle              --Listen | Stop-----------+        +--> Effects channels
```

One bounded inbound channel feeds the core task. When it is full, every reader waits its turn, so a
core that falls behind slows all clients. The core task never waits: writer queues use `try_send`, effect channels drop
or overwrite.

Per client the core task keeps:

```rust
struct ClientLink {
    queue: mpsc::Sender<RawFrame>,
    queued_bytes: Arc<AtomicUsize>, // added on enqueue, subtracted after write
    closing: Option<CloseReason>,   // the first terminal cause wins
    reader: AbortHandle,
    writer: AbortHandle,
}
```

All reader and writer tasks are spawned into one `JoinSet` that the core task also polls. A task that
panics or ends without reporting is seen there and becomes a read or write error for its client; the
first terminal cause wins, so each client still gets exactly one `Closed`.

The reader checks the announced header length with `peek_len` and disconnects above 582 bytes before
decoding (D14).

**Client limit.** As C does with its descriptor limit (rbus src/rtmessage/rtrouted.c:1869-1872), a
connection over the limit is accepted and closed at once, with a log line. The core task counts
clients and closes the stream before registering it, so it gets neither `Connected` nor `Closed`. The
default of 1024 is near C's `FD_SETSIZE`.

The one-`Connected`-one-`Closed` rule (part 2, T1) covers **admitted** connections. A stream refused
at the limit, or still unregistered at stop, is never admitted: the core does not learn of it, as in C,
and no advisory is sent. A test covers both cases.

A frame that would take `queued_bytes` over `queue_bytes` closes the client with `QueueFull`, except
when the queue is empty, so one frame of up to `max_payload` always fits.

Ordering rules are those of PLAN 3.2 and are not restated here: `Connected` before reader and writer
start; actions of one batch in order; `Closed` for a batch delivered before the next external event;
half-close drains the writer within `drain_timeout`.

### 4.3 Peer identity

At accept, `peer::identify(&stream)`:

- unix: `UnixStream::peer_cred()` for uid, gid and pid, then read `/proc/<pid>/stat` and take field
  22, parsing after the last `)` because the command name may contain spaces;
- tcp: the peer address.

A failed read leaves `start_time = None`: the client works but gets no alias recovery.

### 4.4 Stop

On `ServerHandle::stop` or `Action::Stop`:

1. Stop accepting and cancel pending binds. A stream accepted but not yet registered is closed and
   gets neither `Connected` nor `Closed`, as PLAN 3.3 says: it never became a client. A connection
   already closing keeps its first cause.
2. Let writers drain for at most `drain_timeout`.
3. Close every socket.
4. Call `handle(Closed { Stopping })` for each remaining client. From these calls, only effects are
   applied; socket actions are discarded.
5. Remove the unix socket files this server bound.
6. `run` returns, dropping the effect senders.

Signals and the diag stop command both end here, so there is one cleanup path. Step 4 differs from
PLAN 3.3, which discards everything. Step 5 moves socket removal from the shell (part 2, P4) into the
transport, which is the part that knows what it bound, including listeners added at run time. Each
bound path is held by a guard that unlinks it when dropped. Every step is bounded, so `run` always
returns, and **nothing aborts it**: every registered connection gets its `Closed`, including when the
drain time runs out with writes pending. A test forces that case.

## 5. Process shell

### 5.1 Start-up

1. Take the pid lock, before reading the command line as C does
   (rbus src/rtmessage/rtrouted.c:1940-1953): open `/tmp/rtrouted.pid`, `flock` exclusive and
   non-blocking; then check that the path still names the locked file (same device and inode), and
   retry if not. Held: exit 12. Cannot be opened: print why and exit 0, as C does.
2. Parse the command line. Install signal handlers.
3. Read the config file, if it exists. Unparsable: exit 1.
4. Create `/tmp/.rbus` (0755). Failure: warn (P7).
5. Load the snapshot (5.3).
6. Build the core with `with_restored`, then `Server` with the boot-clock function.
7. Start the effect tasks and `run`.
8. Request every listener concurrently, while serving and watching signals. If **no** listener is
   bound within 180 s **[P3]**, or all requests have already failed, log and exit 2 (P3). Once one is
   bound, the others keep retrying in the background as in PLAN 5.11.
9. Wait for a signal or for `run` to return.

### 5.2 Command line and config (P2)

| Option | Effect |
| --- | --- |
| `-s, --socket <uri>` | listener, repeatable; default `unix:///tmp/rtrouted` |
| `-c, --config <path>` | default `/etc/rtrouted.conf`; its listeners and `log_level` replace the command line's |
| `-l, --log-level <level>` | log level |
| `-r, --debug-route` | enable the traffic monitor (D6) |
| `-f`, `-d` | accepted and ignored |
| `--alias-store <path>` | new; default `/tmp/rbus-broker.aliases` **[P3]** |
| `--max-clients <n>` | new |

Also kept from PLAN: the long option names, `--help`, the `spake2plus` warning, and the traffic monitor switched on when `/nvram/rtrouted_traffic_monitor`
exists. In C, `-r` also adds a `>` route that `_registered_components` lists
(rbus src/rtmessage/rtrouted.c:2026-2033). So with `BrokerConfig::debug_route` set, that reply
includes `>`; no route is added. The D6 row in PLAN needs this sentence.

### 5.3 Snapshot file (A2, A3, A6, A8)

JSON, version 1 **[P3]**. Registered names are printable ASCII, so strings are safe.

```json
{"version":1,"boot_id":"…","entries":[
  {"inbox":"rbus.prov.INBOX.812","expression":"com.example.prov","route_id":10000,
   "peer":{"unix":{"pid":812,"start_time":44120}},"deadline_boot_ms":null,
   "aliases":[["Device.X.1.Name","Device.X.{i}.Name"]]}]}
```

Load, in order. Any failure means "start empty", with one log line naming the cause:

1. open with no-follow and non-blocking; regular file; owned by euid; no group or other permission
   bits; at most 32 MiB (the store's size limit, 3.2);
2. parse; `version == 1`; `boot_id` equals `/proc/sys/kernel/random/boot_id`; every original name
   passes `validate_string` and is not reserved; every effective name is printable (it can exceed 127
   bytes); keys are unique;
3. give every entry without a deadline `now + 10 min`; drop entries past their deadline;
4. write the file back; if the write fails, start empty (A3).

"Now" is `rustix`'s boot-time clock, the same function the transport is given. `deadline_boot_ms` is
core time.

Write: serialize to `<path>.<pid>.tmp` (removed first if present, then created exclusively, 0600),
and `rename` over the path, so a file left by a crash cannot block later writes. One writer task owns
the file. It takes the latest value from the `persist` channel, so bursts collapse into one write,
and when the channel closes it writes the final value and ends. No `fsync`: the file is only valid
within one boot (A8).

### 5.4 Stop (P4)

A TERM or INT signal calls `handle.stop()`; the diag stop command reaches the same point from inside.
Then: wait for `run` to return (4.4); wait at most 2 s for the snapshot writer's final write; remove the pid file; exit 0 (P4). If the final write fails or times out, log
it: persistence is best effort (A2) and the previous snapshot stays in place.

The broker stays in the foreground, so the shipped `rbus.service` must stop using `Type=forking` (P5).

### 5.5 Sinks

- **Log sink:** one task writes `Record::Log` and `RoutingDump` to stderr; reports the drop count.
- **Traffic sink:** appends one line per `TrafficLog` (PLAN 5.10); opens with no-follow and
  non-blocking, requires a regular file, mode 0600, owned by euid, one link.

## 6. Failure handling

| Failure | Behaviour | Where |
| --- | --- | --- |
| Bad header or oversized payload | close with `BadFrame` (D2, D3, D12, D14) | `conn` |
| Bad request body | error reply or silence per PLAN 5 | handlers |
| Writer queue full | close that client (T3) | `server` |
| Accept error (`EMFILE` and similar) | log, wait 100 ms, continue | `listener` |
| Client limit reached | accept, close, log | `server` |
| Panic in a reader or writer task | treated as a read or write error for that client | `server` |
| Panic in the core task | process exits non-zero; the supervisor restarts it | `server` |
| Snapshot unreadable or unwritable | log; run without recovery | `snapshot` |

## 7. Traceability

Test names follow the repo convention. "M2" means the test family exists today.

| Requirement | Module | Test (crate) |
| --- | --- | --- |
| T1 | `server` | `t1_one_connected_one_closed` (net) |
| T2 | `server` | `t2_arrival_order` (net) |
| T3 | `server`, `conn` | `t3_slow_reader_closed_others_flow`, `t3_byte_bound` (net) |
| T4 | `conn` | `d2_*`, `d3_*`, `d12_*`, `d14_*` (net) |
| T5 | `listener` | `t5_unix_tcp_nodelay_runtime_listen` (net) |
| T6 | `peer` | `t6_unix_identity`, `t6_tcp_ip` (net) |
| T7 | `server` | `t7_stop_drains_and_reports` (net) |
| C1, C2, V1 | `handlers::subscribe`, `broker`, `outbound` | `s5_2_*`, `s5_5_*` (core, M2) |
| R1, R2, R3 | `tree` | `s5_3_*`, `tree_model` (core, M2) |
| D1–D4 | `dispatch` | `s5_4_*`, `d1_*`, `d16_*` (core, M2) |
| H1 | `handlers::subscribe` | `s5_2_*` (core, M2) |
| H2 | `handlers::discovery`, `reply` | `s5_8_*`, `replay_discovery_full` (core) |
| H3 | `handlers::diag` | `s5_9_*` (core) |
| H4 | `dispatch` | `s5_6_hello_bounces` (core) |
| N1–N3 | `reserved` | `n1_reserved_table`, `n2_reply_code`, `n3_shared_route_allowed` (core) |
| A1, A4, A5 | `alias`, `handlers::subscribe` | `a1_*`, `a4_reattach_in_order`, `a5_skip_taken_name` (core) |
| A2, A3, A6, A8 | `alias`, `snapshot` | `a2_persist_latest`, `a3_unwritable_starts_empty`, `a6_expiry`, `a8_other_boot` (core, bin) |
| A7 | `alias`, `handlers::subscribe` | `a7_replay_restored_only`, `a4_restore_before_table_owner` (core) |
| A9 | `alias`, `broker` | `a9_stopping_keeps_entries` (core) |
| P1 | `pidlock` | `p1_second_instance_exit_12` (bin) |
| P2 | `cli`, `config` | `p2_precedence` (bin) |
| P3 | `main` | `p3_no_listener_exits` (bin) |
| P4, P5 | `main`, `signals` | `p4_sigterm_cleans_up` (bin) |
| P6 | `logsink`, `traffic` | `s5_10_*` (bin) |
| P7 | `rundir` | `p7_rundir_created` (bin) |

End to end (container, PLAN M5): restart only the broker with a C provider left running and check its
elements answer again (risk R-A).

New rows for PLAN section 6, each with a README note: alias persistence (D18), reserved names (D19),
owner replay of a restored alias (D20), no-listener exit (D21), client limit (D22), clean stop (D23);
D6 changes and D5 needs rewording (part 3, section 11.1).

## 8. Existing M2 code

| File | Verdict | Change |
| --- | --- | --- |
| `api.rs` | keep, extend | section 2 |
| `broker.rs` | keep, extend | expiry, alias close, persist, `with_restored` |
| `ctx.rs` | keep, extend | the new borrows of section 3.1 |
| `state.rs` | keep, small change | `add_alias_named` |
| `tree/` | keep, small change | `add_named`, `peek_name` |
| `dispatch.rs` | keep, extend | handler table; two tests that register the SUBSCRIBE topic now expect rejection and need a separate safe-walk test |
| `handlers/subscribe.rs` | keep, extend | section 3.3 |
| `outbound.rs` | keep | only its test contexts |
| `limits.rs` | keep | none |
| `cjson.rs` | keep | part 3 may simplify it |
| `tests/` | keep | replay is unaffected: no fixture registers a reserved name and replay restores nothing |

Test changes the steps must include: `Cred` literals gain `start_time`; the discovery stub test is
replaced when the handlers land (M4); M4 also adds the replay sidecar and turns the six prefix
fixtures into full replays.

Nothing is thrown away. The C-shaped parts (route-list walking, the history-dependent tree rules) are
behaviour a client can observe; part 3 decides whether any of them may go.

## 9. Build order

Each step is one or a few briefs, verified on the other engine.

1. Core: `add_named`; `reserved`; the SUBSCRIBE check.
2. Core: `api` types; `alias`; the SUBSCRIBE, `ctx` and `broker` wiring; chunked lists.
3. Net: `server` and `conn` with stub cores (PLAN M3a), then `listener`, `peer`, `effects`.
4. Bin: shell, snapshot, signals (PLAN M3b). First running broker.
5. Core: discovery and `reply` (M4). Container interop (M5). TCP and config (M6). Diag and traffic
   (M7). Hardening (M8).

Steps 1–2 and step 3 touch different crates and can run in parallel once `api` is in.

## 10. Open items

| Item | Proposed | Decided by |
| --- | --- | --- |
| Error code for a reserved name | 1003 (protocol error): the only code a C client reports as an invalid name (rbus src/core/rbuscore.c:987-996, src/rbus/rbus.c:3215-3218) | part 3 |
| Snapshot path and format | `/tmp/rbus-broker.aliases`, JSON v1 | part 3 |
| Write-queue byte limit; client limit | 16 MiB; 1024 | owner, then M8 measurements |
| Exit code and time limit when no listener binds | 2; 180 s | part 3 |
| TCP keepalive | not in v1 | owner |

Assumptions to check while building: `rustix` exposes the boot-time clock safely; `/proc/<pid>/stat` of a peer is readable by the broker's user (a
`hidepid` mount would turn recovery off); `peer_cred()` reports the pid on the target platforms.
