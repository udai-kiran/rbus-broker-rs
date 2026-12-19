# rbus: crates, transports and components

Status: **draft 2**. Draft 1 had one external review; the changes made for it are not re-reviewed. It comes after `04-broker-lld.md` and `05-client-lld.md`
and **replaces what they, part 2 and PLAN section 3 say about crate layout and transport structure**.
It changes no behaviour a C program can observe: part 3 (`03-contract.md`) is unchanged.

Audience: agents and engineers. `06-architecture.html` is generated from this file; edit only this file.

## 1. Goals

From the owner:

- `main` only brings up the app; the router and the client each have an app that brings up transports.
- A transport calls back into whatever handles the events.
- More than one transport can be registered.
- Reusable components with their own state machines, each testable alone.
- The rbus decisions (matching, routing, forwarding, discovery) live apart and are tested one by one.

The owner accepted: the plumbing is shared between router and client, the client lives in this
workspace, and the router app is a library inside the router's package.

## 2. Crates

```text
                 router                                client
main        rtrouted-rs (bin)                        the user's program
app         rbus-broker (lib): router app            rbus-client
logic       rbus-broker-core          no I/O         rbus-model                 no I/O
driver      rbus-transport::server                   rbus-link
plumbing    rbus-transport: stream kinds, frame reading and writing, queue limits
interface   rbus-transport-api        no I/O
codec       rbus-wire                 no I/O
```

| Crate | Depends on | Holds | I/O |
| --- | --- | --- | --- |
| `rbus-wire` | (codec deps) | unchanged | no |
| `rbus-transport-api` (new) | `bytes`, `rbus-wire` | `Handler`, `Event`, `Action`, `ClientId`, `Timestamp`, `Peer`, `CloseReason` | no |
| `rbus-broker-core` | `rbus-transport-api`, `rbus-wire`, `bytes` | the router's decisions and state; `Effect`, `Level`, `BrokerConfig` | no |
| `rbus-transport` (was `rbus-broker-net`) | `rbus-transport-api`, `rbus-wire`, `tokio` | stream kinds, frame reader and writer, queue limit, the server | yes |
| `rbus-broker` (bin `rtrouted-rs`) | the above, `rustix`, `serde_json` | lib: the router app (process shell of 04 section 5); `main.rs`: call it | yes |
| `rbus-model` (new) | `rbus-wire`, `bytes` | the client's element tree, tables, dispatch, subscriptions | no |
| `rbus-link` (new) | `rbus-transport`, `rbus-wire`, `bytes`, `tokio` | one connection: reconnect, replay, request matching, registrations | yes |
| `rbus-client` (new) | `rbus-link`, `rbus-model`, `bytes`, `tokio` | the public client API | yes |

- The trait has its own crate because `rbus-broker-core` implements it and must not depend on `tokio`.
  A cargo feature that removes `tokio` from `rbus-transport` is not used: features unify across a
  workspace.
- `rbus-broker-core::api` stays and re-exports the interface, so the core is still reached through
  `rbus-broker-core::api`.
- `rbus-transport` names nothing from `rbus-broker-core`.
- **Peer identity stays in the core.** `Peer` moves to the interface crate, so 04's
  `impl Peer { fn identity }` cannot be written there or in the core. The core has a function
  `identity(&Peer) -> Option<PeerId>` and keeps `PeerId`. The transport only collects credentials.
- No stream trait is added: `futures` is not a dependency. `Subscription` (05 section 5.1) has
  `async fn next(&mut self) -> Option<Result<Sample, EventError>>`.
- Client crate names are working names; `rbus` itself is taken by the published crate.

## 3. The handler interface

```rust
pub trait Handler: Send + 'static {
    /// The handler's own effects. The transport never looks inside them.
    type Effect: Send + 'static;
    /// Called from one task only, in arrival order. Never blocks or awaits.
    fn handle(&mut self, event: Event) -> Vec<Action<Self::Effect>>;
}

pub enum Action<E> {
    Send { client: ClientId, frame: RawFrame },
    Disconnect { client: ClientId },
    Listen { uri: String },
    Stop,
    Effect(E),
}
```

`Event` and `EventKind` are as in PLAN section 3.3. In the core:
`pub use rbus_transport_api::Handler as Core;` and `pub type Action = rbus_transport_api::Action<Effect>;`.

**Effects.** The server cannot split effects into channels without knowing them, so it hands each one,
in action order, to a sink the app supplies:

```rust
pub trait Sink<E>: Send + 'static {
    /// Called from the core task. Must not block or wait.
    fn effect(&mut self, effect: E);
    /// What the transport itself has to say: bound, bind failed, client refused.
    fn notice(&mut self, notice: Notice);
}
```

The router app's sink does what 04 section 4.1 gave the transport: latest-value channels for the log
level and the alias snapshot, and one bounded channel for log, traffic and routing-dump records that
drops and counts when full (D9).

## 4. Stream kinds and several transports

A **stream kind** is registered by its URI scheme. Listeners are created from URIs, so a URI given on
the command line and one arriving at run time (`Action::Listen`, diag `addNewListener`) go the same
way.

```rust
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub trait StreamKind: Send + Sync + 'static {
    fn scheme(&self) -> &'static str;                 // "unix", "tcp", "mem"
    fn bind<'a>(&'a self, address: &'a str)
        -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>>;
    fn connect<'a>(&'a self, address: &'a str)
        -> BoxFuture<'a, io::Result<Box<dyn Stream>>>;
}
pub trait Acceptor: Send + 'static {
    fn accept(&mut self) -> BoxFuture<'_, io::Result<(Box<dyn Stream>, Peer)>>;
}
```

- The only new dependency beside `tokio` is `rustix`, for looking up interface names in TCP addresses.
- A kind owns what is specific to it: the unix kind removes a dead socket file (D11), sets mode 0666
  and unlinks on drop; the TCP kind sets no-delay; each reports peer identity.
- **The bind-retry policy is not part of a kind.** The server applies it (part 3 section 10).
- Registering a scheme twice is an error at start. A `Listen` with an unknown scheme is a failed bind:
  reported as a notice, and the core is unaffected.
- **`mem`** is an in-process kind for tests. Its peer is a new `Peer::Local`, which has no identity, so
  no alias recovery.

```rust
// rbus-broker (lib)
RouterApp::new(config)
    .register(UnixKind)
    .register(TcpKind)
    .run()      // pid lock, config, snapshot, sinks, signals, server
```

`main.rs` parses nothing itself: it calls the router app and turns the result into an exit code.

## 5. The server

The server is in `rbus-transport`, generic over `Handler`. **It alone** holds the accept loops, the one
core task, the client table, admission, queue limits, stop and `Listen`.

- Every listener of every kind feeds **one** channel into **one** task, which alone calls `handle`.
  There is no per-transport or per-connection callback.
- `ClientId`s come from one counter in that task.
- The task stamps `Event.now` from one clock (`Builder::clock`) as it takes each event.
- A full inbound channel makes **every** reader wait its turn. It never blocks a writer.
- **One `Connected`, one `Closed`** for every *admitted* connection, whatever its kind. A stream
  refused at the client limit, or unregistered at stop, is never admitted.
- Stop is 04 section 4.4. An admitted client **already closing keeps its first reason** and gets that
  `Closed`, once; only the others get `Closed(Stopping)`; one already closed gets nothing. The reason
  decides advisories and alias retention (part 2, A9). The effects of these calls are applied. A test
  uses two stream kinds, a batch with `Disconnect` then `Stop`, and a writer failing at the same time.

## 6. Components with their own state

Each is a plain type: `on(input, now)` returns outputs. No framework, no macro, no timer service.

| Component | Crate | States or rule | Tested alone by |
| --- | --- | --- | --- |
| Connection lifecycle | transport | admitted, closing (first cause wins, stop included), closed | every order of causes gives one `Closed` with the first reason |
| Queue limit | transport | frames and bytes; one frame always fits an empty queue; answers admit or full | counter model; the caller decides what full means |
| Bind retry | transport | waiting, binding, bound, gave up, cancelled | scripted results and times |
| Replay plan | link | the registration order after a reconnect | route table in, ordered steps out |
| Pending requests | link | sequence, deadline; re-sent only if the send failed | interleavings, timeouts, wrap-around |
| Registrations | link | per key: adding, held, removing; undo only what a call added | the `{i}` and `[alias]` equivalence table |
| Subscription | model | pending, active, dirty, removed | scripted events |
| Dead-subscriber probe | model | suspect, two probes 60 s apart, remove or clear | fake clock |

Not separate components: the stop sequence, the snapshot writer, admission, alias expiry (part of the
alias store), the interval counter and the value-change poll (rules inside subscriptions).

The broker closes a client whose queue is full; the client library waits or drops as C does. So the
two share the *limit*, not the reaction.

## 7. Testing the decisions

In `rbus-broker-core`, as files, not crates:

| Decision | Form |
| --- | --- |
| Matching | the routing tree and its model test (exist) |
| Registration | `decide(request, state view) -> Decision`, then a separate apply |
| Forwarded frame | pure function of destination route id, header and payload |
| Undeliverable bounce | pure function of header; the handler still gets the original payload |
| Internal handler selection | topic to handler |
| Discovery | state view and query to reply bytes |
| Reserved names | a predicate |

**The forwarding walk is not split into plan and execute.** C walks a live route list while handlers
change it, and the broker copies that (`crates/broker-core/src/dispatch.rs`, `walk`; D3, D16). It is
tested as a whole.

In the client, `rbus-model` is the logic crate and takes inputs and time (05 section 4).

Test levels:

1. components and decisions alone;
2. the server with stub handlers over **real** unix and TCP sockets (required, unchanged);
3. the router over `mem` (additional, does not replace 2);
4. replay of recorded traffic through `Handler`, byte for byte (unchanged);
5. interop with C in a container.

Coverage gate: 90 % lines on `rbus-broker-core`, `rbus-transport-api`, `rbus-transport`, `rbus-model`,
`rbus-link` and `rbus-client`, each from the change that gives it code.

## 8. Order of work

Every step keeps the workspace tests green.

1. **Interface crate.** Move the types from `broker-core/src/api.rs`, re-export them, make `Action` and
   `Core` carry the effect type. Edits to tests are `type Effect` in both implementations,
   `dyn Core<Effect = Effect>` in both object tests and the match on `Action`; no assertion or fixture
   changes. Reword "Transport-assigned" (the server assigns ids).
2. **Transport** (PLAN milestone M3a). Rename `broker-net` to `rbus-transport`, with the `CLAUDE.md`
   names and rules in the same change. Components first, then kinds, then the server.
3. **Router app** (M3b): the lib target and a thin `main.rs`.
4. **Decision functions** in the core, at any point after step 1, with replay as the check.
5. **Client**, in the order of 05 section 10.

## 9. Not doing

- Plugins loaded at run time, or a generic endpoint covering both accept and connect drivers.
- A crate per decision, or a crate per stream kind.
- Sharing `rbus-model` and `rbus-broker-core`: they make different decisions.
- A shared reconnect or replay: only the client has them.
