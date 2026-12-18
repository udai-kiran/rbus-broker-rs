# rbus broker: component design

Status: **draft 3** for review. Two external review rounds were run; the changes made after the
second round have not been reviewed again. Part 2 of the design-first work. Inputs: part 1
(`01-use-cases.md`, in PR #8). Part 3 is now `03-contract.md` (the wire and behaviour contract, with the
keep-or-fix ledger for every C quirk) and part 4 (the Rust crate design that follows from 2 and 3).

Audience: agents and engineers working on the Rust port. A rendered copy for people is
`02-component-design.html`, generated from this file by `build_html.py`. Edit only this file.

## 0. What this document decides, and what it does not

It decides **responsibilities, boundaries, ownership of state, and the policy for each observed gap**.
It does not decide byte formats (part 3) or Rust types and crate APIs (part 4).

Every requirement is stated as an outcome a client or operator can observe, and traced to the use
cases (UC-nn) and gaps (Gn) of part 1. Nothing here restates how the C code is built. Where this
document departs from C, the departure is called out so part 3 can record it.

### 0.1 Decisions already taken

| ID | Decision | Taken by | Consequence |
| --- | --- | --- | --- |
| DD-1 | After a broker restart, the broker **persists aliases** and re-attaches them when the same owner re-subscribes (section 5). | project owner | Fixes G1 for unchanged C clients. Needs a small persistence port. |
| DD-2 | The broker **reserves its own namespace**: no client may register the broker's control topics or anything under `_RTROUTED.`, except `_RTROUTED.ADVISORY` (section 6). All other names behave as in C. | project owner | Closes the SUBSCRIBE takeover (G3) without changing what real clients can do. |
| DD-3 | An owner has **10 minutes** after a restart to reclaim its aliases (section 5, A6). | project owner | Unclaimed entries are dropped after that. |
| DD-4 | A **TCP** peer is identified by its IP address, together with the rest of the owner key (section 5, A1). | project owner | TCP clients get recovery too; the risk in R-E is accepted. |
| DD-0 | The Rust broker serves **unchanged C clients** for every use case in part 1 that a deployment uses. The C source and recorded traffic are the test of that. | standing project rule | Part 3 decides what "unchanged" means byte for byte. |

Everything else in this document is a **proposal** until the owner confirms it.

### 0.2 Scope of the broker

In scope: everything `rtrouted` does that a client or operator can observe (part 1, groups A to I).

Out of scope for the broker (they belong to the client library, to separate services, or to v2):

- The session manager (UC-12, G8). It is an ordinary provider, not part of the broker.
- Subscription persistence and cleanup of crashed subscribers on the provider side (UC-24, UC-25, G2, G11). They live in the client library.
- Encryption of the client link (UC-39). Excluded from v1; the design keeps room (section 8.2).
- Round-trip timestamping, router benchmarking and the quick-get shortcut (already excluded in the plan).

## 1. Component view

```text
                          +-------------------------------+
   unix / tcp sockets --> |  Transport (rbus-broker-net)  | <-- one reader and one writer
                          |  listeners, per-client queues |     task per client
                          +---------------+---------------+
                                          | Core::handle(event) -> actions   (one task, in order)
                          +---------------v---------------+
                          |   Broker core (broker-core)   |   no I/O, no clocks
                          |  registry . routes . tree     |
                          |  dispatcher . control handlers|
                          |  alias store . advisories     |
                          +---+-----------+-----------+---+
                effects: log  |  persist  |  traffic  |
                          +---v-----------v-----------v---+
                          |  Process shell (rtrouted-rs)  |
                          |  CLI . config . pid lock .    |
                          |  signals . log sink . files   |
                          +-------------------------------+
```

This design adds responsibilities to the plan's three parts. The crates that hold them are set by
`06-architecture.md`, which adds an interface crate and the client crates.

## 2. Components

### 2.1 Transport

**Responsibility.** Own every socket and every task. Turn bytes into frames and frames into bytes. Give
the core a total, ordered, race-free view of connections.

**Owns.** Listeners; per-client reader and writer tasks; each client's bounded write queue; the
connection counter; peer identity.

**Requirements.**

- **T1.** For each accepted connection, emit exactly one `Connected` and exactly one `Closed`, in that order, however the connection ends (UC-01, UC-07, plan rule).
- **T2.** Deliver events to the core from one task, in arrival order, without blocking the core on any socket (G4, UC-16).
- **T3.** Keep a bounded write queue per client. When it is full, close that client and report `QueueFull`; never wait for it (G4). This is the plan's rule; it departs from C, which writes straight to the socket.
- **T4.** Reject malformed frames the way part 3 specifies, and never panic on hostile input (UC-07).
- **T5.** Support `unix://` and `tcp://` listeners and TCP no-delay (UC-01, UC-38). Own the whole listener life cycle, including a bind requested at run time (`Action::Listen`, UC-36). Report bind outcomes to the process shell, which holds only the startup policy (G7).
- **T6.** Pass the peer's identity to the core with `Connected`: for unix sockets the credentials (the diag gate, UC-34) and the peer process's start time; for TCP the peer's IP address (section 5).
- **T7.** On a stop request, stop accepting, finish or drop queued frames within a bounded time, close every socket, and report `Closed(Stopping)` for each client (UC-02, G5).

**Does not.** Interpret a topic, a route or a payload. The transport names nothing from the core except the `api` module.

### 2.2 Broker core

**Responsibility.** Everything that depends on routing state: who is connected, what they registered,
where each frame goes, and what the broker itself says.

**Owns (single owner, no locks).** The client registry; the route list in registration order; the
routing tree; the alias store; the duplicate-warning throttle; the traffic-monitor and log-level
flags; the current time as given by each event.

| Sub-component | Responsibility | Requirements |
| --- | --- | --- |
| Client registry | One record per connected client: id, identity string, peer, inbox. | **C1.** A client's inbox is the first registered route whose topic contains `.INBOX.` (UC-04). **C2.** The first inbox registration produces one connect advisory; every close produces one disconnect advisory, delivered before the client's routes are removed, except when the close is the broker stopping (UC-07). |
| Routes and tree | The ordered route list and the topic tree; add, alias, remove, lookup. | **R1.** Matching is token-exact, with table placeholders `{i}` matching an instance number, `[alias]` or `*` in a query (UC-05, UC-10, G19). Part 3 also records C's wider handling of names in braces (rbus src/rtmessage/rtRoutingTree.c:263-269). **R2.** Removing a route removes every tree entry it owns (D15). **R3.** A registered expression is printable ASCII, under 128 characters (UC-05). |
| Dispatcher | For one frame, pick routes, forward or bounce. | **D1.** Forward to every matching route in tree order, with `control_data` set to the receiver's route id (UC-09, UC-20). **D2.** If nothing matches and the frame is a request, turn it into an empty response flagged undeliverable and send it to the request's reply topic, once (UC-15). A frame that is not a request is dropped. **D3.** Delivery must not follow a route list that a handler has invalidated (D16). **D4.** A zero-length payload is dispatched like any other (D1, G14). |
| Control handlers | The topics the broker answers itself. | **H1.** SUBSCRIBE add, alias and remove, with the result codes of part 3, replying only to requests (UC-05). **H2.** The four discovery queries, each replying only to requests (UC-30 to UC-33). **H3.** The diag topic, with its two-gate permission check (UC-34). **H4.** No `HELLO` handler: a frame for that topic is treated as any unrouted frame (UC-04). |
| Alias store | Remember aliases across a broker restart. | **A1** to **A9** in section 5. |
| Advisories | Build connect and disconnect notices. | **V1.** Sent to every route subscribed to `_RTROUTED.ADVISORY` except the subject, with no error if none exists (UC-04, UC-07). |
| Reserved namespace | Protect the broker's own names. | **N1** to **N3** in section 6. |

**Does not.** Do I/O, read a clock, hold a socket, or block. It returns actions; it never performs them.

### 2.3 Process shell

**Responsibility.** Everything about being a process: CLI, config file, pid lock, logging, files,
signals, and the wiring of core to transport.

**Requirements.**

- **P1.** Take the single-instance lock before anything else; a second instance exits with a distinct non-zero code (UC-01).
- **P2.** Read the config file (listeners, log level) and the command line. State which wins and what each flag does. Do not reproduce flag behaviour that contradicts the help text (G13).
- **P3.** Fail to start, with a clear message and a non-zero exit, when no listener could be bound; log each listener that fails and run with the rest (G7). This departs from C.
- **P4.** Handle the termination signals: ask the transport to stop, wait a bounded time, flush the alias snapshot, remove the pid file and the unix socket file, then exit 0 (UC-02, G5).
- **P5.** Run in the foreground under a supervisor. The broker does not daemonize (plan divergence D7: it would need `unsafe`). The existing `rbus.service` uses `Type=forking` (rbus conf/rbus.service:23), so the shipped unit must change; `-f` stays accepted (UC-03).
- **P6.** Execute core effects: write log lines, append traffic-monitor records to a file opened safely (no-follow, regular file, mode 0600) and write the alias snapshot (UC-35).
- **P7.** Create `/tmp/.rbus` (mode 0755) at startup; warn and continue if that fails, as C does (rbus src/rtmessage/rtrouted.c:1954-1958). Unchanged C clients write liveness markers there, and a provider drops cached subscriptions whose marker is missing (rbus src/rbus/rbus_subscriptions.c:621-639).

## 3. Interfaces

### 3.1 Transport and core

The existing `Core` interface stays: the transport calls one synchronous `handle(event) -> actions`
from one task. Events are `Connected`, `Frame` and `Closed`, each stamped with the transport's
monotonic time. Actions are `Send`, `Disconnect`, `Listen`, `Stop` and `Effect`. `Connected` gains
the identity fields of T6.

Two further additions are proposed, both small:

- **Restore.** A new event kind (or a field of the startup configuration) carries the persisted alias snapshot into the core once, before the first `Connected`. The shell has already dropped a snapshot from another boot (A8) and converted deadlines to core time (A6).
- **Persist.** A new effect carries the current snapshot out, emitted when the store changes. It does not share the droppable log channel: it is latest-value-wins, like the log level, and the shell flushes it on stop.

### 3.2 Core and process shell

Effects only: log, set log level, traffic record, routing dump, persist snapshot. The core never
reads a file or a clock. The shell never reads core state except through effects.

## 4. Data, ownership and failure model

| Data | Owner | Lifetime |
| --- | --- | --- |
| Sockets, queues | Transport | Per connection |
| Clients, routes, tree | Core | Process lifetime |
| Alias store | Core | Process lifetime, and across restarts through the snapshot |
| Config, pid lock, log sink, files | Process shell | Process lifetime |

**Failure model (what the design promises).**

| Event | Promise |
| --- | --- |
| A client dies | Its routes and recoverable aliases are removed, a disconnect advisory goes out, nothing else is affected (UC-07). |
| A client stops reading | Only that client is closed, after its queue fills (T3). |
| A client sends garbage | The client is disconnected or the frame dropped as part 3 specifies; the broker never panics. |
| The broker is stopped by signal | Sockets close, the snapshot is flushed, files are removed, exit 0 (P4). |
| The broker crashes and is restarted | Clients reconnect on their own; aliases return when their owners re-subscribe in time, as of the last snapshot written (A2). |
| The snapshot file is missing, stale or corrupt | The broker starts empty and logs it. A bad snapshot never stops startup. |

## 5. Alias persistence across a broker restart (DD-1)

### 5.1 The problem

After a restart, a C client replays its **listeners** (inbox and component name, each with its original
route id) but not the **aliases** (each element name registered under the component's route). The client
does not store aliases, so only the broker ever knew them (UC-08, G1). Without help, element names stay
unroutable until the provider re-registers, and nothing prompts it to.

### 5.2 What the broker must do

- **A1. Record.** The store holds, per **owner key**, the successful alias registrations in order. Each keeps both the **original spelling** and the tree's **effective name** (where a `{i}` table node exists, `A.1.Name` is stored in the tree as `A.{i}.Name`, and removal uses that spelling: rbus src/rtmessage/rtRoutingTree.c:244-260, 720-745). An owner key is: inbox name, route expression, client route id and the peer identity of T6 (process start time for unix peers, IP address for TCP). Live entries belong to one connection, so a close removes only that connection's entries. An entry changes only after a successful add or removal by that owner, including removal of the whole route. **No recovery** is offered, and the reason is logged, when the peer identity is unavailable or when two live connections have the same owner key.
- **A2. Persist.** On every change, emit the snapshot. The shell writes it atomically (temporary file, then rename), mode 0600. This is **best effort**: a registration acknowledged just before a crash can be lost, and a removal just before a crash can come back. The path is configurable; the default is under `/tmp` but outside `/tmp/rtrouted*`, which an existing unit deletes on stop (rbus conf/rbus_rdkv.conf:24).
- **A3. Restore.** At startup, every loaded entry becomes **pending**. One that has no deadline gets one; one that has a deadline keeps it. The shell writes the snapshot with these deadlines **before** it accepts connections. If that write fails, the broker logs it and starts with an empty store, so a failing disk cannot renew the window.
- **A4. Re-attach.** When a client subscribes a route and all four parts of an owner key match a pending entry, add the pending aliases to that route, in their original order, subject to A5. Each alias added this way is marked **restored**. The claimed entry is live again and its deadline is cleared, so a later restart starts a new window.
- **A5. No stealing.** An alias is re-attached only if its name is still free. If another client has registered it in the meantime, skip it and log. Re-attached aliases are subject to section 6. The exact topic `_RTROUTED.ADVISORY` is the exception: C never treats it as a duplicate (rbus src/rtmessage/rtRoutingTree.c:567-579), and each registration produces a delivery. So every recorded occurrence is restored, and a successful removal drops all of that owner's occurrences.
- **A6. Expire.** A pending entry not claimed by its deadline (10 minutes after the first restart that made it pending, DD-3) is dropped. The snapshot stores the deadline on the machine's boot clock, so further restarts do not extend it. The core's event time has its own origin, so the shell converts each stored deadline to it. The core checks the deadline before matching a subscription, and otherwise drops expired entries on the next event. No tick event is needed.
- **A7. Accept the owner's own re-registration.** A client may register its elements again after reconnecting; `rbus-rs` does (rbus-rs crates/rbus/src/conn.rs:448-470). C answers a second add of a name with "duplicate entry" (1001) even from the same route (rbus src/rtmessage/rtRoutingTree.c:567), and `rbus-rs` then gives the element up (conn.rs:439-442). So: an add of a **restored** alias, in its **original spelling**, by the route that holds it returns success, changes nothing, and clears the mark. A different spelling that reaches the same node is not a replay and keeps C's answer, as does every other duplicate. Advisory registrations are never suppressed this way. This is a **new divergence**.
- **A8. Same boot only.** The snapshot carries the machine's boot id. The shell discards a snapshot from another boot (or with no id), because inbox names, route ids and process ids repeat across boots.
- **A9. Lifetime.** Recoverable entries are separate from live routes. A client that closes for any reason **other than the broker stopping** loses its entries, as it loses its aliases in C. A close because the broker is stopping removes the live routes but keeps the entries.

### 5.3 Why this works with unchanged C clients

- The inbox name embeds the process id, and the owner key adds the process start time, so a new client that reuses a process id does not match.
- A client that only lost its broker keeps its inbox and its route ids. Its inbox listener has a fixed route id and is added when the connection is created, so it takes the first listener slot (rbus src/rtmessage/rtConnection.c:702); other listeners take ids from a per-process counter that starts at 10000 and is never reset (rtConnection.c:247-251). On reconnect the client replays every listener in slot order, each with its original id (rtConnection.c:423-455), so the inbox arrives first and the owner key is complete when the component route arrives. Slot order is not registration order once a listener has been removed and its slot reused, but the inbox is never removed.
- A connect advisory is sent again for the replayed inbox, so subscribers to advisories learn the client is back.

### 5.4 Risks and limits

- **R-A.** The reconnect replay order and ids were read from the C client, not run. The container interop test (milestone M5) must restart only the broker, with a C provider left running.
- **R-B.** A client that dropped a provider while the broker was away cannot say so: `rbus-rs` removes the name locally and sends nothing (rbus-rs crates/rbus/src/conn.rs:391-397). The broker restores the name and, once the route has claimed it, keeps it until the client leaves, which can block another provider. The wire protocol cannot tell this from a C client, which never re-adds. Proposed fix in `rbus-rs`: after reconnecting, send a removal for names dropped while disconnected.
- **R-C.** Two providers may register the same alias in the gap. A5 resolves it (first to register wins), and logs.
- **R-D.** The snapshot reveals data model names to a local reader. Mode 0600 and an owner check on load limit that to the broker's user; part 3 sets the exact checks.
- **R-E.** TCP peers have no process identity. A second process on the same host with the same inbox name and route id, subscribing before the deadline, inherits the aliases; A7 still lets it register the same names.

## 6. Reserved namespace (DD-2)

- **N1.** The broker rejects any attempt by a client to register, alias or re-attach:
  - any expression whose **first token** is `_RTROUTED`, **except** the exact expression `_RTROUTED.ADVISORY`;
  - for `_registered_components`, `_enumerate_elements` and `_trace_origin_object`: an expression that would occupy that node or redirect its lookup. That covers the name itself in any spelling that tokenises to it, such as `_registered_components.`, and a child in braces, such as `_registered_components.{i}` (rbus src/rtmessage/rtRoutingTree.c:78-86, 147-178, 654-678). Ordinary children, such as `_registered_components.status`, stay allowed.
- **N2.** The rejection is a SUBSCRIBE reply with an error code that part 3 chooses. A SUBSCRIBE that expects no reply is dropped and logged.
- **N3.** Everything else behaves as in C: several clients may register the same **route** and all receive its frames; only an **alias** is refused when the name is taken (rbus src/rtmessage/rtrouted.c:434, 480).

**Why this scope.** It closes the takeover that breaks the broker itself (a client appending itself to
the SUBSCRIBE topic's route list, G3). No client in the repository and none of the recorded fixtures
registers a reserved name. Names that deployments or operators supply at run time are unconfirmed.

**Not done.** Binding names to credentials (C clients carry no identity beyond the socket, and it would
break shared routes that deployments may rely on).

## 7. Disposition of every observed gap (proposed)

Key: **Fix** = the Rust broker behaves better than C and part 3 records a divergence. **Keep** = same as
C. **Client** = belongs to the client library, not the broker. **Out** = outside the broker.

| Gap | Disposition | Policy |
| --- | --- | --- |
| G1 element routes lost on restart | **Fix** (DD-1) | Section 5. |
| G2 crashed-subscriber cleanup not wired | **Client** | The broker already sends the disconnect advisory, and the new client library acts on it (`05-client-lld.md` 5.5). The earlier `rbus-rs` client did too (rbus-rs crates/rbus/src/provider/engine/subs.rs:553-564). A C client cannot be changed here. |
| G3 no ownership check | **Fix, narrowly** (DD-2) | Section 6. |
| G4 no write queue | **Fix** | T2, T3. |
| G5 no signal handling | **Fix** | T7, P4. |
| G6 no idle detection | **Keep** | No idle timeout. Optional TCP keepalive is open item 5. |
| G7 listener bind failure ignored | **Fix** | P3. In C a failed bind can add a null listener that is later dereferenced. |
| G8 one global session | **Out** | A separate provider. |
| G9 diag and HELLO have no reply | **Keep** | Diag stays reply-free. The shipped heartbeat unit sends a probe and exits without reading anything, so it cannot show that the broker is making progress; a real health check is deferred (open item 3). `HELLO` is not implemented (H4). |
| G10 two of four discovery replies lack `result` | **Keep** | Clients depend on the shapes (UC-30 to UC-33). |
| G11 subscription cache in `/tmp` | **Client** | Provider side. P7 keeps the marker directory it relies on. |
| G12 value-change period docs disagree | **Out** | Provider side; part 3 documents the real 2 s for client authors. |
| G13 flags contradict help; client limit unenforced; listener array overflow | **Fix** | P2. Keep the flag names that exist; no fixed-size listener array; an explicit, configurable client limit with a high default. |
| G14 empty payload not dispatched | **Fix** (D1) | D4. |
| G15 repeated advisory entry left behind | **Fix** (D15) | R2. |
| G16 recycled list walk | **Fix** (D16) | D3. |
| G17 truncated body completed from a stale buffer | **Fix** (D17) | Each frame is read from its own payload only. |
| G18 `rbusMessage` header is private | **Keep** | The routing is used by the public raw-data events (rbus src/rbus/rbus.c:5250-5256), so it is part of the contract. The broker routes any topic and payload. |
| G19 `*` in listener expressions | **Keep** | The oracle tests cover `*` under table nodes, not a literal `A.*.C` listener; part 3 adds that case. |

## 8. Cross-cutting design rules

### 8.1 Compatibility rule

A behaviour a deployed client can observe is kept unless part 3 lists it as a divergence with a
reason. The test of "can observe" is the programs in part 1 section 11.5 plus the recorded fixtures.
DD-1, DD-2 and A7 are new divergences: each needs a plan section 6 row, a README note and a test.

### 8.2 Room for later

- **Encryption (UC-39).** The transport is the only component that sees raw bytes. A cipher would sit between the socket and the frame codec there; the core would not change.
- **Authentication.** Peer identity already reaches the core with `Connected`. A later policy can use it without a new interface.

### 8.3 Observability

The core emits log effects, with the throttle of the C broker's duplicate-registration warning. Part 3
lists the log lines that tools or tests match on, if any. Metrics are not in scope for v1.

## 9. Impact on the existing M2 code (high level)

This is a pointer for part 4, not a work plan. Part 3 decides each item.

- **Keep as is:** the `Core` interface, the routing tree and its handles, state ordering, dispatch, the SUBSCRIBE handler's result codes (one exception, A7), advisories, replay tests.
- **Add:** the alias store with restore, persist and lifetime rules (section 5); the reserved-namespace check in the SUBSCRIBE handler (section 6); peer identity on `Connected`.
- **Tests that change:** dispatch tests that register the SUBSCRIBE topic on purpose (`crates/broker-core/src/dispatch.rs`) will expect a rejection under DD-2; keep separate coverage of safe list walking.
- **Candidates to simplify, pending part 3's ledger:** the cJSON-compatible request reader; the C-sized storage in the duplicate-warning throttle; the `as u32` casts that copy C's conversions.

## 10. Open items

1. **The error code** for a rejected reserved name (N2). Part 3.
2. **The snapshot path.** Proposed: a path under `/tmp`.
3. **A real health check** (G9): what a supervisor could observe without a wire change. Deferred.
4. **Which C flags** (G13) deployments actually pass. Needs the units and config of the target platforms.
5. **TCP keepalive** (G6): include in v1, or later?
6. **The proposals in this document** that the owner has not yet confirmed (everything not listed in section 0.1).
