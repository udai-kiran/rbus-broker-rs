# rbus-broker-rs

A Rust reimplementation of `rtrouted`, the RBUS message broker. It must be a
drop-in replacement: existing C and Rust rbus clients connect to it unchanged.
The design and port plan is `docs/PLAN.html`; read it before changing behaviour.

## Rules that must never break

- **No `unsafe`, no C.** Every crate root has `#![forbid(unsafe_code)]`. No FFI,
  no `-sys` crates, no `cc`/`bindgen`/`cmake`/`pkg-config` build dependencies,
  no direct `libc`. Before adding a dependency, check that it is pure Rust (no
  `links` key, no `build.rs` that compiles C). Safe syscall wrappers that are
  pure Rust (`rustix`) are allowed when std and tokio can't do the job.
- **Independent reimplementation.** The reference is rdkcentral/rbus in
  `../rbus`, pinned at `4d7b2fd` (v2.14.0-16). Read it with
  `git -C ../rbus show 4d7b2fd:<path>`. Never copy rbus code into this repo;
  reimplement it. Where a behaviour is ported, cite the source as
  `rbus <path>:<line>` in a comment.
- **Wire compatibility first.** The behaviour a client can observe (frames,
  reply bytes, route semantics, error codes) must match the C broker, except for
  what the plan excludes from v1 (section 1, e.g. SPAKE2: the `spake2plus`
  config key is accepted and ignored with a warning) and the deliberate
  divergences (section 6). A new divergence needs a row in that table, a README
  note and a test that asserts it.
- **`rbus-broker-core` does no I/O.** No tokio, no sockets, no files, no clocks.
  Handlers are pure: `(state, event) -> actions`. The broker is reached only
  through the `Core` trait (`rbus-broker-core::api`, plan section 3.3).
- **`rbus-transport` has no broker logic.** It owns sockets, tasks and queues,
  and is generic over `rbus_transport_api::Handler`. It names nothing from
  `rbus-broker-core`. Routing, replies and advisories never appear in it.
- **One synchronous callback.** The transport calls `Handler::handle` from one task
  only, in arrival order. `handle` never blocks or awaits. Don't add per-socket
  callbacks or async callbacks.
- **State has one owner.** All routing state lives in one struct, behind a narrow
  API, owned by the core. No globals, no statics with mutable state, no locks
  around routing state.
- **No head-of-line blocking.** Never write to a client socket from the core
  task, and never make it wait for queue space. Each client has its own bounded
  write queue; the transport enqueues without waiting, and a client whose queue
  is full is disconnected.
- **One `Connected`, one `Closed`.** Every admitted connection produces exactly
  one of each, in that order, however it ends. A stream refused at the client
  limit, or still unregistered at stop, is never admitted. The core cleans up routes and sends the
  disconnect advisory only on `Closed`.
- **Reuse rbus-wire** (`crates/rbus-wire`, taken from rbus-rs; see `NOTICE`) for
  framing and control messages; don't re-derive the codec. Broker-only encodings
  (cJSON-compatible replies with duplicate keys) live in
  `rbus-broker-core::reply`.
- Never edit `../rbus-rs` as part of a change here.

## Testing

- Every rule in the plan's section 5 has a unit test in the crate that owns it
  (plan section 7.1), named after the rule (`s5_3_table_curly_matches_alias`).
- The routing tree has a model-based property test against a naive reference
  model.
- **Replay conformance:** recorded `rtrouted` traffic (rbus-wire fixtures) is
  replayed into the core, with `Connected` synthesized before each
  connection's first frame and `Closed` only where a per-fixture sidecar says
  the client has gone. For each connection, the complete sequence of
  frames the broker emits (its own replies and forwarded frames) must equal the
  recorded `from_broker` sequence byte for byte, including count and order. The
  only exception: in `*_rt.jsonl` fixtures, the timestamps the C broker stamped
  on that hop are masked. See the plan, section 7.3.
- Hostile input (truncated frames, huge lengths, bad JSON, over-long topics)
  must never panic.
- **The transport is tested with stub cores** (an echo core, a core that sends
  to a client that never reads, and so on) over real sockets, never with the
  real broker. See the plan, section 7.5.
- Coverage gate: 90 % lines on `rbus-broker-core`, `rbus-transport-api` and
  `rbus-transport`, each enforced in CI (`cargo llvm-cov -p <crate> --fail-under-lines 90`) from the
  milestone that gives the crate code: M1 for core, M3a for the transport.
- Never weaken or delete a test to make CI pass. If a test is wrong, say why.

## Commands

```sh
cargo build --workspace
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all
```

Interop tests need Linux, a container engine and the C rbus build. They run
from a container (added in milestone M5). Container commands are run by a
human, not by workers.

## Workflow

- Work is split into small briefs run by `.claude/bin/codex-worker` and
  `.claude/bin/opencode-worker`. A change is always verified on the **other**
  engine from the one that wrote it (Codex-written code is verified by
  OpenCode, and the reverse); a fresh session on the same engine doesn't count.
  `.claude/bin/codex-reviewer` gives a read-only review of the complete diff
  before it ships.
- Worker reports go to `tasks/<task>/implementation-N.md` and
  `tasks/<task>/verify-N.md`.
- Workers never stage, commit or push. Git is done by the lead, one step at a
  time: stage named files only (never `git add -A` or `.`), check the staged
  list, commit, check, push.
- Never commit to `main` directly; use a branch and a pull request. CI must be
  green before merging.

## Layout

The crate layout is being changed as `docs/design/06-architecture.md` says; this
list shows what is in the tree now.

- `crates/rbus-wire`: wire codecs (framing, msgpack payloads, control
  messages) and recorded traffic fixtures. No I/O.
- `crates/transport-api` (package `rbus-transport-api`): the `Handler` trait with
  `Event` / `Action`, and the peer and client types. No tokio, no I/O.
- `crates/broker-core` (package `rbus-broker-core`): routing tree, state,
  handler table, and `api`, which re-exports the interface (`Handler` as `Core`)
  and defines `Effect`. Sans-I/O.
- `crates/transport` (package `rbus-transport`): tokio transport. Listeners,
  reader/writer tasks, the core task, queue policy, effect sink; Unix, TCP and
  in-process `mem` stream kinds.
- `crates/rtrouted-rs` (package `rbus-broker`): a library (`RouterApp`, `serve`,
  logger) plus the thin `rtrouted-rs` binary. CLI, pid lock, marker directory,
  logging and wiring; config file and traffic-monitor file come later.
- `docs/PLAN.html`: design, port specification, divergences, milestones.
- `.claude/`, `.opencode/`: worker harness. Only `agents/` and `bin/` are
  tracked.

License: Apache-2.0 (`LICENSE`, `NOTICE`).
