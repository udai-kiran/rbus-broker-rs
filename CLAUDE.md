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
  Handlers are pure: `(state, event) -> actions`. Only the shell crate performs
  actions.
- **State has one owner.** All routing state lives in one struct, behind a narrow
  API, owned by one core task. No globals, no statics with mutable state, no
  locks around routing state.
- **No head-of-line blocking.** Never write to a client socket from the core
  task, and never make the core task wait for queue space. Each client has its
  own bounded write queue; the core enqueues without waiting, and a client whose
  queue is full is disconnected.
- **Reuse rbus-wire** (crates.io) for framing and control messages; don't
  re-derive the codec. Broker-only encodings (cJSON-compatible replies with
  duplicate keys) live in `rbus-broker-core::reply`.
- `../rbus-rs` is a read-only reference. Never edit it.

## Testing

- Every rule in the plan's section 5 has a unit test, named after the rule
  (`s5_3_table_curly_matches_alias`).
- The routing tree has a model-based property test against a naive reference
  model.
- **Replay conformance:** recorded `rtrouted` traffic (rbus-wire fixtures) is
  replayed into the core. For each connection, the complete sequence of frames
  the broker emits (its own replies and forwarded frames) must equal the
  recorded `from_broker` sequence byte for byte, including count and order.
- Hostile input (truncated frames, huge lengths, bad JSON, over-long topics)
  must never panic.
- Coverage gate: 90 % lines on `rbus-broker-core`. It is enforced in CI
  (`cargo llvm-cov -p rbus-broker-core --fail-under-lines 90`) from the change
  that adds the crate's first code (M1).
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

The crates are planned (milestone M0) and don't exist yet.

- `crates/broker-core` (package `rbus-broker-core`): routing tree, state,
  handler table, actions. Sans-I/O.
- `crates/rtrouted-rs` (package `rbus-broker`): tokio shell, listeners, CLI,
  config, pid lock, traffic monitor. Binary `rtrouted-rs`.
- `docs/PLAN.html`: design, port specification, divergences, milestones.
- `.claude/`, `.opencode/`: worker harness. Only `agents/` and `bin/` are
  tracked.

License: Apache-2.0 (`LICENSE`, `NOTICE`).
