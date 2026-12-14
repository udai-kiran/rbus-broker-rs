# rbus-broker-rs

A Rust reimplementation of `rtrouted`, the message broker of
[RDK's rbus](https://github.com/rdkcentral/rbus), intended as a drop-in
replacement that existing C and Rust rbus clients use unchanged.

**Status:** in development. The routing tree is implemented; the broker does not
run yet. The design and port plan is in
[`docs/PLAN.html`](docs/PLAN.html). Download it or open it locally; GitHub
shows HTML files as source.

rbus-broker-rs is an independent reimplementation. The C sources of
rdkcentral/rbus serve as the protocol reference; no rbus code is copied.

## Differences from rtrouted

The deliberate ones are listed in section 6 of the plan. Implemented so far:

- **D15.** Removing a route removes every entry it has in the routing tree. C can
  leave a repeated `_RTROUTED.ADVISORY` entry behind.
