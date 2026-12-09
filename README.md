# rbus-broker-rs

A Rust reimplementation of `rtrouted`, the message broker of
[RDK's rbus](https://github.com/rdkcentral/rbus), intended as a drop-in
replacement that existing C and Rust rbus clients use unchanged.

**Status:** planning. Nothing is implemented yet. The design and port plan is in
[`docs/PLAN.html`](docs/PLAN.html). Download it or open it locally; GitHub
shows HTML files as source.

rbus-broker-rs is an independent, clean-room reimplementation. The C sources of
rdkcentral/rbus serve as the protocol reference; no rbus code is copied.
