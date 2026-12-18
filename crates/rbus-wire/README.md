# rbus-wire

Codecs for the wire protocol of RDK's RBUS broker, `rtrouted`: message framing, msgpack payloads, value records, events and the broker's JSON control messages.

It does no I/O and needs no async runtime. It turns bytes into typed frames and back, and every C wire quirk lives here. Decoders take configurable `Limits`, so a hostile peer can't exhaust memory or the stack.

Originally part of [rbus-rs](https://github.com/PrintPractical/rbus-rs) by Chris Buchter and
contributors; now maintained in this workspace (see the repository's `NOTICE`). Licensed under
Apache-2.0.
This README was modified from the rbus-rs original. The recorded traffic in `tests/fixtures` was
made with `scripts/interop.sh record` in rbus-rs, which is not part of this repository.
