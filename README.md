# rbus-broker-rs

A Rust reimplementation of `rtrouted`, the message broker of
[RDK's rbus](https://github.com/rdkcentral/rbus), intended as a drop-in
replacement that existing C and Rust rbus clients use unchanged.

**Status:** in development. `rtrouted-rs` now runs and listens on Unix (default
`unix:///tmp/rtrouted`) and TCP sockets. Registration, forwarding and the
undeliverable bounce reproduce recorded `rtrouted` traffic byte for byte, and
advisories are tested against C's rules and its cJSON output. An rbus-rs
(`rbus` 0.0.2) provider and consumer can get, set, call a method and subscribe
to value changes through it. The four discovery queries are answered. Not done yet: the config file,
diagnostics, the traffic monitor, alias persistence and restore, reserved names,
and interop testing against the C library. It is not ready to replace
`rtrouted`. The design and port plan is in
[`docs/PLAN.html`](docs/PLAN.html). Download it or open it locally; GitHub
shows HTML files as source.

**Running:** `cargo run -p rbus-broker -- --help` lists the options.

rbus-broker-rs is an independent reimplementation. The C sources of
rdkcentral/rbus serve as the protocol reference; no rbus code is copied.

## Differences from rtrouted

The deliberate ones are listed in section 6 of the plan. Implemented so far:

- **D1.** A frame with an empty payload is dispatched like any other. C never
  dispatches it.
- **D15.** Removing a route removes every entry it has in the routing tree. C can
  leave a repeated `_RTROUTED.ADVISORY` entry behind.
- **D16.** If a client registers the broker's own `_RTROUTED.INBOX.SUBSCRIBE`
  topic and a SUBSCRIBE request then removes the next route in the list being
  delivered to, delivery stops after at most that route. C may instead follow
  recycled list items to routes no longer on the list, or read freed memory.
  Where C's walk stays on the live list, it is reproduced.
- **D6.** `-r` means the traffic monitor (not implemented yet, so it only warns).
  No `>` route is added. With `-r`, C lists `>` among the registered components and
  answers `{"count":0}` when asked to enumerate it, even if a client owns `>`.
- **D17.** A request body is read from that frame's payload only. C can complete
  a truncated body with bytes left in its read buffer by an earlier frame.
- **D27.** A `_trace_origin_object` reply over 16 MiB is replaced by
  `{"result":1}`. C builds it whatever its size.

Frames the broker originates itself (replies and advisories) always use the 32-byte untimed
header; timed clients still decode them because timestamp presence is derived from
`header_length`.

Differences in the transport (`rbus-transport`):

- **D2, D3, D12, D14.** A bad header, an oversized payload or a header length that
  does not match its topics disconnects the client. C resynchronizes or grows its buffer.
- **D4, D24.** Each client has a bounded write queue; a full one disconnects it.
  Queued frames are flushed for up to 1 s at close and lost after that.
- **D5, D22.** Listen backlog 128. The client limit is configurable (default 1024).
- **D8, D10, D11.** A failed write disconnects the destination; binds do not stall
  the broker; a dead socket file is removed.
- **D23.** A clean stop drops frames not yet dispatched and removes socket files.
- **D25.** After a failed `accept` the listener waits 100 ms.

Request bodies are read the way cJSON 1.7.19 reads them, including bodies that
are not UTF-8, so the former D13 no longer applies.

Differences in the program (`rtrouted-rs`):

- **D21.** If every listener request fails, or none is bound within 180 s, the
  broker logs the cause and exits 2. C keeps running with no listener bound.
- **D26.** A socket value that is not UTF-8 is refused with a message and exit 1;
  C binds the bytes given. Listener URIs are text.
