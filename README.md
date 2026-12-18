# rbus-broker-rs

A Rust reimplementation of `rtrouted`, the message broker of
[RDK's rbus](https://github.com/rdkcentral/rbus), intended as a drop-in
replacement that existing C and Rust rbus clients use unchanged.

**Status:** in development. The routing tree and the broker core are
implemented: registration, forwarding and the undeliverable bounce reproduce
recorded `rtrouted` traffic byte for byte, and advisories are tested against
C's rules and its cJSON output. There is no network transport yet, so the broker
does not run. The design and port plan is in
[`docs/PLAN.html`](docs/PLAN.html). Download it or open it locally; GitHub
shows HTML files as source.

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
- **D17.** A request body is read from that frame's payload only. C can complete
  a truncated body with bytes left in its read buffer by an earlier frame.

Frames the broker originates itself (replies and advisories) always use the 32-byte untimed
header; timed clients still decode them because timestamp presence is derived from
`header_length`.

Request bodies are read the way cJSON 1.7.19 reads them, including bodies that
are not UTF-8, so the former D13 no longer applies.
