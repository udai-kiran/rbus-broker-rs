# rbus: wire and behaviour contract

Status: **draft 3**. Two external review rounds were run, which is the limit; the changes made for
the second round have not been reviewed.
Part 3 of the design-first work. It comes after the use cases (`01-use-cases.md`) and the component
design (`02-component-design.md`), and it settles what the low-level designs (`04-broker-lld.md`,
`05-client-lld.md`) left to it.

Audience: agents and engineers. `03-contract.html` is generated from this file; edit only this file.

## 1. What "unchanged" means

DD-0: the Rust broker and client work with **unchanged C programs**. **Owner's rule: when in doubt,
keep the C behaviour.**

A behaviour is part of the contract when a deployed program can observe it: bytes on the socket, reply
codes, ordering, timing a program depends on, and the files another program reads.

Where sources disagree, the higher one wins:

1. The C sources, rdkcentral/rbus at `4d7b2fd` (cited as `rbus <path>:<line>`).
2. Recorded traffic from the C programs (the `rbus-wire` fixtures).
3. The `rbus-wire` codec, for byte layouts. It is `crates/rbus-wire`.
4. `docs/PLAN.html` section 5, for broker behaviour.
5. This document.

Byte layouts that the codec encodes, and broker behaviour that PLAN section 5 specifies, are named
here and not repeated. Where the codec is **more tolerant or different than C**, this document says
what C does and C wins.

"Must" below binds both Rust components unless one is named.

## 2. Transport and framing

| Item | Contract |
| --- | --- |
| Sockets | Stream sockets: `unix://` (default `/tmp/rtrouted`) and `tcp://`. |
| Header | Marker `0xAAAA`, version 2, big-endian. Fixed part of 32 bytes, or 72 with five timestamps (`rbus-wire` `frame.rs`). |
| Header topics | Length-prefixed, at most 255 bytes, not necessarily UTF-8. C reads them as C strings, so a NUL ends one. |
| Flags | Request `0x01`, Response `0x02`, Undeliverable `0x04`, Tainted `0x08`, RawBinary `0x10`, Encrypted `0x20`. |
| `seq` | Chosen by the sender of a request; a response repeats it. |
| `control_data` | On delivery, the broker sets it to the receiver's route id. Receivers dispatch by it, not by topic. |
| Route ids | Inbox 1, advisory listener 2, component routes from 10000, kept across reconnects. |
| Empty payload | `rtrouted-rs` forwards it like any other (D1). A client must **never send one**: the C broker stalls that connection. |
| Bad frame | The broker disconnects the sender (D2, D12, D14). A client drops the connection and reconnects. |
| Encryption | Not supported (UC-39). |

Every message a C program sends has these headers (rbus src/rtmessage/rtConnection.c:877, 983,
1009, 1047-1051, 1089):

| Message | Flags | Topic | `reply_topic` |
| --- | --- | --- | --- |
| Data-model request | `0x11` | destination name | sender's inbox |
| Data-model response | `0x12` | the request's `reply_topic` | the request's topic |
| Event | `0x10` | listener's inbox | provider's component name |
| Raw publish | `0x10`; `0x11` when receipt is confirmed | the topic | empty; sender's when confirmed |
| Route add or remove, discovery (JSON) | no RawBinary; Request when a reply is wanted | broker topic | sender's inbox; empty when no reply is wanted |

## 3. The message envelope

A data-model payload is a msgpack sequence: a positional **body** followed by a **meta section**
(`rbus-wire` `message.rs`).

| Message | Meta section |
| --- | --- |
| Request | method name, `traceparent`, `tracestate` |
| Response | `METHOD_RESPONSE`, empty, empty |
| Event | event name, provider component name, 1, `traceparent`, `tracestate` |

What a receiver requires, which is stricter than the codec:

- **A request** must carry all three strings. A C provider answers one without them with status 9 and
  runs no handler (rbus src/core/rbuscore.c:1134-1150). A Rust provider does the same.
- **An event** must carry all five fields, or it is dropped (rbus src/core/rbuscore.c:1449-1466).
- **A response** reader checks the method name only.
- **Strings** need at least one encoded byte and a NUL (rbus src/core/rbuscore_message.c:181-207).
  An **empty string is valid** and common: absent trace fields, unnamed objects, a missing row alias.
  A field that is present but empty satisfies the rules above; a missing one does not.
- **String bytes are preserved.** C does not require UTF-8, and rollback sends old values back. The
  codec currently replaces invalid UTF-8 (`crates/rbus-wire` `value.rs`, `msgpack.rs`); it must keep
  the bytes of string values and names before the data-model layer is built (05 section 10).
- **Trace context propagates.** A handler runs with the trace fields of its request, and requests and
  events it sends carry them. The Rust client library must do the same and let a program set them.
- Legacy CCSP events end the meta section with 0 instead of 1 and may omit trace fields; a Rust
  consumer accepts what a C consumer accepts.

## 4. Operations

Body layouts are the `rbus-wire` `body.rs` types named here. A provider dispatches on the method name
(rbus src/rbus/rbus.c:2795-2868).

| Method | Sent to | Request | Response |
| --- | --- | --- | --- |
| `METHOD_GETPARAMETERVALUES` | see 4.1 | `GetRequest` | `GetResponse` |
| `METHOD_SETPARAMETERVALUES` | first element name of the owner's group | `SetRequest` | `SetResponse` |
| `METHOD_COMMIT` | element name | session id, component, 1, `commit` string (rbus src/rbus/rbus.c:4004-4016) | status, success from an rbus provider |
| `METHOD_GETPARAMETERNAMES` | see 4.1 | `NamesRequest` | `ElementNamesResponse` or `RowNamesResponse` |
| `METHOD_ADDTBLROW` | table name ending `.` | `AddRowRequest` | `AddRowResponse` |
| `METHOD_DELETETBLROW` | row name | `DeleteRowRequest` | `StatusResponse` |
| `METHOD_RPC` | method name | `RpcRequest` | `RpcResponse` |
| `METHOD_SUBSCRIBE`, `METHOD_UNSUBSCRIBE` | event name | `SubscribeRequest` | `SubscribeResponse` (section 7) |
| `METHOD_GETPARAMETERATTRIBUTES` | element | CCSP | status success, nothing else |

A method a provider does not handle, including `METHOD_SETPARAMETERATTRIBUTES` and the two
direct-connection names, is answered with the number 9 (rbus src/core/rbuscore.c:2349-2365). A frame
without the Request flag gets no answer.

### 4.1 Get and names

- A get of one element goes to the element name. The consumer requires the reply to repeat the
  requested spelling exactly, so a provider answers with the name as asked, including an alias form
  (rbus src/rbus/rbus.c:3423-3445).
- Several elements are grouped by owner; each group goes to its first name.
- A partial or wildcard query is the only name in its request. It goes to each destination discovery
  returns; if a wildcard query finds none, to the owner found by name. Partial success returns what
  arrived; a malformed reply discards everything (rbus src/rbus/rbus.c:3583-3775).
- Expansion leaves out `{i}` row templates, and a table with its own get handler is answered by that
  handler.
- Element information is asked of each discovered component; row names are asked of the table. Depth
  beyond 16 in either sign is refused by the consumer (rbus src/rbus/rbus.c:4742-4745).
- The requesting-component field does not reliably name the caller: a C multi-get puts the
  destination's name there.

### 4.2 Set

| Case | Reply |
| --- | --- |
| Success | status 0, a property count and that many old values (the count is sent even when 0) |
| Setter fails | the status and the failed name; earlier properties are restored if `rollback` |
| No setter | not writable, with the failed name; C does **not** restore earlier properties here |
| No such element | element missing, with the failed name; no restore |
| Count below 1 | invalid input, with the component name |
| Component, property or `commit` unreadable | the status alone, with no name |

- `commit` is true only when the string **begins** with `TRUE`, ignoring case. A request without it is
  **not** committing: C reads the next string, which is the method name
  (rbus src/rbus/rbus.c:1501-1556). The codec's default and whole-string compare must not be used.
- The setter's `commit` option is set only on the last property of a committing request.
- Restoring walks the saved values **in their original order** and calls each setter with the options
  of the failed call, its `commit` included (rbus src/rbus/rbus.c:1596-1620).
- A consumer compensates earlier components only after a **reply** that reports failure, not after a
  transport error (rbus src/rbus/rbus.c:4242-4305). A failed reply ends the whole set; a transport
  error records it and **continues with the next group**.

### 4.3 Methods

- A reply carries the status and the output object, on failure too. Consumers require the object.
- A handler that fails without setting `error_code` gets `error_code` and `error_string` added; its own
  values are kept (rbus src/rbus/rbus.c:2557-2576). A deferred reply adds them only when there is no
  output object at all (rbus src/rbus/rbus.c:6124-6135).
- An unknown method name is "element missing"; an element with no handler is "invalid operation"; both
  with those two fields.
- Method names are not required to end `()`. The session manager's are `req_new_s`, `get_curr_s` and
  `end_of_s` (rbus src/session_manager/rbus_session_mgr.h:22-26), and its event is
  `currentSessionIDSignal`. Session values are signed 32-bit integers.

### 4.4 Tables and legacy callers

A CCSP caller may omit the alias of add-row and the row/element mode of names (meaning elements).

## 5. Status codes

Replies between components carry `rbusError_t` numbers:

| Codes | Meaning |
| --- | --- |
| 0-4 | success, general error, invalid input, not initialised, out of resources |
| 5-8 | destination not found, not reachable, failed to respond, invalid response |
| 9-13 | invalid operation, event, handle; session exists; duplicate component name |
| 14-19 | duplicate element name, name missing, component missing, element missing, access denied, invalid context |
| 20-24 | timeout, asynchronous response, invalid method, no subscribers, subscription exists |
| 25-30 | invalid namespace, no direct connection, not writable, not readable, invalid parameter type, invalid value |

- The same number can mean different things by layer. The core's own codes (`rbusCoreError_t`), mapped
  by rbus src/rbus/rbus.c:139-215, are a different list. The 9 a provider's core writes for an
  unhandled method is read by the caller's operation reader in that reader's code set.
- **Legacy CCSP codes are read per operation, as C reads them.** A subscribe succeeds only on 0
  (rbus src/core/rbuscore.c:711-728). A method reply converts only codes above 100
  (rbus src/rbus/rbus.c:6002-6006). The codec's rule that 100 always means success must not be applied
  to these two.
- The broker's replies use the `rtError` numbers: 0 success, 1 failure, 3 invalid argument, **12
  invalid expression**, 1001 duplicate, 1003 protocol error.
- A request that comes back undeliverable is "destination not found" to the caller.

## 6. Names

- A registered expression is printable ASCII, under 128 bytes, at most 32 tokens (PLAN 5.2, 5.3).
  A stored name can be longer, because an instance number is replaced by `{i}`.
- The client library accepts names up to 255 bytes, as C does; the broker refuses to register 128 or
  more.
- Matching is token by token. `{i}` table nodes match an instance number, `[alias]` or `*` in a query.
  C's wider handling of names in braces is specified in PLAN 5.3 and kept.
- A registered `*` under no table does not match an ordinary name (G19); a `{i}` query can still
  reach it through the brace fallback.
- A name ending `.` is a partial path. `()` for methods and `!` for events are **conventions**.

## 7. Subscriptions and events

| Item | Contract |
| --- | --- |
| Identity | listener inbox, component id, event name, filter, interval, duration, raw flag. An unsubscribe repeats them. |
| Request | Sent to the event name. Options travel as a nested message and are echoed in every event. |
| Provider order | The subscribe hook runs first, then the duplicate check (rbus src/rbus/rbus.c:1097-1167). |
| Results | A table named without its trailing `.`: 10, before the hook. A repeat: 24. An unsubscribe that matches nothing: 2. |
| Ids | From 3. |
| Reply | status; if an initial value was asked for, a flag and, when set, the event; then the id. A refusal may also end with an id, which is ignored. |
| Consumer | A subscription already held locally: 24, synchronous or not. Only a 24 **from the provider** to a synchronous subscribe counts as success (rbus src/rbus/rbus.c:4962-5012, 5136-5160). |
| Unsubscribe | The raw listener is removed first. If the provider is not found, the subscription stays "dirty" and is unsubscribed when its next event arrives; after any other outcome it is removed. |
| Delivery | `reply_topic` = provider's component name. Meta carries the name **as subscribed**; the body the instance name. |
| Event kinds | 0 created, 1 deleted, 2 value changed, 3 general, 4 initial value, 5 interval, 6 duration complete. |

| Event | Body |
| --- | --- |
| Created; deleted | `rowName`, `instNum`, `alias`; `rowName` |
| Value change | `value`, `oldValue`, `by` (the component whose set made the change, as C attributes it) |
| Initial value, element | `initialValue` |
| Initial value, table | `numberOfEntries` and `path<instance>` for each row |
| Initial value, wildcard | named by the subscribed expression; `numberOfEntries` and the named properties |
| Interval, wildcard | the same shape; named by the subscribed expression |

- **Value change** is polled every 2 s (G12: the code, not the documentation). With a filter, it is
  sent only when the filter's result changes, with a boolean `filter`.
- **Interval** applies to auto-published properties and never to names ending `.`. A failed read sends
  nothing and does not count. With a duration, the firing after `duration / interval` successful ones
  is "duration complete", and both sides drop the subscription. So a duration below the interval
  completes at the first firing. Interval events carry the filter and do not test it.
- **Comparison.** Numbers compare by value across types, as `double`; any two different date-times
  compare equal. The codec's own comparison and filter matching do not do this, so they are not used.
- **Raw data** is for events only. Publishing for a missing element gives 17, with no subscriptions
  23. The payload goes once to `rawdata.<event name>`. The consumer's
  listener uses the subscription id as its route id in C. Because the broker limits a registered name
  to 127 bytes, an event name over 119 cannot be received raw.
- **Consumer retry** on "destination not found": 1 s doubling to 60 s, within 10 minutes (UC-26).

**C's broken reply.** When the initial-value read fails, a C provider sends the id with no flag
(rbus src/rbus/rbus.c:2749-2790). A C consumer then reads the id as the flag
(rbus src/rbus/rbus.c:5105-5111). A Rust provider sends flag 0 and the id (difference C5). A Rust
consumer: when the status is 0, an initial value was asked for, and exactly one integer remains, that
integer is the id and there is no initial value. The codec's `decode_for` alone does not do this.

**Raw topics** (UC-40 to UC-42) do not use the envelope. When receipt is asked for, the receiver
answers one zero byte **before** running the application's handler, with a 2 s limit
(rbus src/rbus/rbus_message.c:58-99).

## 8. The broker's topics

PLAN sections 5.2 to 5.10 specify these and are part of this contract. Recorded traffic settles any
conflict inside PLAN.

| Topic | Use | PLAN |
| --- | --- | --- |
| `_RTROUTED.INBOX.SUBSCRIBE` | add, alias, remove a route | 5.2 |
| `_RTROUTED.ADVISORY` | connect and disconnect notices | 5.5 |
| `_registered_components`, `_RTROUTED.INBOX.QUERY`, `_enumerate_elements`, `_trace_origin_object` | discovery | 5.8 |
| `_RTROUTED.INBOX.DIAG` | diagnostics; never replies | 5.9 |

Points a client depends on:

- A request no route matches comes back **empty**, flagged Response and Undeliverable (UC-15).
- Bad input differs per topic (rbus src/rtmessage/rtrouted.c:984-1238):

| Topic | Unparsable JSON | Missing or unusable field |
| --- | --- | --- |
| `_registered_components` | answered; the payload is not read | answered |
| `_RTROUTED.INBOX.QUERY` | no reply | `result: 1` |
| `_enumerate_elements` | no reply | no reply |
| `_trace_origin_object` | PLAN 5.8 | `result: 1` |

- A traced name whose lookup finds nothing adds only a `count`. The `items` array appears at the first
  successful addition, so a miss followed by a hit gives `result, count, count, items`.
- `_enumerate_elements` uses the first route with exactly that expression.
- `_enumerate_elements` and `_registered_components` replies have no `result` (G10).
- A batched `_trace_origin_object` reply repeats the `count` key and cannot be split reliably.

### 8.1 What `rtrouted-rs` adds

- **Reserved names (N1, N2).** Registering a name under `_RTROUTED.` (other than
  `_RTROUTED.ADVISORY`) or one of the discovery topics, by the rules of 04 section 3.4, is refused with
  **1003**, which a C provider reports as an invalid namespace
  (rbus src/core/rbuscore.c:987-996, src/rbus/rbus.c:3215-3218). So no client can register
  `_RTROUTED.INBOX.HELLO`, and a HELLO always bounces.
- **Alias restore (A1-A9).** After a broker restart, a client that registers the same component route
  within 10 minutes gets its element aliases back, **provided** its inbox, expression, route id and
  peer identity match one owner only, the names are still free and unreserved, and the saved file was
  written and is from this boot.
- **Re-registration (A7).** The owner registering a restored alias again gets 0, not 1001.

## 9. Client behaviour that others can observe

| Item | Contract |
| --- | --- |
| Inbox | `rbus.<program>.INBOX.<pid>`. The last token is the pid: a C provider reads it. |
| Marker file | `/tmp/.rbus/<pid>_<component id>` from open to close. C providers drop cached subscribers without one. |
| Reconnect | The reader retries every 5 s and registers the listeners again. |
| Requests and a lost connection | **Re-sent only if the send itself failed**, with a new sequence number. A request already sent is never sent again: its caller waits for the reply and ends with an error, normally timeout (rbus src/rtmessage/rtConnection.c:1076-1102, 1176-1199). |
| Timeouts | get 15 s, set 15 s, multi-set 60 s, wildcard get 120 s, discovery 1 s, registration 6 s; the `/tmp/rbus_<program>_timeout_*` files override (05 section 5.3). |
| Provider queue | One handler at a time per process; a request arriving when more than 25 wait is dropped without a reply. |
| Process limits | 16 components; 128 listeners on the connection (rbus src/rbus/rbus_handle.h:46, src/rtmessage/rtConnection.c:65). |
| Rows | The provider assigns instance numbers; rows are not registered with the broker. |
| Sessions | One global session in the session manager (G8), used as it is. |

## 10. Files, processes and limits

| Item | Contract |
| --- | --- |
| `/tmp/rtrouted.pid` | Broker lock; a second broker exits 12; if the file cannot be opened the broker prints it and exits 0, as C does (rbus src/rtmessage/rtrouted.c:1940-1953). |
| `/tmp/.rbus/` | Created by the broker, mode 0755. |
| Unix socket | Mode 0666; removed on a clean stop. |
| `/etc/rtrouted.conf`, `/etc/rbus_client.conf`, `/nvram/rtrouted_traffic_monitor` | Read as C reads them. |
| `/nvram/rbus_disable` | Honoured only by C builds with `RBUS_SUPPORT_DISABLING`; the Rust client honours it. |
| `/tmp/rtrouted_traffic_monitor` | One record per forwarded frame, unless dropped under load (D9); format per PLAN 5.10. |
| `/tmp/rbus_subs_<component>` | **C's format and load test** (05 section 7). |
| `/tmp/rbus-broker.aliases` | New, private to `rtrouted-rs`: JSON version 1, mode 0600, owned by the broker's user, at most 32 MiB, valid within one boot (04 section 5.3). |
| Stop | On TERM, INT or the diag `shutdown` command: drain for at most 1 s, deliver one close per connection, save, remove files, exit 0. Frames not yet dispatched are not. |
| Listeners | A unix bind is tried once. TCP: the first listener and runtime ones are tried 18 times, 10 s apart; later startup listeners retry for ever. If **no** listener is bound after 180 s, or all have failed, **exit 2**. |

| Limit | Value | C |
| --- | --- | --- |
| Frame payload | 8 MiB | unbounded |
| Header | 582 bytes | read buffer size |
| Broker write queue per client | 256 frames or 16 MiB, but one frame always fits an empty queue; then the client is closed | writes block |
| Clients | 1024, configurable; over it, accept and close | descriptors below `FD_SETSIZE` |
| Decoder nesting and items (client) | 64 deep, 100 000 items | unbounded |
| TCP keepalive | none | none |

The queue and client numbers are **provisional**: they ship as defaults and may change after
measurement (broker milestone M8).

## 11. Differences from C

This is the whole list. Anything else that differs is a defect.

### 11.1 Broker

D1-D17 are in PLAN section 6, with their reasons (D13 is withdrawn). This part changes one and adds
D18-D23; each needs a PLAN row, a README note and a test before it is implemented.

| ID | C | `rtrouted-rs` | Why |
| --- | --- | --- | --- |
| D6 (changed) | `-r` adds a `>` route that only `_registered_components` shows | `-r` enables the traffic monitor **and** `_registered_components` lists `>` | keeps what is visible |
| D18 | element routes lost at restart | aliases persisted and restored | G1 |
| D19 | any name can be registered | reserved names refused | G3 |
| D20 | a repeated alias is a duplicate | accepted once for a restored alias | a provider re-registering |
| D21 | runs with no listener | exits 2 | G7 |
| D22 | the client limit is the descriptor range | a configurable limit, default 1024, same accept-and-close (D5's "no fd limit" needs rewording) | G13 |
| D23 | socket files left at stop; no signal handling; finishes its current pass at stop | clean stop on signals; frames not yet dispatched are dropped | G5 |

### 11.2 Client

| ID | C | Rust client | Why |
| --- | --- | --- | --- |
| C1 | a crashed subscriber is never removed | removed after the broker confirms twice that its inbox is gone | UC-25 (G2) |
| C2 | event callbacks queue with requests | events buffered per subscription; an overflow is reported to the reader | stream API |
| C3 | a handler crash ends the process | a panic fails that request | one bad request need not stop the provider |
| C4 | decoders are unbounded | limits of section 10 | hostile input |
| C5 | failed initial value: id without flag | flag 0, then id | C consumers misread C's reply |
| C6 | raw listener route id = subscription id | ids from its own counter | C's ids can collide across providers and turn a route into an alias; only the broker sees them |
| C7 | listener registrations are sent without asking a reply | every registration asks for one | a refused name is reported |
| C8 | reconnect restores listeners, not aliases | restores aliases too | G1 |
| C9 | ownership queries are batched | one name per request | batched replies cannot be split |
| C10 | `<program>` is used as is in the inbox | made safe for a name; `-<n>` for a second link | the pid stays last |

A raw-topic `add_alias` of `_RTROUTED.ADVISORY` is refused by the client; C has no call that does it.

## 12. Values the low-level designs marked [P3]

| Value | Settled |
| --- | --- |
| Reserved-name error code | 1003 |
| Snapshot path, format, size | section 10 |
| Write-queue and client limits | section 10, provisional |
| Exit code and time when nothing binds | 2; 180 s |
| `-r` and `>` | D6 (changed) |
| Dead-subscriber probe | 60 s after suspicion and 60 s later |

Also settled from part 2 section 9: the C-shaped request reader, warning throttle and integer
conversions **stay**, by the owner's rule. Log lines: the broker writes the messages PLAN 5.2 lists;
no program in part 1 section 11.5 was found to read them.

## 13. Acceptance tests

Existing coverage stays: the codec's fixtures and property tests (in `crates/rbus-wire`), the
PLAN section 5 rule tests, and replay of recorded traffic with `Connected` and `Closed` as `CLAUDE.md`
says and timestamps masked in `*_rt.jsonl` (PLAN 7.3). Codec round trips do not prove C behaviour
where C differs, so each row below has its own test.

| Test | Given | Expected |
| --- | --- | --- |
| `ct_header_flags` | each message of section 2 | flags and reply topic as the table |
| `ct_meta_missing` | request without trace fields; event without them | status 9, no handler; event dropped |
| `ct_trace_propagates` | handler calls another element | same trace fields on the outgoing request |
| `ct_commit_string` | absent, `true`, `TRUEX`, `FALSE` | false, true, true, false |
| `ct_set_failures` | each row of 4.2 after one successful write | the reply shown, and restored or not as shown |
| `ct_rpc_errors` | failing handler with and without its own `error_code`; deferred reply without output | as 4.3 |
| `ct_session_names` | Rust consumer against the C session manager | create and end work |
| `ct_get_exact_name` | get through an alias form | reply repeats the asked spelling |
| `ct_legacy_status` | subscribe reply 100; method reply 100 and 191 | failure; unconverted; timeout |
| `ct_subscribe_codes` | repeat subscribe; unmatched unsubscribe | 24; 2 |
| `ct_initial_unreadable` | C provider with a failing getter; Rust provider likewise | Rust consumer gets the id; C consumer gets the id from the Rust provider |
| `ct_interval_duration` | duration below the interval; a failing read | one "duration complete"; failed read not counted |
| `ct_no_resend` | counted method, connection cut after sending | counter 1, caller times out |
| `ct_resend_unsent` | send fails because the socket is closed | delivered once after reconnect |
| `ct_alias_long` | 127-byte alias stored longer, one stored past 512 bytes, plus another owner; restart | all but the over-long one recovered; it is logged |
| `ct_empty_strings` | empty trace fields, row alias and object name | accepted |
| `ct_string_bytes` | old value containing `0xff`, then a later failure | restored byte for byte |
| `ct_set_transport` | three groups, transport error in the second | third group still set; no compensation for it |
| `ct_set_last_fails` | committing set whose last setter fails | earlier values restored in order, `commit` true |
| `ct_discovery_bad_input` | each topic of section 8 with both kinds of bad input; trace with a miss first | as that table; `result, count, count, items` |
| `ct_literal_star` | listener `A.*.C`; a frame for `A.B.C` | not delivered |
| `ct_sub_cache` | cache written by C read by Rust, and the reverse | same subscriptions restored |
| `ct_restarts` (container) | provider restart; broker restart; C and Rust on both sides | subscriptions and elements answer again |
| one per D and C row | the case in section 11 | the Rust behaviour |

## 14. Open items

| Item | State |
| --- | --- |
| Second review, smaller notes to check while implementing: how long trace context lives and its 511-byte limit; the access bits of names; a deferred method reply with no output; the session signal being published for refused calls; the interval counter when publishing fails; the narrower C retry condition; the traffic-record byte format | not yet checked against the code |
| Direct mode | Out of scope: at `4d7b2fd` only the names `METHOD_OPENDIRECT_CONN` and `METHOD_CLOSEDIRECT_CONN` are defined (rbus src/core/rbuscore_types.h:77-78); nothing sends or handles them. |
| A health check for supervisors (G9) | deferred |
| Which `rtrouted` options deployments pass (G13) | needs the target platforms' units |
| Raw-topic use in deployments (part 1, question 7) | unknown; supported either way |
| Target build flags (`RBUS_SUPPORT_DISABLING`, `MSG_ROUNDTRIP_TIME`) | needs the target platforms' builds |
