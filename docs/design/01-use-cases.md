# rbus use cases

Status: **draft 1** for review. Part 1 of the design-first work: use cases only. The component
design (part 2), the wire and behaviour contract (part 3) and the Rust component design (part 4)
follow from this document and are not written yet.

Audience: this file is for agents and engineers working on the Rust port. A rendered copy for
people is `01-use-cases.html`; it is generated from this file, so edit only this one.

## 0. How to read this document

### 0.1 Purpose

Describe what rbus is **for**: who uses it, what they do, what must happen, and what goes wrong. It
describes the system as observed at the reference version. It does **not** describe how the C code
is structured, and it does **not** decide what the Rust port keeps. Where the C system behaves
badly, the use case records it as an *observed gap* so part 2 and part 3 can decide.

### 0.2 Reference and evidence

- Reference: rdkcentral/rbus at commit `4d7b2fd` (v2.14.0-16), read from `../rbus`.
- Evidence is cited as `rbus <path>:<line>`, with `<path>` relative to the rbus repository root. In an **Evidence:** line the word `rbus` is written once, at the start, and applies to every path after it. All lines are at that commit.
- Facts were gathered by three read-only fact sweeps (public API, broker, lifecycle). The two
  findings that most change the design were re-read in the source by the author of this document
  (UC-08 and UC-25; marked **[checked]**). Everything else is cited but not independently re-read.
- Nothing here has been confirmed by running a C broker. Behaviour labelled "observed" means
  "the code says so".

### 0.3 Terms

| Term | Meaning |
| --- | --- |
| **Broker** | `rtrouted`, the daemon that routes frames between connected processes. |
| **Component** | A named logical bus connection opened with `rbus_open`. A process can hold up to 16. |
| **Provider** | A component that registers data elements and answers requests. |
| **Consumer** | A component that reads, writes, calls methods or subscribes. One component can be both. |
| **Element** | A named item in the data model: property, table, event (`Name!`) or method (`Name()`). |
| **Inbox** | A component's private reply topic, `rbus.<progname>.INBOX.<pid>`. |
| **Route** | A mapping in the broker from a topic expression to (client, client route id). |
| **Advisory** | A broker-originated notice on `_RTROUTED.ADVISORY` (client connected or disconnected). |
| **Layer** | rtmessage (frames, broker, connection), rbuscore (RPC, registration, events), rbus (data model API). See 0.4. |

### 0.4 The three layers

| Layer | Source | Owns |
| --- | --- | --- |
| rtmessage | `src/rtmessage/` | Frame format, the broker, the routing tree, the client connection (reader and callback threads, reconnect). |
| rbuscore | `src/core/` | Component registration, RPC envelope (get, set, rpc, subscribe), discovery calls, event fan-out to subscribers. |
| rbus | `src/rbus/` | The data-model API: typed values and properties, element tree, tables, subscriptions with filters, interval and value-change detection, sessions, timeouts. |

The broker belongs to the lowest layer but is shaped by what the two layers above send it. Each use
case below names the layer that owns each step, because part 2 needs that split.

### 0.5 Use case template

Every use case has: **Outcome** (what a client or operator can observe, stated without C internals;
this is the part part 2 designs against), **Actors**, **Trigger**, **Preconditions**, **Reference flow (C)**
(numbered; the owning layer in brackets; how the C code does it, kept so the port can be checked, not as a
requirement), **Failure paths**, **Postconditions**, **Broker's part** (what the broker does or does
not do), **Observed gaps** (where C falls short of the stated goal), and **Evidence**.

## 1. Actors and system context

| Actor | Role |
| --- | --- |
| Provider component | Registers elements and handlers; publishes events. |
| Consumer component | Gets, sets, calls methods, subscribes, discovers. |
| `rtrouted` | The broker. One per device, normally. |
| `rbus_session_mgr` | Standalone daemon that hands out a session id for coordinated sets. It is itself an rbus provider. |
| Operator or tool | `rbuscli`, `rtrouted_diag`, scripts. Uses the public API and the diag topic. |
| Raw-topic client | A process that sends and receives frames by topic with no data model: the `rbusMessage_*` pub/sub calls, or the `rtConnection_*` API directly (`rtsend`, `rtsub`, `sample_super`, the `sampleapps/rtmessage` programs, `utils/dataProvider`). It is the broker's most direct user. |
| Init system | Starts and monitors the broker and session manager (systemd units, or an rcS script). |
| Heartbeat monitor | A timer runs `rtrouted_diag heartbeat` and triggers a monitor unit on failure. |

```text
 +-----------+      +-----------+      +-------------+
 | consumer  |      | provider  |      | rbuscli etc |
 | process   |      | process   |      |             |
 +-----+-----+      +-----+-----+      +------+------+
       | unix or tcp      | unix or tcp       |
       +---------+--------+-------------------+
                 v
          +-------------+         +--------------------+
          |  rtrouted   |<--------+ rbus_session_mgr   |
          | route table |  (a provider like any other)  |
          +-------------+
   files: /tmp/rtrouted.pid  /tmp/.rbus/<pid>_<id>  /tmp/rbus_subs_<component>
          /tmp/rtrouted_traffic_monitor
```

The broker never talks to the data model. It routes frames by topic name. Everything about
elements, types, tables and events is a convention between the layers above it.

## 2. Use case catalogue

| Group | Use cases |
| --- | --- |
| A. Platform lifecycle | UC-01 start broker; UC-02 stop broker; UC-03 supervise broker |
| B. Connection | UC-04 open connection; UC-05 register elements; UC-06 unregister and close; UC-07 peer crashes; UC-08 broker restarts |
| C. Data access | UC-09 get one value; UC-10 get partial path or wildcard; UC-11 set values; UC-12 coordinated set (session); UC-13 call a method; UC-14 asynchronous method; UC-15 provider absent; UC-16 provider slow |
| D. Tables | UC-17 add a row; UC-18 remove a row; UC-19 provider-owned rows |
| E. Events | UC-20 general event; UC-21 value-change; UC-22 filtered subscription; UC-23 interval and duration; UC-24 provider restart restores subscriptions; UC-25 subscriber crashes; UC-26 asynchronous subscribe; UC-27 initial value; UC-28 table row events; UC-29 unsubscribe |
| F. Discovery | UC-30 which component owns these elements; UC-31 enumerate elements; UC-32 list components; UC-33 wildcard destinations |
| G. Operations | UC-34 diagnostics; UC-35 traffic monitor; UC-36 runtime listener; UC-37 interactive tool |
| H. Variants | UC-38 TCP clients; UC-39 encrypted transport (out of scope for v1) |
| I. Raw-topic clients | UC-40 publish and subscribe raw messages; UC-41 request and response by topic; UC-42 events by topic, with aliases and expressions |

## 3. Group A: platform lifecycle

### UC-01 Start the broker

**Outcome:** Clients can connect at every configured address; a second broker on the same host refuses to run; a broker that could not bind its addresses is detectable. (C: a broker with no listener keeps running silently, G7.)

- **Actors:** init system; `rtrouted`.
- **Trigger:** boot, or a restart by the init system.
- **Preconditions:** `/tmp` writable. No other `rtrouted` holds the pid lock.
- **Reference flow (C):**
  1. [broker] Open `/tmp/rtrouted.pid` and take a non-blocking exclusive lock; a second instance exits with code 12.
  2. [broker] Create `/tmp/.rbus` (mode 0755); failure is only a warning.
  3. [broker] Register the internal control route on six topics: `_RTROUTED.INBOX.SUBSCRIBE`, `_RTROUTED.INBOX.QUERY`, `_registered_components`, `_enumerate_elements`, `_trace_origin_object`, `_RTROUTED.INBOX.DIAG`.
  4. [broker] Read options. Unless `-f`, daemonize.
  5. [broker] If `/etc/rtrouted.conf` exists, read listeners and log level from it and ignore `-s`; otherwise bind the `-s` URIs, defaulting to `unix:///tmp/rtrouted`.
  6. [broker] Enable the traffic monitor if `/nvram/rtrouted_traffic_monitor` exists.
  7. [broker] Serve: wait on all listeners and clients with a 10 s timeout, forever.
- **Failure paths:**
  - Pid file cannot be opened: the process prints a message and exits **0**.
  - A bind fails: the failure is ignored and the broker keeps running with fewer or no listeners. TCP bind retries (18 times, 10 s apart, or forever for the second and later config listeners); a unix bind is tried once.
  - Config file present but unparsable: exit 1.
- **Postconditions:** the broker accepts connections on every listener that bound.
- **Broker's part:** all of it.
- **Observed gaps:**
  - A broker with no working listener keeps running and looks healthy.
  - The `-d` flag disables `TCP_NODELAY` although its help says "Enabled debugging". The help text also omits `-c`.
  - The listener array holds 5 entries but nothing stops a sixth `-s` from overflowing it.
- **Evidence:** rbus src/rtmessage/rtrouted.c:1940-2093; src/rtmessage/rtrouteBase.c:53-151; src/rtmessage/rtrouteBase.h:23.; src/rtmessage/rtrouted.c:1973-1978

### UC-02 Stop the broker

**Outcome:** An operator can stop the broker and start it again on the same addresses. (C: stop by signal skips all cleanup, G5.)

- **Actors:** operator or init system; `rtrouted`.
- **Trigger:** the diag `shutdown` command (a privileged peer), or a signal.
- **Reference flow (C), diag:**
  1. [broker] Set the run flag to false; the loop exits.
  2. [broker] Free listeners, clients, routes, tree; release the pid lock; exit 0.
- **Reference flow (C), signal:** the process dies at once; no cleanup runs.
- **Failure paths:** none defined.
- **Postconditions:** all client sockets close when the process exits. No disconnect advisories are sent.
- **Observed gaps:**
  - The broker installs no signal handlers. SIGTERM from the init system skips all cleanup, and the pid file and unix socket remain until the next start (the RDK-V unit removes `/tmp/rtrouted*` after stop).
  - Even the graceful path closes no file descriptors explicitly and tells no client.
  - The broker cannot tell clients it is going away, so they discover it from a read failure (UC-08).
- **Evidence:** rbus src/rtmessage/rtrouted.c:1351-1354, 2171-2184; conf/rbus_rdkv.conf:24.

### UC-03 Supervise the broker

**Outcome:** An external monitor can tell whether the broker is accepting connections and act when it is not.

- **Actors:** init system; heartbeat timer; monitor unit.
- **Reference flow (C):**
  1. [init] `rbus.service` starts `rtrouted`. It is `Type=forking` with `Restart=no`; the RDK-V fragment sets `Restart=always` and `After=nvram.service`.
  2. [init] A timer starts 6 minutes after boot, then every 2 minutes, and runs `rtrouted_diag heartbeat`.
  3. [diag client] Connects as `rt_diag`, sends the heartbeat command. The broker logs "running fine" at debug level. **It sends no reply.**
  4. [init] If the command fails (cannot connect or times out), a monitor unit runs `/lib/rdk/rbus_termination_handler.sh` if present.
- **Failure paths:** a hung broker is detected only by the heartbeat client failing to connect or by its own timeout.
- **Broker's part:** accept the connection and log a line. Heartbeat is the only diag command with no credential check beyond the `rt_diag.` inbox prefix.
- **Observed gaps:** the heartbeat proves only that the broker accepts a connection and reads a frame. It does not prove the broker routes.
- **Evidence:** rbus src/rtmessage/rtrouted.c:1253-1330; conf/rbus.service:22-31; conf/rbus_heartbeat.service, conf/rbus_heartbeat.timer, conf/rbus_monitor.service, conf/rbus_monitor.path.; conf/rbus_rdkv.conf:19-25; conf/rbus_heartbeat.timer:4-9; conf/rbus_heartbeat.service:19-30; conf/rbus_monitor.service:22-25; conf/rbus_monitor.path:4-9; src/rtmessage/rtrouted.c:1272-1291

## 4. Group B: connection and registration

### UC-04 Open a connection

**Outcome:** After opening, the component is reachable by its name and has a private reply address; components that asked to be told learn that it connected.

- **Actors:** a component (consumer, provider or both); broker.
- **Trigger:** the component calls `rbus_open(name)`.
- **Preconditions:** the broker is listening at the configured address (default `unix:///tmp/rtrouted`; overridable by the first word of `/etc/rbus_client.conf`). `/nvram/rbus_disable` is absent.
- **Reference flow (C):**
  1. [rbus] If a handle with the same name exists in this process, close it first (cancels its registrations). Fail if 16 handles are open.
  2. [rbuscore] For the **first** handle in the process only: create the process-wide connection to the broker. Later handles share it.
  3. [rtmessage] Connect the socket. Retry the connect up to 3 times, 1 s apart (unlimited on one platform build).
  4. [rtmessage] Choose the inbox name `rbus.<progname>.INBOX.<pid>` and subscribe it: send `{add:1, topic:<inbox>, route_id:1}` to `_RTROUTED.INBOX.SUBSCRIBE`.
  5. [broker] Add the route. Because the topic contains `.INBOX.` and the client has no inbox yet, record it and send a **connect advisory** `{event:0, inbox}` to every client subscribed to `_RTROUTED.ADVISORY` except this one.
  6. [rtmessage] Start the reader thread and the callback thread.
  7. [rbuscore] Subscribe the component name as a route (route id from a counter starting at 10000).
  8. [rbus] Initialise timeouts; create `/tmp/.rbus/<pid>_<componentId>`.
- **Failure paths:** broker unreachable → `RBUS_ERROR_BUS_ERROR`. Handle limit → `RBUS_ERROR_OUT_OF_RESOURCES`.
- **Postconditions:** the broker holds routes for the inbox and the component name. The client has two threads and a marker file.
- **Broker's part:** accept, record, advise. It sends nothing to the new client at connect time.
- **Observed gaps:**
  - The client identifies itself only by subscribing a name that happens to contain `.INBOX.`.
  - The broker has a `HELLO` handler (`_RTROUTED.INBOX.HELLO`), but the topic is not among the six registered at startup, so a frame for it finds no route and the handler cannot be reached: a request to that topic is bounced as undeliverable (UC-15) and any other frame is dropped. No client code in the repository sends HELLO (searched src/, sampleapps/, utils/, test/, unittests/). If a client registered that topic itself, the frame would go to that client, still not to the handler.
  - Any client may subscribe any topic, including another component's name. Nothing checks ownership (see UC-05).
- **Evidence:** rbus src/rbus/rbus.c:2884-2990; src/core/rbuscore.c:561-640; src/rtmessage/rtConnection.c:279-491, 596-711, 2044-2067; src/rtmessage/rtrouted.c:845-872.; src/core/rbuscore.c:2329-2347; src/rtmessage/rtConnection.c:78-82, 378-405, 2054-2060

### UC-05 Register data elements

**Outcome:** A request for each registered name reaches the registering provider; a duplicate name is refused; a failed batch registers nothing.

- **Actors:** provider; broker.
- **Trigger:** `rbus_regDataElements(handle, n, elements)`.
- **Reference flow (C):**
  1. [rbus] On the first call, build the element tree and load the subscription cache for this component (UC-24).
  2. [rbus] For each element, build a local tree node with its handlers.
  3. [rbuscore] Send `{add:1, topic:<element name>, route_id:<the component's route id>}` to the broker as a request, with a 6 s timeout. This is an **alias**: a second topic mapped to the same route.
  4. [broker] Add the topic to the routing tree. Reject a duplicate (error code) unless the topic is `_RTROUTED.ADVISORY`. Reply `{result:<code>}`.
  5. [rbus] Map broker errors: protocol error (1003) → `RBUS_ERROR_INVALID_NAMESPACE`; a duplicate **and every other code** → `RBUS_ERROR_ELEMENT_NAME_DUPLICATE`.
  6. [rbus] Rebind any cached subscriptions that match the new element.
- **Failure paths:** the call is **all or nothing**. If any element fails, every element already registered in the call is unregistered.
- **Postconditions:** the routing tree maps each element name to the provider's route. A consumer's request to that name now reaches the provider.
- **Broker's part:** keep the tree; reject duplicates; accept at most 128 characters per topic of printable ASCII.
- **Observed gaps:**
  - **Registration is first come, first served.** The broker does not check that a component may own a name, and the first registrant wins.
  - Table names register with the placeholder `{i}`. The broker matches `{i}` against an instance number, an alias in brackets, or `*`.
- **Evidence:** rbus src/rbus/rbus.c:3168-3267; src/core/rbuscore.c:987-1000; src/rtmessage/rtConnection.c:1456-1482; src/rtmessage/rtrouted.c:845-865, 475-486; src/rtmessage/rtRoutingTree.c:244-261, 534-571.; src/rtmessage/rtrouted.c:184-202, 910-920; src/rtmessage/rtRoutingTree.c:567-571

### UC-06 Unregister and close

**Outcome:** After unregistering or closing, requests for those names are no longer delivered to the component.

- **Actors:** provider or consumer; broker.
- **Trigger:** `rbus_unregDataElements`, or `rbus_close`.
- **Reference flow (C), `rbus_unregDataElements`:** for each element, send `{add:0, topic, route_id}` to the broker without waiting for a reply. The local element nodes are **not** removed (a TODO in the code).
- **Reference flow (C), `rbus_close`:**
  1. [rbus] Remove the marker file.
  2. [rbus] Unsubscribe every event subscription this handle holds (a request to each provider).
  3. [rbus] Drop message listeners and the provider-side subscription list (the cache is saved on each removal).
  4. [rbus] Stop value-change detection and async-subscribe retry for this handle.
  5. [rbuscore] Unsubscribe the component name from the broker.
  6. [rtmessage] If this was the last handle: unsubscribe remaining client events, stop both threads, shut down and close the socket, and wake any waiting callers.
- **Failure paths:** unregister always reports success.
- **Postconditions:** the broker holds no routes for this component. If it was the last handle, the broker sees an end of stream and sends a **disconnect advisory** (UC-07).
- **Observed gaps:** a provider that unregisters leaves its element nodes in the local tree, so a later re-registration of the same name in the same process may find stale state.
- **Evidence:** rbus src/rbus/rbus.c:3023-3136, 3269-3296; src/core/rbuscore.c:351-374, 653-654; src/rtmessage/rtConnection.c:789-845.; src/rbus/rbus.c:3096, 3295; src/rtmessage/rtConnection.c:1373-1410, 1527-1533

### UC-07 A connected process dies

**Outcome:** When a process dies, its names stop routing and components that asked to be told learn that it disconnected.

- **Actors:** broker; every client subscribed to advisories.
- **Trigger:** the broker's read on a client socket fails or returns end of stream.
- **Reference flow (C):**
  1. [broker] Remove the client from its list.
  2. [broker] Send a **disconnect advisory** `{event:1, inbox}` to advisory subscribers. The advisory is sent after removal but before the routes are cleared, so it is still routed.
  3. [broker] Remove all of the client's routes from the route list and the tree; close the socket; free its state.
- **Failure paths:**
  - If forwarding a frame fails with `EBADF`, the broker clears the routes of the **frame's sender**, not those of the recipient whose socket failed (the dispatch loop's `clnt` is the sender).
  - A malformed frame header is dropped and the client **stays connected**; an invalid header length disconnects it.
- **Postconditions:** the broker holds no state for the client. Provider-side subscriptions held for that client are **not** removed (see UC-25).
- **Broker's part:** all cleanup. A client that is alive but silent is never removed: there is no idle timeout or keepalive.
- **Observed gaps:**
  - The disconnect advisory is sent even if no connect advisory was ever sent; its `inbox` is then the empty string.
  - A client that stops reading is not detected. See UC-16 and the transport rows in section 7.
- **Evidence:** rbus src/rtmessage/rtrouted.c:2152-2168, 515-539, 1578-1582, 1712-1725.; src/rtmessage/rtrouted.c:1736-1741, 1576-1582

### UC-08 The broker restarts **[checked]**

**Outcome:** Clients keep working after a broker restart without operator action. (C: connections and listener routes return; element routes do not, G1.)

- **Actors:** every client process; the new broker.
- **Trigger:** the broker process exits and is started again (UC-01, UC-03).
- **Reference flow (C):**
  1. [rtmessage] The client's reader thread sees end of stream, or a send fails with `ENOTCONN` or `EPIPE`.
  2. [rtmessage] The reader thread reconnects, **forever**, 5 s apart. Send paths also try to reconnect and then re-send the whole request with a new sequence number.
  3. [rtmessage] After reconnecting, replay every registered listener: send `{add:1, topic, route_id}` for each, restoring the inbox route and the component-name route.
- **Failure paths:**
  - **Element routes are not restored.** The replay covers listeners only. The code has a TODO: "we need to readd all the aliases too". After a restart, `Device.Foo.Bar` is unroutable until the provider registers again, and nothing prompts it to.
  - Events published while the broker was down are lost.
  - Requests that were in flight are re-sent after reconnect; the caller sees a delay or a timeout, not necessarily an error.
- **Postconditions:** the inbox and component-name routes are back. Element routes are missing until the provider re-registers.
- **Broker's part:** none by design. A restarted broker has an empty route table and cannot know what it lost.
- **Observed gaps:** this is the largest resilience gap in the system. Consumers get `RBUS_ERROR_DESTINATION_NOT_FOUND` for elements whose providers are healthy, and the only recovery is to restart the provider.
- **Evidence:** rbus src/rtmessage/rtConnection.c:517-521, 1182-1188, 2009-2027, 424-459 (TODO at 459).; src/rtmessage/rtConnection.c:271-276, 1076-1079, 1313-1317

## 5. Group C: data access

### UC-09 Get one value

**Outcome:** The consumer receives the current value, or a specific error, within the call's timeout.

- **Actors:** consumer; broker; provider.
- **Trigger:** `rbus_get(handle, name, &value)`, or a typed variant.
- **Reference flow (C):**
  1. [rbus] Build a request `{componentName, 1, name}`.
  2. [rbuscore] Send it as an RPC request (method `GetParameterValues`) to topic `name`, with reply topic = this component's inbox and a fresh sequence number. Wait for the reply, default **15 s**.
  3. [broker] Look up `name`. Forward the frame to the owning client with `control_data` set to that client's route id.
  4. [provider, rbuscore] Dispatch to the element's get handler. [provider, rbus] The handler fills the property.
  5. [provider] Reply to the inbox with the same sequence number.
  6. [broker] Forward the reply to the consumer's inbox.
  7. [consumer, rtmessage] The reader thread matches the sequence number and wakes the caller.
- **Failure paths:**
  - No provider: the broker bounces (UC-15) → `RBUS_ERROR_DESTINATION_NOT_FOUND`.
  - No reply in time: `RBUS_ERROR_TIMEOUT` (UC-16).
  - Handler refused: `RBUS_ERROR_ACCESS_NOT_ALLOWED`; unknown element: `RBUS_ERROR_ELEMENT_DOES_NOT_EXIST`. Legacy codes above 100 are mapped.
  - Malformed reply: `RBUS_ERROR_INVALID_RESPONSE_FROM_DESTINATION`.
- **Postconditions:** none stored. The consumer owns the returned value.
- **Broker's part:** route the request and the reply. It does not know either is a "get".
- **Evidence:** rbus src/rbus/rbus.c:3358-3453; src/core/rbuscore.c:1085-1160; src/rtmessage/rtConnection.c:1059-1199; src/rbus/rbus_handle.c:30-33.; src/rbus/rbus.c:3390-3399

### UC-10 Get a partial path or wildcard

**Outcome:** The consumer receives every matching value, merged from one or more providers, or an error.

- **Actors:** consumer; broker; one or more providers.
- **Trigger:** `rbus_getExt` with a name ending in `.`, or containing `*` at an instance level.
- **Reference flow (C):**
  1. [rbus] Discover which components own the name (UC-30).
  2. [rbus] Send one request per owning component with the exact query string. **Expansion is the provider's job**: the provider answers with every matching leaf, or the consumer merges results from several providers.
  3. [rbus] Use the **wildcard timeout** (default **120 s**).
- **Failure paths:** as UC-09. A `RBUS_ERROR_DESTINATION_NOT_REACHABLE` is documented for this call.
- **Broker's part:** routing by the tree. Matching is tokenised and exact, except that `{i}` in a registered table name matches an instance number, an `[alias]` or `*`. A name ending in `.` returns the routes of everything below that node; a table name without `.{i}` is accepted.
- **Observed gaps:** the documentation defines `*` for table instance indexes only. The behaviour of `*` elsewhere is undocumented.
- **Evidence:** rbus include/rbus.h:956-1007; src/rbus/rbus.c:3608, 3775; src/rtmessage/rtRoutingTree.c:654-673.; src/rbus/rbus_handle.c:31

### UC-11 Set values

**Outcome:** The owning providers apply the new values, or the consumer learns which parameter failed; a multi-provider set can roll back.

- **Actors:** consumer; broker; provider(s).
- **Trigger:** `rbus_set`, `rbus_setMulti`, `rbus_setMultiExt`, or a typed variant.
- **Reference flow (C):**
  1. [rbus] Build the request: session id, component name, rollback flag, count, then name/value pairs and a commit flag.
  2. [rbuscore] Send a `SetParameterValues` request to the topic. Default timeout **15 s** (single) or **60 s** (multi).
  3. [provider] Run each set handler; reply with a status.
  4. For `rbus_setMultiExt`: discover the owning component of each parameter, group by component, send one request per component (order is **not** preserved), and **roll back** all earlier changes on the first failure. `failedParameterName` reports which one failed.
- **Failure paths:** access not allowed, destination not reachable, invalid input, timeout.
- **Observed gaps:** `rbus_setMulti` (single component) does not promise rollback; only `rbus_setMultiExt` does.
- **Evidence:** rbus src/rbus/rbus.c:3900-3980, 4043-4330; include/rbus.h:1146-1177.

### UC-12 Coordinated set through a session

**Outcome:** Several sets take effect together when the one marked as last arrives. Only one session can exist at a time.

- **Actors:** consumer; `rbus_session_mgr`; provider.
- **Trigger:** `rbus_createSession`, then sets with a session id and a commit flag on the last one, then `rbus_closeSession`.
- **Reference flow (C):**
  1. [rbus] `rbus_createSession` calls the method `req_new_s` on `_rbus_session_mgr`.
  2. [session manager] If no session is active, make id 1 current, publish `currentSessionIDSignal`, return the id. Otherwise return an invalid-state error.
  3. [rbus] Sets carry the session id. A provider holds the values until a set with `commit=true`, then applies them together. **Whether it applies them atomically is the provider's decision.**
  4. [rbus] `rbus_closeSession` calls `end_of_s`; the session manager clears the current id and publishes the signal.
- **Failure paths:** a second session cannot start while one is active. The id is always 1 or 0.
- **Observed gaps:**
  - There is exactly **one global session**. No timeout was found, so a client that crashes while holding it blocks everyone until the session manager restarts.
  - Method and table requests send a literal 0 for the session id (a TODO).
- **Evidence:** rbus src/session_manager/session_manager.c:30-85, 110-131; src/rbus/rbus.c:6142-6296, 3924, 5960.; src/session_manager/session_manager.c:59-76; include/rbus.h:176-191

### UC-13 Call a method

**Outcome:** The caller receives the method's output, or the provider's error code and message.

- **Actors:** consumer; provider.
- **Trigger:** `rbusMethod_Invoke(handle, "Device.X.Reboot()", in, &out)`.
- **Reference flow (C):** as UC-09 with method `RPC`; the body is `{0, methodName, hasInParams, params}`. The provider's method handler fills the output object. The default timeout is the **set** timeout (15 s).
- **Failure paths:**
  - Provider error: the output object carries `error_code` and `error_string`.
  - Transport failure on the consumer: the library synthesises `error_code` and `error_string`.
  - Invalid input or handle on the consumer side: no output object.
- **Evidence:** rbus src/rbus/rbus.c:5938-6011; include/rbus.h:1806-1830.; src/rbus/rbus.c:6032

### UC-14 Call a method asynchronously

**Outcome:** The caller is called back later with the output or the error and is not blocked meanwhile.

- **Actors:** consumer; provider.
- **Trigger (consumer):** `rbusMethod_InvokeAsync`. The timeout is given in **seconds** and converted to ms.
- **Reference flow (C):**
  1. [rbus] A detached thread runs one blocking invoke and then calls the user's callback.
  2. [provider] The method handler may reply at once, or return `RBUS_ERROR_ASYNC_RESPONSE`, keep the async handle, and later call `rbusMethod_SendAsyncResponse`.
- **Failure paths:** the callback receives the error. The consumer must not alter the input object until the callback runs.
- **Evidence:** rbus src/rbus/rbus.c:6044-6135; include/rbus.h:1836-1887.; include/rbus.h:469-473

### UC-15 The provider is absent

**Outcome:** The caller learns promptly that nobody serves the name, instead of waiting for a timeout.

- **Actors:** consumer; broker.
- **Trigger:** a request is sent to a topic with no route (provider not started, crashed, or lost after a broker restart).
- **Reference flow (C):**
  1. [broker] No route matches. The frame has the Request flag, so the broker rewrites it: topic ← the request's reply topic, Request flag cleared, Response and **Undeliverable** flags set, payload emptied. It dispatches it **once** to that reply topic.
  2. [consumer, rtmessage] The reply carries the Undeliverable flag → "object no longer available".
  3. [rbuscore, rbus] Mapped to `RBUS_ERROR_DESTINATION_NOT_FOUND`.
- **Failure paths:** if the reply topic has no route either, nothing is sent and the consumer waits for its timeout. A frame that is **not** a request (an event) is dropped silently.
- **Broker's part:** the bounce is the only error path the broker has.
- **Evidence:** rbus src/rtmessage/rtrouted.c:1536-1610; src/rtmessage/rtConnection.c:1155-1160; src/core/rbuscore.c:1114-1116; src/rbus/rbus.c:189-190.

### UC-16 The provider is slow or stuck

**Outcome:** The caller gets a timeout error at its deadline and other clients are unaffected. (C: no flow control, so a stuck reader may affect others, G4.)

- **Trigger:** a request is delivered and the provider's handler is slow.
- **Reference flow (C):**
  1. [consumer] Wait up to the call's timeout, then return `RBUS_ERROR_TIMEOUT`.
  2. [provider] The provider's **callback thread** runs handlers one at a time. When more than **25** messages queue up, the library logs "PROVIDER_NOT_RESPONDING" and drops incoming requests.
- **Broker's part:** none that helps. It writes straight to the provider's socket with no queue.
- **Observed gaps:**
  - The broker is a single loop that writes straight to each client socket with no queue, and a short write is not retried. Whether a full socket blocks the loop or drops the frame depends on the socket mode, which was not traced. Either way there is no flow control (inferred, not run).
  - Head-of-line blocking is therefore possible, not demonstrated.
- **Evidence:** rbus src/rtmessage/rtConnection.c:1774-1783; src/rtmessage/rtrouted.c:576-601, 785-801; src/rbus/rbus_handle.c:30-33.

## 6. Group D: tables

### UC-17 Add a row

**Outcome:** A new row exists and can be addressed by instance number or alias; table subscribers are told.

- **Actors:** consumer; provider (table owner).
- **Trigger:** `rbusTable_addRow(handle, "Device.IP.Interface.", alias, &instNum)`.
- **Reference flow (C):**
  1. [rbus] Send a table-add request to the table's owner.
  2. [provider] The table's add-row handler assigns a unique instance number and returns it. The alias is optional.
  3. [provider] Subscribers of the table receive an `RBUS_EVENT_OBJECT_CREATED` event (UC-28). The header does not say who registers the new row's element names with the broker; that detail is not yet traced.
- **Failure paths:** `RBUS_ERROR_INVALID_INPUT` from the handler.
- **Evidence:** rbus include/rbus.h:1262-1306, 425-441.; include/rbus.h:1475-1483

### UC-18 Remove a row

**Outcome:** The row is gone and table subscribers are told.

- Same shape as UC-17. The row is named by instance number (`Device.IP.Interface.1`) or alias (`Device.IP.Interface.[lan1]`). The provider's remove-row handler runs, row elements are unregistered, and `RBUS_EVENT_OBJECT_DELETED` is published.
- **Evidence:** rbus include/rbus.h:1291-1306, 448-458.; include/rbus.h:1475-1483

### UC-19 Provider-owned rows

**Outcome:** Consumers can see rows the provider created itself.

- **Trigger:** a provider that manages its own table calls `rbusTable_registerRow` and `rbusTable_unregisterRow`, or installs a **table sync handler** for dynamic tables, or installs a get handler on the table to answer partial-path queries itself.
- **Purpose:** let consumers see rows the provider created without calling the add-row handler.
- **Evidence:** rbus include/rbus.h:1395-1438, 1976-1990, 380-382.

## 7. Group E: events

All events are provider-side state. The broker routes event frames like any other frame.

### UC-20 Subscribe to a general event

**Outcome:** Every subscriber receives each published event, once, with its own filter honoured.

- **Actors:** consumer; provider; broker.
- **Trigger:** `rbusEvent_Subscribe(handle, "Device.X.Event!", handler, userData, timeout)`.
- **Reference flow (C):**
  1. [rbus] Build the subscribe payload: component id, interval, duration, filter.
  2. [rbuscore] Send a `Subscribe` RPC to the event name; the arguments carry the consumer's inbox as the return address.
  3. [provider, rbus] Record the subscription in the provider's list (key: listener, component id, event name, filter, interval, duration). Assign a subscription id (counter from 3). Save the cache file (UC-24). If this is the first subscriber, call the element's **event-subscribe handler**; it may set `autoPublish`.
  4. [provider] Reply with the subscription id.
  5. [provider] To publish, call `rbusEvent_Publish`. The library copies the event to every matching subscriber's inbox.
  6. [consumer, rtmessage] The callback thread calls the subscriber's handler.
- **Failure paths:** destination not found → retry with backoff (UC-26); `RBUS_ERROR_INVALID_EVENT`.
- **Broker's part:** route. It does not know there is a subscription.
- **Evidence:** rbus src/rbus/rbus.c:4970-5170, 2620-2792, 1063-1232; src/rbus/rbus_subscriptions.c:124-171; src/core/rbuscore.c:676-750.; include/rbus.h:498-502; src/rbus/rbus_subscriptions.c:52-70

### UC-21 Value-change events

**Outcome:** A subscriber learns of a property change within the detection period.

- **Trigger:** subscribe to a property element.
- **Reference flow (C):** the provider's library polls each subscribed property's get handler every **2 s** (`RBUS_VALUECHANGE_PERIOD`), compares, and publishes `RBUS_EVENT_VALUE_CHANGED` on a change. A provider can set `autoPublish` to false and publish itself.
- **Observed gaps:** the code and `docs/README.md` say 2 s. The header says "once per second" (src/rbus/rbus.c:1077-1081) and a file comment says 30 s (src/rbus/rbus_valuechange.c:26).
- **Evidence:** rbus src/rbus/rbus_valuechange.c:127-139; src/rbus/rbus_handle.h:34.

### UC-22 Filtered subscription

**Outcome:** Each subscriber receives only the changes that satisfy its own filter.

- **Trigger:** subscribe with a filter, for example `value > 5`.
- **Reference flow (C):** the filter is a small expression of comparisons (`> >= < <= == !=`) combined with `&& || !`. It travels in the subscribe payload and is evaluated **by the provider** before publishing. Several consumers with different filters on one element each receive only matching changes.
- **Rule:** an unsubscribe must pass the same filter used to subscribe.
- **Evidence:** rbus include/rbus_filter.h:24-72, 151-160.; utils/rbuscli/rbuscli.c:263, 311

### UC-23 Interval and duration

**Outcome:** Events arrive at the requested rate until the duration ends, followed by a completion event.

- **Trigger:** subscribe with `interval` (seconds) and optionally `duration` (seconds).
- **Reference flow (C):** the provider starts one publishing thread per interval subscription, publishing `RBUS_EVENT_INTERVAL` every `interval` seconds. After `duration / interval` publications it sends `RBUS_EVENT_DURATION_COMPLETE` and the subscription ends. `duration = 0` means until unsubscribed. If a filter is also given, the event publishes only when the filter is met.
- **Evidence:** rbus src/rbus/rbus_intervalsubscription.c:95-193; include/rbus.h:288-309.; utils/rbuscli/rbuscli.c:274-288, 324

### UC-24 A provider restarts and subscriptions return

**Outcome:** Subscribers keep receiving events after a provider restart without subscribing again.

- **Actors:** provider; consumers.
- **Trigger:** the provider process exits and starts again.
- **Reference flow (C):**
  1. [rbus] On the first `rbus_regDataElements`, read `/tmp/rbus_subs_<component>`. The file must be a regular file, owned by the effective user, with one link and not group- or world-writable.
  2. [rbus] Drop every record whose listener is gone: the pid in the listener's inbox name must exist (`kill(pid, 0)`) and the marker file `/tmp/.rbus/<pid>_<componentId>` must exist. Rewrite the cache.
  3. [rbus] As each element registers, re-run the subscribe logic for matching cached subscriptions (matching `*` against `{i}`), with the original subscription id.
- **Failure paths:** an error while resubscribing is ignored (a TODO).
- **Postconditions:** consumers keep receiving events without having resubscribed. **The consumer is not told the provider restarted.**
- **Observed gaps:**
  - The cache file is the only persistence in the system and lives in `/tmp`; it is lost on reboot.
  - The liveness check uses a pid, plus a marker file. The marker file narrows but does not remove the chance that a reused pid looks alive.
  - The restart-detection code path (`rbusSubscriptions_updateExisting`) is compiled out.
- **Evidence:** rbus src/rbus/rbus_subscriptions.c:35, 108, 398-461, 482-725, 772-861; src/rbus/rbus.c:3208, 3233-3236.

### UC-25 A subscriber crashes **[checked]**

**Outcome:** A subscriber that died stops receiving events and the provider stops doing work for it. (C: not met, G2.)

- **Trigger:** a consumer holding subscriptions dies.
- **Intended flow (C):** the broker's disconnect advisory (UC-07) reaches the provider, which removes that listener's subscriptions and tells the element's event-subscribe handler that the last subscriber has gone.
- **Actual flow (C):** the provider's registration for the advisory is inside `#if 0`, and the callback it names has no definition anywhere in the source. **The cleanup code exists but nothing calls it.** The provider keeps the subscription until the cache liveness check runs at the provider's next restart. It therefore probably keeps publishing to a dead inbox (inferred from the subscription not being removed; not run). The broker has removed the dead client's routes, so it finds no route for those frames and drops them (they are not requests, so there is no bounce).
- **Observed gaps:** a crashed subscriber leaks provider-side state, and an `autoPublish` provider keeps polling and publishing for nobody.
- **Evidence:** rbus src/rbus/rbus.c:3253-3266 (compiled out); src/rbus/rbus_subscriptions.c:870-904; src/core/rbuscore.c:1267-1301, 1770-1791; a search of src/, include/ and utils/ for `_client_disconnect_callback_handler` finds only src/rbus/rbus.c:3257 (inside the `#if 0`) and the comment at src/rbus/rbus_subscriptions.c:904.

### UC-26 Subscribe asynchronously, with retry

**Outcome:** A subscribe issued before the provider exists succeeds when the provider appears, within a time budget.

- **Trigger:** `rbusEvent_SubscribeAsync` or `SubscribeExAsync`; or a synchronous subscribe whose provider is not yet running and whose timeout is positive.
- **Reference flow (C):** try at once. On "destination not found", wait 1 s, then double the wait each time up to **60 s**, until the total budget (default **10 minutes**) runs out. The callback fires on success, on a provider error, on an unrecoverable error, or when the budget ends. A synchronous call that runs out of budget marks the subscription dirty and returns `RBUS_ERROR_TIMEOUT`; the dirty subscription is cleaned up when the next event arrives.
- **Failure paths:** the `SubscribeEx` forms are all-or-nothing.
- **Evidence:** rbus src/rbus/rbus_asyncsubscribe.c:189-219, 285, 337, 401-426; src/rbus/rbus.c:4989-5075, 5121-5141, 1455-1462; src/rbus/rbus_handle.h:32-33.

### UC-27 Initial value on subscribe

**Outcome:** The subscriber receives the current value once, immediately after subscribing.

- **Trigger:** subscribe with `publishOnSubscribe` set.
- **Reference flow (C):** the provider sends one event of type `RBUS_EVENT_INITIAL_VALUE` immediately after the subscription is accepted.
- **Observed gaps:** the field is undocumented in the header. Its meaning comes from the sample apps and `rbuscli`.
- **Evidence:** rbus include/rbus.h:218, 308; sampleapps/consumer/rbusEventConsumer.c:146-231.; utils/rbuscli/rbuscli.c:264, 2009-2010

### UC-28 Table row events

**Outcome:** Subscribers learn when rows appear and disappear.

- **Trigger:** subscribe to a table element.
- **Reference flow (C):** the provider publishes `RBUS_EVENT_OBJECT_CREATED` and `RBUS_EVENT_OBJECT_DELETED` as rows come and go (UC-17, UC-18). The table consumer sample also makes a wildcard value-change subscription of the form `Device.Tables1.T1.<n>.T2.*.Data` (rbusTableConsumer.c:158); how a wildcard subscription follows later rows was not traced.
- **Evidence:** rbus include/rbus.h:1475-1483; sampleapps/consumer/rbusTableConsumer.c:109-224.

### UC-29 Unsubscribe

**Outcome:** The subscriber stops receiving events and the provider learns when its last subscriber has left.

- **Trigger:** `rbusEvent_Unsubscribe`, `UnsubscribeEx`, or `rbus_close`.
- **Reference flow (C):** send an `Unsubscribe` RPC to the provider; the provider removes the entry, saves the cache, and calls the event-subscribe handler with the unsubscribe action when the **last** subscriber for that filter and interval leaves.
- **Rule:** pass the same filter, interval and duration that were used to subscribe.
- **Evidence:** rbus src/rbus/rbus.c:4939; src/rbus/rbus_subscriptions.c:229; include/rbus.h:1576-1750.; include/rbus.h:498-502

## 8. Group F: discovery

The broker answers two kinds of request itself: SUBSCRIBE (UC-05, with `{result}`) and the four discovery topics below. Diag and the unreachable `HELLO` get no reply. The four discovery topics all require the Request flag; without it, no reply is sent. Five rbuscore functions use them (two share a topic).

| UC | Public API that triggers it | rbuscore function | Broker topic | Request | Reply |
| --- | --- | --- | --- | --- | --- |
| UC-30 | `rbus_discoverComponentName`; also used inside multi-get and set-multi to find owners | `rbus_discoverElementsObjects` (batch) | `_trace_origin_object` | `count`, `items[]` (element names) | `result`, then per input: `count`, `items[]` (owning component names) |
| UC-31 | `rbus_discoverComponentDataElements`. `rbusElementInfo_get` first calls the single-element form of UC-30 (src/rbus/rbus.c:4748); its remaining calls were not traced. | `rbus_discoverObjectElements` | `_enumerate_elements` | `expression` (component or partial path) | `count`, `items[]` (full topic names). No `result` field. |
| UC-32 | none in `include/rbus.h`; reached from `rbuscli discallcomponents` | `rbus_discoverRegisteredComponents` | `_registered_components` | none | `count`, `items[]` (route names that do not start with `_`). No `result` field. |
| UC-33 | `rbus_getExt` for a wildcard query (src/rbus/rbus.c:3583); `rbuscli discwildcarddests` | `rbus_discoverWildcardDestinations` | `_RTROUTED.INBOX.QUERY` | `expression` | `result`, `count`, `items[]` (resolved topics) |

- **Outcomes:** UC-30: the caller learns which component owns each element. UC-31: the caller gets the element names under a path. UC-32: the caller gets the names of the registered components. UC-33: the caller gets the set of topics a wildcard expression matches.
- **Failure paths:** a bad expression returns `result` non-zero in UC-30 and UC-33. Every discovery call uses a 1 s timeout (`TIMEOUT_VALUE_FIRE_AND_FORGET`).
- **Observed gaps:** two replies have a `result` field and two do not, so a client must know which.
- **Evidence:** rbus src/rtmessage/rtrouted.c:983-1245; src/rtmessage/rtm_discovery_api.h:25-34; src/core/rbuscore.c:1848-1870, 1944-1966, 2034-2052, 2117-2148, 2247-2270; src/rbus/rbus.c:3304-3347, 3583, 4748; utils/rbuscli/rbuscli.c:922.

## 9. Group G: operations

### UC-34 Diagnostics

**Outcome:** An authorised operator can change log level, dump routing state, toggle the traffic monitor, add a listener or stop the broker; anyone else is refused.

- **Actors:** operator tool (`rtrouted_diag`, or any client that registered an inbox starting with `rt_diag.`).
- **Rules:** the sender's inbox must start with `rt_diag.`. For every command except `heartbeat`, the peer must also be a **unix-socket** peer whose uid is 0 or the broker's effective uid (checked with `SO_PEERCRED`). Where that call is unavailable, admin commands are always rejected.
- **Commands:** `enableVerboseLogs` / `disableVerboseLogs` (debug / info), `logRoutingStats`, `logRoutingTopics`, `logRoutingRoutes`, `enableTrafficMonitor` / `disableTrafficMonitor`, `addNewListener <uri>`, `heartbeat`, `dumpBenchmarkData`, `resetBenchmarkData`, `shutdown`. An unknown command is logged.
- **No command replies.** The caller can only observe effects (logs, a new listener).
- **Evidence:** rbus src/rtmessage/rtrouted.c:1247-1360; src/rtmessage/rtrouter_diag.h:23-42; src/rtmessage/diag_probe.c:68-78.

### UC-35 Traffic monitor

**Outcome:** When enabled, each forwarded frame is recorded in a file an operator can read.

- **Trigger:** enabled by the file `/nvram/rtrouted_traffic_monitor` at startup, or by diag.
- **Reference flow (C):** each **forwarded** frame appends one line to `/tmp/rtrouted_traffic_monitor`: counter, sender inbox, destination inbox, topic, reply topic, length, payload (printable runs quoted, other bytes as `0x..`).
- **Safety:** the file is opened with no-follow, must be a regular file owned by the broker, with one link, mode 0600.
- **Observed gaps:** nothing bounds the file's size. Only the forwarding path logs; frames the broker originates itself (replies, advisories) go through a different send path that was not seen to log.
- **Evidence:** rbus src/rtmessage/rtrouted.c:615-695, 2092-2093.

### UC-36 Add a listener at runtime

**Outcome:** The broker accepts connections on a new address without restarting.

- **Trigger:** diag `addNewListener tcp://host:port` (or unix).
- **Reference flow (C):** bind and add the listener; log it. No reply.
- **Evidence:** rbus src/rtmessage/rtrouted.c:1313-1323.

### UC-37 Interactive tool

**Outcome:** An operator can exercise every public function from a shell.

- `rbuscli` is the reference operator tool: single-shot (`-g`, `-s`) and interactive. Its usage text (rbuscli.c:485-541) covers most of the public API: get, set, tables, discovery, register, subscribe (with filters, intervals, initial value, raw data), publish, sessions, logging. It is also the most complete worked example of expected behaviour.
- **Evidence:** rbus utils/rbuscli/rbuscli.c:60-541, 2954.

## 10. Group H: variants

### UC-38 TCP clients

**Outcome:** Remote processes use the same services over TCP; admin commands stay local to the host.

- A client connects over `tcp://host:port` instead of the unix socket (the default for one platform is `tcp://127.0.0.1:10001`). The broker sets `TCP_NODELAY` on accepted TCP sockets. Admin diag commands are never allowed from a TCP peer.
- **Observed gaps:** there is no authentication, so any process able to reach the port can register any topic.
- **Evidence:** rbus src/rtmessage/rtSocket.c:176-253; src/rtmessage/rtrouted.c:1876-1881, 1272-1291; docs/README.md:121.; conf/rbus_client_rdkc.conf:1; docs/README.md:353

### UC-39 Encrypted transport (out of scope for v1)

**Outcome:** Traffic between a client and the broker is encrypted. Not in v1.

- A build option (`WITH_SPAKE2`, off by default) adds a key exchange and payload encryption between each client and the broker. The Rust broker's plan (`docs/PLAN.html` section 1) accepts the config key and ignores it with a warning. Recorded here so the design keeps room for it.
- **Evidence:** rbus src/rtmessage/rtrouted.c:728-779, 1414-1459; CMakeLists.txt:97.

## 10b. Group I: clients that use the broker without the data model

These clients never register elements. They send and receive frames by topic string and use the
broker as a plain router: subscribe, forward, bounce. Part 3 (the contract) must cover them, because
they exercise the broker's routing rules most directly.

### UC-40 Publish and subscribe raw messages (`rbusMessage_*`)

**Outcome:** A component receives binary messages published to a topic it listens on, and a sender can ask for confirmation that a listener got the message.

- **Actors:** sender component; listener component; broker.
- **Trigger:** `rbusMessage_AddListener(handle, expression, handler, userData, id)` on one side; `rbusMessage_Send(handle, message, options)` on the other.
- **Preconditions:** both components have opened a connection (UC-04). No element is registered.
- **Reference flow (C):**
  1. [rbus] The listener's library registers `expression` as a listener route, exactly as UC-04 and UC-05 do (a SUBSCRIBE with no reply wanted). The expression is passed through unchanged.
  2. [rbus] With `RBUS_MESSAGE_NONE`, the sender emits one frame to the topic and does not wait.
  3. [rbus] With `RBUS_MESSAGE_CONFIRM_RECEIPT`, the sender emits a request frame whose reply topic is its inbox and waits up to **2 s**.
  4. [broker] Route by the tree to each matching listener.
  5. [listener, rbus] If the frame is a request, the library answers with a fixed one-byte `0` **before** it calls the application's handler. The application cannot reply itself.
- **Failure paths:** no listener → bounce (UC-15) → `RBUS_ERROR_DESTINATION_NOT_FOUND`; no reply in 2 s → timeout.
- **Public use:** `rbusEvent_SubscribeRawData` and `rbusEvent_SubscribeExRawData` listen on `rawdata.<eventName>` through this same call (rbus src/rbus/rbus.c:5250-5256, 5524-5528; include/rbus.h:1527).
- **Broker's part:** ordinary routing and bounce. It sees arbitrary topics and arbitrary binary payloads.
- **Observed gaps:**
  - The API is declared only in `src/rbus/rbus_message.h`, which is not installed. The two sample programs `#include <rbus.h>`, which has no such declarations, are not built, and the unit test for it is omitted from the build. Whether any deployment calls it directly is unknown.
  - Which reply the sender sees when several listeners match was not traced.
- **Evidence:** rbus src/rbus/rbus_message.h:42-151; src/rbus/rbus_message.c:58-101, 120-141, 230-255; src/rbus/CMakeLists.txt:57; sampleapps/message/rbusMessageListener.c:45-59; sampleapps/message/rbusMessageSender.c:33-63; unittests/CMakeLists.txt:80-105.

### UC-41 Request and response by topic (`rtConnection`)

**Outcome:** A client sends a request to a topic and receives the responder's reply, or learns promptly that nobody serves the topic.

- **Actors:** requester; responder; broker.
- **Trigger:** `rtConnection_SendRequest(con, request, topic, &response, timeout)` or the binary form `rtConnection_SendBinaryRequest`.
- **Reference flow (C):**
  1. [responder] `rtConnection_AddListener(con, topic, callback, closure)`.
  2. [requester] Send a request frame to `topic`, reply topic = its inbox, fresh sequence number; wait.
  3. [broker] Forward to the listener with `control_data` = the listener's route id.
  4. [responder] If the frame is a request, call `rtConnection_SendResponse(con, request_header, response, timeout)`; the reply goes to the request's reply topic with the same sequence number.
  5. [requester, rtmessage] Match by sequence number and return.
- **Failure paths:** undeliverable flag → "object no longer available"; no reply → timeout.
- **Examples:** `sample_req` and `sample_res` use the topic `RDK.MODEL.PROVIDER1` over `tcp://127.0.0.1:10001`, with 2 s and 1 s timeouts.
- **Broker's part:** the same as UC-09; the broker cannot tell a data-model get from this.
- **Observed gaps:** the payload is the caller's: an rtMessage (a JSON object) or raw bytes.
- **Evidence:** rbus src/rtmessage/rtConnection.h:108-122, 159-173; src/rtmessage/rtConnection.c:894-1055, 1059-1199; sampleapps/rtmessage/sample_req.c:36-58; sampleapps/rtmessage/sample_res.c:27-64.

### UC-42 Events by topic, with aliases and listener expressions

**Outcome:** A client receives every event frame sent to a topic that matches its listener expression, and a listener can be reachable under extra topic names.

- **Actors:** sender; listener; broker.
- **Trigger:** `rtConnection_SendMessage(con, message, topic)` (fire and forget); `rtConnection_AddListener(con, expression, ...)`; `rtConnection_AddAlias(con, existing, alias)`.
- **Reference flow (C):**
  1. [listener] Register an expression. A SUBSCRIBE with no reply wanted: `{add:1, topic:<expression>, route_id:<id>}`.
  2. [listener] Optionally add an **alias**: another topic for the same route. This is a SUBSCRIBE **request**; the broker replies `{result}` (UC-05).
  3. [sender] Send one frame to a topic.
  4. [broker] Look up the topic in the tree and forward to each matching route in order.
  5. [listener, rtmessage] The client library picks the callback by the frame's `control_data` (the route id), not by matching the topic again.
- **Failure paths:** with no matching listener, a frame that is not a request is dropped silently.
- **Examples:** `sample_send` sends to `A.B.C` and `A.B.C.FOO.BAR`; `sample_recv` listens on `A.*.C` and `A.B.C.*`; `sample_super` has a mode for aliases, advisories and every discovery query; `rtsend` sends one frame from the command line.
- **Observed gaps:**
  - The routing tree's header says `*` is supported, but reading `getChildByName` finds no rule by which a tree node named `*` matches a concrete topic token. Only a tree node `{i}` matches an instance number, an `[alias]` or `*` **in a query**. So `A.*.C` in `sample_recv` appears to register a literal `*` node. This is a reading of the code, not a run (G19).
  - `>` is never used by a client and has no meaning in the tree; it is only a label in the broker's own route names.
- **Evidence:** rbus src/rtmessage/rtConnection.h:85-97, 188-240; src/rtmessage/rtConnection.c:1326-1366, 1451-1491, 1946-1952; src/rtmessage/rtRoutingTree.c:115-183, 231, 244-263, 654-672; src/rtmessage/rtRoutingTree.h:28-29; sampleapps/rtmessage/sample_send.c:36-64; sampleapps/rtmessage/sample_recv.c:63-65; sampleapps/rtmessage/sample_super.c:285, 462-594; sampleapps/rtmessage/rtsend.c:137-182.

## 11. Cross-cutting facts

### 11.1 What the broker does not do

| Not provided | Consequence (shown in) |
| --- | --- |
| Authentication or access control on normal traffic | Any client can register any topic, and the first registrant wins. UC-05, UC-38. |
| Per-client write queue, flow control, short-write retry | A slow reader may stall the broker (inferred from the write path, not run). UC-16. |
| Idle detection or keepalive | A silent client holds its routes until its socket errors. UC-07. |
| Signal handling | SIGTERM leaves stale files and gives clients no notice. UC-02. |
| Message persistence | Events and requests during an outage are lost. UC-08. |
| Client count limit | The constant exists but is never enforced; clients above the `select` descriptor limit are rejected instead. UC-01. |
| Rate limiting | The only limiter is a once-per-60-s throttle on one log line. UC-05. |
| Replies to diag commands | Callers cannot confirm the effect. (A `HELLO` handler exists but is unreachable, UC-04.) UC-34. |

Each "not provided" row is an absence, established by searching the broker sources for the relevant terms (`auth`, `acl`, `queue`, `EAGAIN`, `keepalive`, `signal(`, `sigaction`, `persist`, `RTMSG_MAX_CONNECTED_CLIENTS`, and similar) and finding none in src/rtmessage/rtrouted.c, rtrouteBase.c and rtrouteBase.h. The one place the write path is visible is src/rtmessage/rtrouted.c:576-597 and 785-801.

### 11.2 Limits and defaults that affect behaviour

| Item | Value | Where (rbus path:line) |
| --- | --- | --- |
| Handles per process | 16 | src/rbus/rbus_handle.h:46 |
| Topic or reply topic length | 255 chars plus NUL (256 buffer) | src/rtmessage/rtMessageHeader.h:31 |
| Registered expression length | under 128 printable ASCII chars | src/rtmessage/rtrouted.c:184-202 |
| Tree depth, tokens per expression | 32 tokens | src/rtmessage/rtRoutingTree.c:47-48 |
| Listener slots per client-library connection | 128 | src/rtmessage/rtConnection.c:65 |
| Callback queue before dropping requests | 25 | src/rtmessage/rtConnection.c:66, 1774-1783 |
| Broker read buffer | 8 KiB, grows for larger payloads | src/rtmessage/rtrouteBase.h:18; src/rtmessage/rtrouted.c:1764-1780 |
| Get / set / multi-set / wildcard get timeouts | 15 s / 15 s / 60 s / 120 s | src/rbus/rbus_handle.c:30-33 |
| Discovery and fire-and-forget timeout | 1 s | src/core/rbuscore.c:42 |
| Alias registration timeout | 6 s | src/rtmessage/rtConnection.c:1482 |
| Connect retries, interval | 3, 1 s | src/rtmessage/rtConnection.c:78-82, 396 |
| Reader reconnect interval | 5 s, forever | src/rtmessage/rtConnection.c:2024 |
| Subscribe retry | 1 s doubling to 60 s, budget 10 min | src/rbus/rbus_handle.h:32-33; src/rbus/rbus_asyncsubscribe.c:197-203 |
| Value-change poll | 2 s | src/rbus/rbus_handle.h:34 |
| Broker select timeout | 10 s | src/rtmessage/rtrouted.c:2106 |
| Route ids | listener ids from 10000; subscription ids from 3; inbox is 1; advisory is 2 | src/rtmessage/rtConnection.c:67, 248; src/rbus/rbus_subscriptions.c:129; src/core/rbuscore.h:34 |

### 11.3 Files and names

| Path | Writer | Purpose | Where (rbus path:line) |
| --- | --- | --- | --- |
| `/tmp/rtrouted` | broker | Default unix socket. | src/rtmessage/rtrouted.c:2076-2080; src/core/rbuscore.c:314 |
| `/tmp/rtrouted.pid` | broker | Single-instance lock. | src/rtmessage/rtrouted.c:1940-1953 |
| `/tmp/.rbus/<pid>_<componentId>` | each component | Liveness marker used by the subscription cache. | src/rbus/rbus.c:2977-2982, 3038-3045; src/rbus/rbus_subscriptions.c:627-638 |
| `/tmp/rbus_subs_<component>` | each provider | Subscription cache. | src/rbus/rbus_subscriptions.c:35; src/rbus/rbus_handle.h:31 |
| `/tmp/rtrouted_traffic_monitor` | broker | Traffic log. | src/rtmessage/rtrouted.c:615-695 |
| `/tmp/rbus_<prog>_timeout_{get,set,get_wildcard_query,setMulti}` | operator | Per-program timeout overrides, in seconds. | src/rbus/rbus_handle.c:256-289 |
| `/etc/rtrouted.conf` | operator | Broker config (JSON: `listeners[].uri`, `log_level`, `spake2plus`). | src/rtmessage/rtrouted.c:286-413, 1921, 2066-2090 |
| `/etc/rbus_client.conf` | operator | Client broker address. | src/core/rbuscore.c:520-559 |
| `/nvram/rbus_disable` | operator | Disables rbus for clients (some builds). | src/core/rbuscore.c:2329-2347 |
| `/nvram/rtrouted_traffic_monitor` | operator | Enables the traffic monitor at start. | src/rtmessage/rtrouted.c:2092-2093 |
| `/tmp/rbus_stopped` | init | Written on broker stop; watched by the monitor unit. | conf/rbus.service:26; conf/rbus_monitor.path:4-9 |

### 11.4 Which layer owns what

This table is a summary of section 0.4 and the use cases above, not a separately cited fact.

| Concern | rtmessage | rbuscore | rbus |
| --- | --- | --- | --- |
| Frames, sequence numbers, request/response matching | yes | | |
| Reconnect and listener replay | yes | | |
| Route registration, aliases | message | calls | calls |
| RPC envelope (get, set, rpc, subscribe) | | yes | |
| Event fan-out to subscribers | | yes (core) | yes (library state) |
| Element tree, tables, handlers | | | yes |
| Typed values, properties, filters | | | yes |
| Subscriptions, cache, value-change, interval | | | yes |
| Sessions, timeouts | | | yes |
| Routing, bounce, advisories, discovery, diag | broker | | |

### 11.5 Programs that read broker-visible behaviour

These are the first places a change to the broker's observable behaviour would show. Part 3 should
turn them into the contract tests. The unit tests listed under bounce and discovery run against a
real broker; two files named in the investigation (`unittests/rbusMessageTest.cpp`, `sampleapps/message/`) are not built.

| Behaviour | Programs that read it |
| --- | --- |
| Undeliverable bounce | test/rbus/consumer/methods.c:324-330; unittests/rbusApiNegTest.cpp:967-968; unittests/rbusConsumer.cpp:481, 555; unittests/rbusFunctionalityTest.cpp:134; sampleapps/consumer/rbusDmlBlockingConsumer.c:69-70; sampleapps/rtmessage/sample_req.c:46-49 |
| Advisory format | sampleapps/rtmessage/sample_super.c:580-581; unittests/rbus_unit_stresstest_server.cpp:1128-1160 (through src/core/rbuscore.c:1267-1299). No other program in test/, unittests/ or utils/ was found reading advisories (searched `RTMSG_ADVISE`, `rtAdvise`, `ADVISORY`). |
| SUBSCRIBE reply `{result}` | Read only by `rtConnection_AddAlias` (src/rtmessage/rtConnection.c:1482-1491), which `rbus_addElement` calls; see test/core/sample_event_server.c:112-121, test/core/loadtest.cpp:143, test/core/sample_wildcard_server.c:113-115, sampleapps/rtmessage/sample_super.c:569 |
| Discovery replies | sampleapps/rtmessage/sample_super.c:106, 156, 197, 243; test/core/sample_wildcard_client.c:57; test/core/test_obj_lookup.c:110; unittests/rbusApiNegTest.cpp:104, 116; unittests/rbusConsumer.cpp:859-895; unittests/rbus_unit_stresstest_server.cpp:177-183, 835-945 |

Programs that open the broker connection directly with `rtConnection_Create*`: unittests/rbus_unit_test_server.cpp:1093, 1111, 1128, 1141; src/rtmessage/rtsub.c:93; src/rtmessage/diag_probe.c:68; utils/dataProvider/dmProviderDatabase.cpp:68; utils/dataProvider/dmProviderHost.cpp:87.

## 12. Observed gaps, collected

G14 to G17 were found while porting the broker (M2) and have tests in this repo; their rows in `docs/PLAN.html` section 6 give the full reasoning, which was checked there against a C oracle where noted (that file is in this repo, not in the rbus tree). These are facts about the reference, not decisions. Part 2 decides the response to each; part 3
decides which a client may depend on.

| ID | Gap | Use cases | Effect on clients |
| --- | --- | --- | --- |
| G1 | Element routes are not restored after a broker restart. | UC-08 | Healthy providers look absent until they re-register. |
| G2 | Provider-side cleanup for a crashed subscriber is never wired (src/rbus/rbus.c:3253-3266, `#if 0`). | UC-25 | The provider keeps the subscription. It then probably publishes events nobody will receive (inferred, not run). |
| G3 | No ownership check on topic registration; first registrant wins. | UC-05, UC-38 | Any client can take over a name or `_RTROUTED.INBOX.SUBSCRIBE`. |
| G4 | The broker has no per-client write queue or flow control (the client library has a callback queue, UC-16, which is a different thing). | UC-16 | Head-of-line blocking; lost frames on short writes. |
| G5 | No signal handling or stop notice. | UC-02 | Stale files; clients learn of a stop from a read failure. |
| G6 | No idle detection. | UC-07 | A silent client keeps its routes. |
| G7 | Listener bind failure is ignored. | UC-01 | A broker with no listeners looks healthy. |
| G8 | One global session with no timeout. | UC-12 | A crashed holder blocks sessions. |
| G9 | Diag commands have no reply, and the `HELLO` handler is unreachable because its topic is never registered. | UC-34, UC-03, UC-04 | A caller cannot confirm a diag effect. |
| G10 | Two of four discovery replies lack `result`. | Group F | Client must special-case. |
| G11 | The subscription cache is in `/tmp`, in a file named by component; whether a subscriber is alive is judged by its pid. | UC-24 | Lost on reboot; a reused pid can look alive. |
| G12 | The documented value-change period differs from the code. | UC-21 | Consumers may expect the wrong rate. |
| G13 | `-d` and `-r` behave differently from their help text (-d: src/rtmessage/rtrouted.c:176, 2014-2016; -r: help at 178, but the route is never added to the tree and its handler writes the traffic-monitor file, 625, 2026-2033); the client limit is not enforced (src/rtmessage/rtrouteBase.h:15); the listener array can overflow (rtrouted.c:2012). | UC-01 | Operator surprise. |
| G14 | A frame with an empty payload is never dispatched; that client's stream appears to stall. After the header is read with no payload bytes remaining, the early return at src/rtmessage/rtrouted.c:1663 runs before the switch that dispatches (1789), and the dispatch case is reached only after a `recv`. | Wire level | The Rust broker already diverges (D1). |
| G15 | Removing a route that was added more than once to `_RTROUTED.ADVISORY` drops one entry and leaves the rest pointing at a freed route. | UC-05, UC-07 | Memory-safety defect (D15; src/rtmessage/rtRoutingTree.c:384). |
| G16 | Dispatch walks a route list that a SUBSCRIBE handler can change, and can follow recycled list items. | UC-05 | Memory-safety defect (D16; src/rtmessage/rtRoutingTree.c:107-112, 382-389). |
| G17 | A truncated request body is parsed from a read buffer that is not cleared, so bytes of an earlier frame can complete it. | Wire level | Behaviour depends on earlier traffic (D17; src/rtmessage/rtMessage.c:107-127, src/rtmessage/rtrouted.c:1613-1619, 1785-1804). |
| G18 | The `rbusMessage_*` pub/sub header is not installed, its samples are not built and its unit test is not built (src/rbus/rbus_message.h; src/rbus/CMakeLists.txt:57; sampleapps/CMakeLists.txt; unittests/CMakeLists.txt:80-105). The public raw-data events still use the same routing (src/rbus/rbus.c:5250-5256). | UC-40 | The routing is part of the v1 contract; direct use of the private API is unknown. |
| G19 | Listener expressions containing `*` appear to register a literal `*` node; only `{i}` table nodes match `*` in a query (src/rtmessage/rtRoutingTree.c:231, 256). Read, not run. | UC-42 | The `A.*.C` sample may not behave as its author expected. |

## 13. Open questions for part 2 (component design)

1. Should the broker restore element routes itself after a restart (for example by asking clients to re-announce), or should the client library re-register (G1)?
2. Should the broker enforce ownership of names (G3)? What would a client that relies on today's behaviour lose?
3. What should happen to a client whose write queue is full: disconnect (the plan's current rule), or drop frames and tell it (G4)?
4. Is the single-session model (G8) a contract clients depend on, or an accident?
5. Which gaps are the broker's to fix, and which belong in the client library (G2, G11, G12)? The Rust broker repo cannot change the C client library, but `rbus-rs` can.
6. Does the Rust design need to serve C clients unchanged for every use case here, or only for the ones real deployments use? Part 3 needs evidence from the recorded fixtures and from the target platforms.
7. Does any deployment call the raw-topic API directly (UC-40 to UC-42)? The routing itself is needed either way, because the public raw-data events use it (UC-40).

## 14. What this document has not covered

- The wire format itself (part 3) and the Rust crate design (part 4).
- Value types, object and property encodings (`rbus_value.h`, `rbus_object.h`, `rbus_property.h`), raw-data subscribe, and OpenTelemetry trace context. They are named here but not described.
- Build-time variants: round-trip timing, benchmarking, RDK logger, desktop mode.
- `utils/dataProvider`, `rtsub` and the code generator under `utils/codegen`. They are named as raw-topic or provider users but were not read.
- Behaviour under a real C broker run. Nothing here was observed at run time.
