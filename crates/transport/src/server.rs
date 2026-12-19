//! The transport server: one core task owning admission, the client table,
//! listeners and stop. It is the only caller of `Handler::handle`.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use rbus_transport_api::{
    Action, ClientId, CloseReason, Event, EventKind, Handler, Peer, Timestamp,
};
use rbus_wire::frame::RawFrame;
use tokio::{
    io,
    sync::{mpsc, mpsc::error::TrySendError, oneshot},
    task::{AbortHandle, Id, JoinError, JoinSet},
    time::{Instant, sleep, timeout_at},
};

use crate::{
    Bound, BuildError, Clock, Config, ListenError, Notice, Registry, Retry, ServerHandle, Sink,
    Stream, StreamKind,
    conn::{frame_cost, read_task, write_task},
    handle::Control,
    lifecycle::Lifecycle,
    message::{Inbound, TaskExit},
    queue::QueueLimit,
    retry::{BindRetry, Next},
};

/// Capacity of the single bounded FIFO shared by every listener and client.
const INBOUND_CAPACITY: usize = 1024;
/// Pause after a listener accept failure before accepting again (D25).
const ACCEPT_ERROR_DELAY: Duration = Duration::from_millis(100);

/// Builds a [`Server`] from a [`Config`] and a stream-kind [`Registry`].
pub struct Builder {
    config: Config,
    registry: Registry,
    clock: Option<Clock>,
}

impl Builder {
    /// Creates a builder for the given limits and stream kinds.
    pub fn new(config: Config, registry: Registry) -> Self {
        Self {
            config,
            registry,
            clock: None,
        }
    }

    /// Sets the clock that stamps `Event::now`. The default counts monotonic
    /// milliseconds since the server was built, from one `tokio` instant.
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Validates the configuration and wires the handler and sink into a
    /// server and its control handle.
    pub fn build<H: Handler, S: Sink<H::Effect>>(
        self,
        handler: H,
        sink: S,
    ) -> Result<(Server<H, S>, ServerHandle), BuildError> {
        self.config.validate()?;
        let start = Instant::now();
        let clock = self.clock.unwrap_or_else(|| {
            Box::new(move || {
                Timestamp(u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX))
            })
        });
        let (sender, control) = mpsc::unbounded_channel();
        Ok((
            Server {
                config: self.config,
                registry: self.registry,
                handler,
                sink,
                clock,
                control,
            },
            ServerHandle { sender },
        ))
    }
}

/// A built transport server. [`Server::run`] returns once it has stopped.
pub struct Server<H: Handler, S: Sink<H::Effect>> {
    config: Config,
    registry: Registry,
    handler: H,
    sink: S,
    clock: Clock,
    control: mpsc::UnboundedReceiver<Control>,
}

impl<H: Handler, S: Sink<H::Effect>> Server<H, S> {
    /// Runs the server until it is stopped; returns after every listener and
    /// connection task has ended and every socket file was removed.
    ///
    /// The future is `Send`, so the server can run on any multi-thread
    /// runtime; the core state still has one owner, the run task.
    ///
    /// The future must be polled to completion for the server to end cleanly.
    /// Dropping or aborting it skips the stop path: the `Closed` callbacks of
    /// any remaining clients are not delivered and bound socket files are not
    /// removed. Only [`ServerHandle::stop`] or an [`Action::Stop`] ends the
    /// server cleanly.
    pub async fn run(self) {
        let Self {
            config,
            registry,
            handler,
            sink,
            clock,
            control,
        } = self;
        let (inbound, inbound_rx) = mpsc::channel(INBOUND_CAPACITY);
        let mut run = Run {
            config,
            registry,
            handler,
            sink,
            clock,
            inbound,
            inbound_rx: Some(inbound_rx),
            control: Some(control),
            conns: JoinSet::new(),
            listeners: JoinSet::new(),
            clients: HashMap::new(),
            roles: HashMap::new(),
            next_id: 0,
            pending_closed: VecDeque::new(),
            stopping: false,
        };
        run.drive().await;
    }
}

/// The run loop's state. One task owns all of it.
struct Run<H: Handler, S: Sink<H::Effect>> {
    config: Config,
    registry: Registry,
    handler: H,
    sink: S,
    clock: Clock,
    /// Kept by the run loop so the inbound channel never closes while it runs.
    inbound: mpsc::Sender<Inbound>,
    inbound_rx: Option<mpsc::Receiver<Inbound>>,
    control: Option<mpsc::UnboundedReceiver<Control>>,
    /// Reader and writer tasks of every admitted client.
    conns: JoinSet<TaskExit>,
    /// One task per bound or pending listener.
    listeners: JoinSet<()>,
    clients: HashMap<ClientId, Client>,
    /// Task id to its client and role, for panic attribution.
    roles: HashMap<Id, (ClientId, Role)>,
    next_id: u64,
    /// Clients whose first close cause awaits `Closed` delivery, in order.
    pending_closed: VecDeque<ClientId>,
    stopping: bool,
}

/// The run loop's bookkeeping for one admitted client.
struct Client {
    lifecycle: Lifecycle,
    queue: QueueLimit,
    sender: Option<mpsc::Sender<RawFrame>>,
    reader: Option<AbortHandle>,
    writer: Option<AbortHandle>,
    close: Option<oneshot::Sender<Instant>>,
}

/// Which connection task an id belongs to.
enum Role {
    Reader,
    Writer,
}

impl<H: Handler, S: Sink<H::Effect>> Run<H, S> {
    /// Takes external events until a stop, then runs the one stop path.
    async fn drive(&mut self) {
        loop {
            tokio::select! {
                biased;
                // The branch expression is built on every poll even when the
                // branch is disabled, so it must not touch `self.control`
                // through `expect`: once it is `None`, this awaits forever.
                request = async {
                    match self.control.as_mut() {
                        Some(control) => control.recv().await,
                        None => std::future::pending().await,
                    }
                } =>
                {
                    match request {
                        Some(Control::Listen { uri, retry, reply }) => {
                            self.on_listen(uri, retry, Some(reply));
                        }
                        Some(Control::Stop) => self.stopping = true,
                        // Every handle is gone; disable the branch instead of
                        // spinning on a closed channel.
                        None => self.control = None,
                    }
                }
                joined = self.conns.join_next_with_id(), if !self.conns.is_empty() => {
                    self.note_conn_exit(joined);
                }
                joined = self.listeners.join_next_with_id(), if !self.listeners.is_empty() => {
                    // Listener tasks only leave the set at stop; their exits
                    // carry no event.
                    let _ = joined;
                }
                inbound = self.inbound_rx.as_mut().expect("the inbound receiver outlives the run loop").recv() => {
                    match inbound.expect("the server keeps an inbound sender, so the channel never closes while it runs") {
                        Inbound::Accepted { stream, peer } => self.on_accepted(stream, peer),
                        Inbound::Frame { client, frame } => self.on_frame(client, frame),
                        Inbound::ReadEnd { client, reason } => {
                            self.close(client, reason);
                        }
                        Inbound::WriteFailed { client } => {
                            self.close(client, CloseReason::WriteError);
                        }
                        Inbound::Notice(notice) => self.sink.notice(notice),
                    }
                }
            }
            if self.stopping {
                break;
            }
            // Closed events caused by this batch are delivered, and their
            // actions applied, before any further external event is taken.
            self.drain_closed();
            if self.stopping {
                break;
            }
        }
        self.shut_down().await;
    }

    /// Handles one accepted stream: refusal, or admission with `Connected`
    /// handled before the connection tasks exist.
    fn on_accepted(&mut self, stream: Box<dyn Stream>, peer: Peer) {
        // rbus src/rtmessage/rtrouted.c:1869-1872 accepts a connection over
        // the descriptor limit and closes it at once, without registering it:
        // such a stream is never admitted and gets neither Connected nor
        // Closed.
        //
        // The client table alone undercounts: a client whose Closed has been
        // delivered is gone from the table while its writer may still be
        // draining, and those drainers would be unbounded. The writer tasks
        // still alive therefore cap admission at twice max_clients as well;
        // with no drainers the table check alone binds, and a slot is free
        // again as soon as a client's Closed is delivered.
        let writers = self
            .roles
            .values()
            .filter(|(_, role)| matches!(role, Role::Writer))
            .count();
        if self.clients.len() >= self.config.max_clients
            || writers >= self.config.max_clients.saturating_mul(2)
        {
            drop(stream);
            self.sink.notice(Notice::ClientRefused {
                ident: peer_ident(&peer),
            });
            return;
        }
        self.next_id = self
            .next_id
            .checked_add(1)
            .expect("client ids never overflow in practice");
        let client = ClientId(self.next_id);
        let ident = ident_for(client, &peer);
        let (sender, frames) = mpsc::channel(self.config.queue_frames);
        let (close, close_rx) = oneshot::channel();
        let queue = QueueLimit::new(self.config.queue_frames, self.config.queue_bytes);
        self.clients.insert(
            client,
            Client {
                lifecycle: Lifecycle::new(),
                queue: queue.clone(),
                sender: Some(sender),
                reader: None,
                writer: None,
                close: Some(close),
            },
        );
        // Connected is handled before reader and writer start, so its sends
        // already have a queue and its disconnects have tasks to abort.
        let now = (self.clock)();
        let actions = self.handler.handle(Event {
            now,
            kind: EventKind::Connected {
                client,
                peer,
                ident,
            },
        });
        let (read_half, write_half) = io::split(stream);
        let reader = self.conns.spawn(read_task(
            read_half,
            client,
            self.inbound.clone(),
            self.config.max_payload,
        ));
        let writer = self.conns.spawn(write_task(
            write_half,
            client,
            frames,
            queue,
            self.inbound.clone(),
            close_rx,
        ));
        self.roles.insert(reader.id(), (client, Role::Reader));
        self.roles.insert(writer.id(), (client, Role::Writer));
        let entry = self
            .clients
            .get_mut(&client)
            .expect("the entry was inserted before Connected");
        entry.reader = Some(reader);
        entry.writer = Some(writer);
        self.apply(actions);
    }

    /// Handles one frame of an open client; anything else is discarded.
    fn on_frame(&mut self, client: ClientId, frame: RawFrame) {
        if !self
            .clients
            .get(&client)
            .is_some_and(|entry| entry.lifecycle.is_open())
        {
            return;
        }
        let now = (self.clock)();
        let actions = self.handler.handle(Event {
            now,
            kind: EventKind::Frame { client, frame },
        });
        self.apply(actions);
    }

    /// Applies one batch of actions in order. A `Stop` discards the rest.
    fn apply(&mut self, actions: Vec<Action<H::Effect>>) {
        for action in actions {
            if self.stopping {
                break;
            }
            match action {
                Action::Send { client, frame } => {
                    // Sends to an unknown or closing client are dropped
                    // silently; a queue that refuses the frame, or a full
                    // write queue, closes the client. A closed write queue is
                    // dropped silently as well: its writer has already ended,
                    // so the close belongs to that writer's WriteFailed or
                    // task-exit event, which is still on its way here.
                    let refused = match self.clients.get_mut(&client) {
                        Some(entry) if entry.lifecycle.is_open() => enqueue(entry, frame),
                        _ => false,
                    };
                    if refused {
                        self.close(client, CloseReason::QueueFull);
                    }
                }
                Action::Disconnect { client } => {
                    self.close(client, CloseReason::Disconnected);
                }
                // An action listener has no caller waiting for a reply.
                Action::Listen { uri } => self.on_listen(uri, Retry::Bounded, None),
                Action::Stop => self.stopping = true,
                Action::Effect(effect) => self.sink.effect(effect),
            }
        }
    }

    /// Records the first close cause and transitions the writer: the reader is
    /// aborted, the queue detached, and a flushing writer is given its drain
    /// deadline while a non-flushing one is aborted. Returns whether this call
    /// was the first cause.
    fn close(&mut self, client: ClientId, reason: CloseReason) -> bool {
        let Some(entry) = self.clients.get_mut(&client) else {
            return false;
        };
        let Some(closing) = entry.lifecycle.cause(reason) else {
            return false;
        };
        if let Some(reader) = entry.reader.as_ref() {
            reader.abort();
        }
        entry.sender = None;
        if closing.flush {
            // Queued frames keep draining until the deadline; the writer
            // stays in the JoinSet after its entry is gone.
            let deadline = Instant::now() + self.config.drain_timeout;
            if let Some(close) = entry.close.take() {
                let _ = close.send(deadline);
            }
        } else {
            if let Some(writer) = entry.writer.as_ref() {
                writer.abort();
            }
            entry.close = None;
        }
        self.pending_closed.push_back(client);
        true
    }

    /// Delivers the `Closed` events queued by the batch just applied, in
    /// order, until the queue is empty or a stop is requested.
    fn drain_closed(&mut self) {
        while !self.stopping {
            let Some(client) = self.pending_closed.pop_front() else {
                return;
            };
            let Some(entry) = self.clients.get_mut(&client) else {
                continue;
            };
            let Some(reason) = entry.lifecycle.deliver_closed() else {
                continue;
            };
            let now = (self.clock)();
            let actions = self.handler.handle(Event {
                now,
                kind: EventKind::Closed { client, reason },
            });
            self.apply(actions);
            self.clients.remove(&client);
        }
    }

    /// Resolves a listen request. An unknown scheme is refused at once; a
    /// known one becomes a listener task that reports through the inbound
    /// channel, so only the run loop touches the sink.
    fn on_listen(
        &mut self,
        uri: String,
        retry: Retry,
        reply: Option<oneshot::Sender<Result<Bound, ListenError>>>,
    ) {
        let (kind, address) = {
            let Some((kind, address)) = self.registry.resolve(&uri) else {
                let error = ListenError::UnknownScheme(uri.clone());
                self.sink.notice(Notice::BindFailed {
                    uri,
                    error: error.to_string(),
                });
                if let Some(reply) = reply {
                    let _ = reply.send(Err(error));
                }
                return;
            };
            (kind, address.to_owned())
        };
        let reply = reply.unwrap_or_else(|| oneshot::channel::<Result<Bound, ListenError>>().0);
        self.listeners.spawn(listen_task(
            kind,
            uri,
            address,
            retry,
            reply,
            self.inbound.clone(),
        ));
    }

    /// Attributes one connection-task exit. A panic becomes a read or write
    /// error for its client; normal and cancelled exits are ignored, since
    /// the task itself reported anything worth reporting.
    fn note_conn_exit(&mut self, joined: Option<Result<(Id, TaskExit), JoinError>>) {
        match joined {
            Some(Ok((id, _))) => {
                self.roles.remove(&id);
            }
            Some(Err(error)) => {
                let Some((client, role)) = self.roles.remove(&error.id()) else {
                    return;
                };
                if !error.is_panic() {
                    return;
                }
                let reason = match role {
                    Role::Reader => CloseReason::ReadError,
                    Role::Writer => CloseReason::WriteError,
                };
                self.sink.notice(Notice::TaskFailed { client });
                self.close(client, reason);
            }
            None => {}
        }
    }

    /// The one stop path, from `Control::Stop` or `Action::Stop`: cancel
    /// binds and accepts, deliver every remaining `Closed`, and bound the
    /// whole shutdown by one drain deadline.
    async fn shut_down(&mut self) {
        // Cancel binds and accepts, then wait for the acceptors to drop so
        // bound unix socket files are removed before run returns.
        self.listeners.shutdown().await;
        // Dropping the control receiver turns pending listen requests into
        // Stopped: their reply senders are dropped with them.
        self.control = None;
        // Dropping the inbound receiver drops unregistered streams and
        // undispatched frames; tasks blocked on sending fail and end.
        self.inbound_rx = None;
        let deadline = Instant::now() + self.config.drain_timeout;
        let mut remaining: Vec<ClientId> = self.clients.keys().copied().collect();
        remaining.sort_unstable();
        for client in remaining {
            let Some(entry) = self.clients.get_mut(&client) else {
                continue;
            };
            // Open clients get Stopping, which flushes; a client already
            // closing keeps the cause recorded at its first close.
            if entry.lifecycle.cause(CloseReason::Stopping).is_some() {
                if let Some(reader) = entry.reader.as_ref() {
                    reader.abort();
                }
                entry.sender = None;
                if let Some(close) = entry.close.take() {
                    let _ = close.send(deadline);
                }
            }
            if let Some(reason) = entry.lifecycle.deliver_closed() {
                let now = (self.clock)();
                let actions = self.handler.handle(Event {
                    now,
                    kind: EventKind::Closed { client, reason },
                });
                // From a stop-time Closed, only effects are applied.
                for action in actions {
                    if let Action::Effect(effect) = action {
                        self.sink.effect(effect);
                    }
                }
            }
            self.clients.remove(&client);
        }
        // Wait for draining writers until the shared deadline, then abort the
        // rest and wait until every connection task is gone.
        let drained = timeout_at(deadline, async {
            while self.conns.join_next().await.is_some() {}
        })
        .await
        .is_ok();
        if !drained {
            self.conns.shutdown().await;
        }
    }
}

/// Hands one frame to one client's write queue and returns whether the client
/// must be closed with `QueueFull`.
///
/// A writer that has already ended is checked first and the frame is dropped
/// silently: its failed write left the frame's reservation outstanding, so a
/// full-looking queue here is a leftover of that failure, not overload. The
/// close belongs to that writer's `WriteFailed` or task-exit event, which is
/// still on its way to the run loop.
///
/// Both refusals from a live writer — the queue limit and a full write queue
/// — are overload and close the client. A write queue that closes between
/// the check and the send is dropped like an ended writer.
fn enqueue(entry: &mut Client, frame: RawFrame) -> bool {
    if entry
        .sender
        .as_ref()
        .is_none_or(|sender| sender.is_closed())
    {
        return false;
    }
    let cost = frame_cost(&frame);
    if !entry.queue.try_admit(cost) {
        // The writer may have ended since the first check, leaving reservations outstanding.
        return entry
            .sender
            .as_ref()
            .is_some_and(|sender| !sender.is_closed());
    }
    match entry.sender.as_ref() {
        Some(sender) => match sender.try_send(frame) {
            Ok(()) => false,
            Err(TrySendError::Full(_)) => {
                entry.queue.release(cost);
                true
            }
            Err(TrySendError::Closed(_)) => {
                entry.queue.release(cost);
                false
            }
        },
        // No writer holds the queue: same as a closed one.
        None => {
            entry.queue.release(cost);
            false
        }
    }
}

/// Formats a client's log ident as the C broker does.
fn ident_for(client: ClientId, peer: &Peer) -> String {
    // rbus src/rtmessage/rtrouted.c:1832-1848 formats the ident as
    // "<remote_address>:<port>/<fd>", and rtSocketStorage_ToString
    // (rbus src/rtmessage/rtSocket.c:120-143) renders the IPv4 address for
    // TCP and "unix://<path>" with port 0 for Unix. The server-assigned
    // client id stands in for C's fd, which is a descriptor-table index.
    match peer {
        Peer::Tcp { addr } => format!("{addr}/{}", client.0),
        Peer::Unix { .. } => format!("unix://:0/{}", client.0),
        Peer::Local => format!("mem://:0/{}", client.0),
    }
}

/// The peer part alone, for a stream refused before it has a client id.
fn peer_ident(peer: &Peer) -> String {
    match peer {
        Peer::Tcp { addr } => addr.to_string(),
        Peer::Unix { .. } => "unix://".to_owned(),
        Peer::Local => "mem://".to_owned(),
    }
}

/// Binds one listener and accepts from it forever, reporting everything
/// through the inbound channel so that only the run loop touches the sink.
async fn listen_task(
    kind: Arc<dyn StreamKind>,
    uri: String,
    address: String,
    policy: Retry,
    reply: oneshot::Sender<Result<Bound, ListenError>>,
    inbound: mpsc::Sender<Inbound>,
) {
    let mut retry = BindRetry::new(policy);
    let mut acceptor = loop {
        match kind.bind(&address).await {
            Ok(acceptor) => break acceptor,
            Err(failure) => {
                let error = failure.error.to_string();
                match retry.failed(failure.retryable) {
                    Next::GiveUp => {
                        let notice = Inbound::Notice(Notice::BindFailed {
                            uri: uri.clone(),
                            error: error.clone(),
                        });
                        if inbound.send(notice).await.is_err() {
                            return;
                        }
                        let _ = reply.send(Err(ListenError::Bind { uri, error }));
                        return;
                    }
                    Next::RetryAfter { delay, remaining } => {
                        let notice = Inbound::Notice(Notice::BindRetry {
                            uri: uri.clone(),
                            error,
                            remaining,
                        });
                        if inbound.send(notice).await.is_err() {
                            return;
                        }
                        sleep(delay).await;
                    }
                }
            }
        }
    };
    let local = acceptor.local_address();
    let notice = Inbound::Notice(Notice::Bound {
        uri: uri.clone(),
        local: local.clone(),
    });
    if inbound.send(notice).await.is_err() {
        return;
    }
    let _ = reply.send(Ok(Bound {
        uri: uri.clone(),
        local: local.clone(),
    }));
    loop {
        match acceptor.accept().await {
            Ok((stream, peer)) => {
                let accepted = Inbound::Accepted { stream, peer };
                if inbound.send(accepted).await.is_err() {
                    return;
                }
            }
            Err(error) => {
                // D25: report and wait rather than spin or die.
                let notice = Inbound::Notice(Notice::AcceptError {
                    uri: uri.clone(),
                    error: error.to_string(),
                });
                if inbound.send(notice).await.is_err() {
                    return;
                }
                sleep(ACCEPT_ERROR_DELAY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Acceptor, BindError, BoxFuture};
    use bytes::Bytes;
    use rbus_wire::frame::{Flags, Header, RawHeader};
    use std::{
        collections::VecDeque,
        pin::Pin,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };
    use tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex},
        task::JoinHandle,
        time::timeout,
    };

    /// One batch of handler actions in the tests.
    type Actions = Vec<Action<String>>;
    /// Scripted handler behaviour for each event kind.
    type ConnectedFn = Arc<dyn Fn(ClientId) -> Actions + Send + Sync>;
    /// Scripted handler behaviour for each frame, given its client and frame.
    type FrameFn = Arc<dyn Fn(ClientId, &RawFrame) -> Actions + Send + Sync>;
    /// Scripted handler behaviour for each close, given its client and reason.
    type ClosedFn = Arc<dyn Fn(ClientId, CloseReason) -> Actions + Send + Sync>;

    fn frame(seq: u32, topic: &str, payload: &[u8]) -> RawFrame {
        RawFrame::new(
            RawHeader::from(&Header::new(seq, Flags::NONE, topic, "")),
            Bytes::copy_from_slice(payload),
        )
    }

    fn tcp_peer(port: u16) -> Peer {
        Peer::Tcp {
            addr: format!("127.0.0.1:{port}").parse().unwrap(),
        }
    }

    #[test]
    fn local_peer_idents() {
        let peer = Peer::Local;
        assert_eq!(ident_for(ClientId(7), &peer), "mem://:0/7");
        assert_eq!(peer_ident(&peer), "mem://");
    }

    // ---- scripted stream kind --------------------------------------------

    /// Scripted bind results and accepted streams, without any socket.
    #[derive(Clone, Default)]
    struct Script {
        binds: Arc<Mutex<VecDeque<BindStep>>>,
        accepts: Arc<Mutex<VecDeque<AcceptStep>>>,
    }

    enum BindStep {
        Fail { retryable: bool },
        Ok,
    }

    enum AcceptStep {
        Fail,
        Stream(Box<dyn Stream>, Peer),
    }

    impl Script {
        fn bind_ok(&self) {
            self.binds.lock().unwrap().push_back(BindStep::Ok);
        }
        fn bind_fail(&self, retryable: bool) {
            self.binds
                .lock()
                .unwrap()
                .push_back(BindStep::Fail { retryable });
        }
        fn accept_fail(&self) {
            self.accepts.lock().unwrap().push_back(AcceptStep::Fail);
        }
        /// Feeds the server one in-memory stream and returns the peer's end.
        fn client(&self, peer: Peer, buffer: usize) -> DuplexStream {
            let (test_end, server_end) = duplex(buffer);
            self.accepts
                .lock()
                .unwrap()
                .push_back(AcceptStep::Stream(Box::new(server_end), peer));
            test_end
        }
        /// Feeds the server a stream whose reads always panic.
        fn panicking_client(&self, peer: Peer) -> DuplexStream {
            let (test_end, server_end) = duplex(4096);
            self.accepts.lock().unwrap().push_back(AcceptStep::Stream(
                Box::new(PanickingStream { inner: server_end }),
                peer,
            ));
            test_end
        }
    }

    struct ScriptedKind {
        steps: Script,
    }

    impl StreamKind for ScriptedKind {
        fn scheme(&self) -> &'static str {
            "test"
        }
        fn bind<'a>(
            &'a self,
            _address: &'a str,
        ) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>> {
            let steps = self.steps.clone();
            Box::pin(async move {
                let step = steps.binds.lock().unwrap().pop_front();
                match step {
                    Some(BindStep::Fail { retryable }) => Err(BindError {
                        error: std::io::Error::other("scripted bind"),
                        retryable,
                    }),
                    Some(BindStep::Ok) => {
                        Ok(Box::new(ScriptedAcceptor { steps }) as Box<dyn Acceptor>)
                    }
                    None => Err(BindError {
                        error: std::io::Error::other("no scripted bind"),
                        retryable: false,
                    }),
                }
            })
        }
        fn connect<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::io::Result<Box<dyn Stream>>> {
            Box::pin(async { Err(std::io::Error::other("connect is not scripted")) })
        }
    }

    struct ScriptedAcceptor {
        steps: Script,
    }

    impl Acceptor for ScriptedAcceptor {
        fn local_address(&self) -> String {
            "test://local".into()
        }
        fn accept(&mut self) -> BoxFuture<'_, std::io::Result<(Box<dyn Stream>, Peer)>> {
            let steps = self.steps.clone();
            Box::pin(async move {
                let step = steps.accepts.lock().unwrap().pop_front();
                match step {
                    Some(AcceptStep::Fail) => Err(std::io::Error::other("scripted accept")),
                    Some(AcceptStep::Stream(stream, peer)) => Ok((stream, peer)),
                    None => std::future::pending().await,
                }
            })
        }
    }

    /// A stream whose first read panics, like a broken codec would.
    struct PanickingStream {
        inner: DuplexStream,
    }

    impl AsyncRead for PanickingStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            panic!("scripted reader panic")
        }
    }

    impl AsyncWrite for PanickingStream {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    // ---- recording handler, sink and log ----------------------------------

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<String>>>);

    impl Log {
        fn record(&self, entry: impl Into<String>) {
            self.0.lock().unwrap().push(entry.into());
        }
        fn entries(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
        fn index_of(&self, entry: &str) -> usize {
            self.0
                .lock()
                .unwrap()
                .iter()
                .position(|e| e == entry)
                .unwrap_or_else(|| panic!("missing log entry {entry:?}"))
        }
        fn count(&self, prefix: &str) -> usize {
            self.0
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.starts_with(prefix))
                .count()
        }
    }

    /// Waits until the log holds an entry containing `needle`.
    async fn eventually(log: &Log, needle: &str) {
        for _ in 0..500 {
            if log.entries().iter().any(|e| e.contains(needle)) {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
        panic!("never saw {needle:?}; log:\n{:#?}", log.entries());
    }

    /// Waits until the log holds `want` entries starting with `prefix`.
    async fn eventually_count(log: &Log, prefix: &str, want: usize) {
        for _ in 0..500 {
            if log.count(prefix) >= want {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
        panic!("never saw {want} x {prefix:?}; log:\n{:#?}", log.entries());
    }

    struct TestHandler {
        log: Log,
        on_connected: ConnectedFn,
        on_frame: FrameFn,
        on_closed: ClosedFn,
    }

    impl Handler for TestHandler {
        type Effect = String;

        fn handle(&mut self, event: Event) -> Actions {
            match event.kind {
                EventKind::Connected { client, ident, .. } => {
                    self.log.record(format!("connected:{}:{ident}", client.0));
                    (self.on_connected)(client)
                }
                EventKind::Frame { client, frame } => {
                    self.log
                        .record(format!("frame:{}:{}", client.0, frame.header.seq));
                    (self.on_frame)(client, &frame)
                }
                EventKind::Closed { client, reason } => {
                    self.log.record(format!("closed:{}:{reason:?}", client.0));
                    (self.on_closed)(client, reason)
                }
            }
        }
    }

    struct TestSink {
        log: Log,
    }

    impl Sink<String> for TestSink {
        fn effect(&mut self, effect: String) {
            self.log.record(format!("effect:{effect}"));
        }
        fn notice(&mut self, notice: Notice) {
            self.log.record(format!("notice:{notice:?}"));
        }
    }

    // ---- harness ----------------------------------------------------------

    struct Harness {
        log: Log,
        script: Script,
        handle: ServerHandle,
        task: JoinHandle<()>,
    }

    fn harness(
        config: Config,
        on_connected: impl Fn(ClientId) -> Actions + Send + Sync + 'static,
        on_frame: impl Fn(ClientId, &RawFrame) -> Actions + Send + Sync + 'static,
        on_closed: impl Fn(ClientId, CloseReason) -> Actions + Send + Sync + 'static,
    ) -> Harness {
        let log = Log::default();
        let script = Script::default();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ScriptedKind {
                steps: script.clone(),
            }))
            .unwrap();
        let handler = TestHandler {
            log: log.clone(),
            on_connected: Arc::new(on_connected),
            on_frame: Arc::new(on_frame),
            on_closed: Arc::new(on_closed),
        };
        let (server, handle) = Builder::new(config, registry)
            .build(handler, TestSink { log: log.clone() })
            .unwrap();
        Harness {
            log,
            script,
            handle,
            task: tokio::spawn(server.run()),
        }
    }

    impl Harness {
        /// Stops the server and waits for run to return, bounded by a timeout.
        async fn stop(self) {
            self.handle.stop().await;
            timeout(Duration::from_secs(10), self.task)
                .await
                .expect("stop did not return in time")
                .expect("the run task panicked");
        }
    }

    fn quiescent_config() -> Config {
        Config {
            drain_timeout: Duration::from_millis(50),
            ..Config::default()
        }
    }

    // ---- tests ------------------------------------------------------------

    #[tokio::test]
    async fn send_from_connected_is_delivered() {
        timeout(Duration::from_secs(10), async {
            let greeting = frame(1, "greet", b"hi");
            let send = greeting.clone();
            let h = harness(
                Config::default(),
                move |c| {
                    vec![Action::Send {
                        client: c,
                        frame: send.clone(),
                    }]
                },
                |_, _| vec![],
                |_, _| vec![],
            );
            h.script.bind_ok();
            let mut peer = h.script.client(tcp_peer(4142), 4096);
            let bound = h
                .handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            assert_eq!(
                bound,
                Bound {
                    uri: "test://addr".into(),
                    local: "test://local".into(),
                }
            );
            let expected = greeting.encode_unchecked().unwrap().to_vec();
            let mut seen = vec![0; expected.len()];
            peer.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, expected);
            eventually(&h.log, "connected:1:127.0.0.1:4142/1").await;
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn echo_round_trip() {
        timeout(Duration::from_secs(10), async {
            let h = harness(
                quiescent_config(),
                |_| vec![],
                |c, f| {
                    vec![Action::Send {
                        client: c,
                        frame: f.clone(),
                    }]
                },
                |_, _| vec![],
            );
            h.script.bind_ok();
            let mut peer = h.script.client(tcp_peer(4143), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            let echo = frame(7, "topic", b"payload");
            peer.write_all(&echo.encode_unchecked().unwrap())
                .await
                .unwrap();
            let expected = echo.encode_unchecked().unwrap().to_vec();
            let mut seen = vec![0; expected.len()];
            peer.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, expected);
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn dropping_every_handle_keeps_the_run_task_serving() {
        timeout(Duration::from_secs(10), async {
            let Harness {
                log,
                script,
                handle,
                task,
            } = harness(
                quiescent_config(),
                |_| vec![],
                |c, f| {
                    vec![Action::Send {
                        client: c,
                        frame: f.clone(),
                    }]
                },
                |_, _| vec![],
            );
            script.bind_ok();
            // The first accept fails, and each accept call checks the script
            // queue only once: the D25 retry after ACCEPT_ERROR_DELAY is what
            // admits the client queued below, after every handle is gone.
            script.accept_fail();
            let bound = handle.listen("test://addr", Retry::Bounded).await.unwrap();
            assert_eq!(bound.local, "test://local");
            // The only ServerHandle is gone: the control channel closes while
            // the server must keep serving.
            drop(handle);
            // Connect a client after the control channel closed and echo.
            let mut peer = script.client(tcp_peer(5015), 4096);
            let echo = frame(7, "topic", b"payload");
            peer.write_all(&echo.encode_unchecked().unwrap())
                .await
                .unwrap();
            let expected = echo.encode_unchecked().unwrap().to_vec();
            let mut seen = vec![0; expected.len()];
            timeout(Duration::from_secs(5), peer.read_exact(&mut seen))
                .await
                .expect("echo round trip stopped after every ServerHandle was dropped")
                .unwrap();
            assert_eq!(seen, expected);
            eventually(&log, "frame:1:7").await;
            // The run task neither finished nor panicked: it is still there.
            assert!(
                !task.is_finished(),
                "the run task ended once the control channel closed"
            );
            // Teardown: aborting a still-running task yields a cancelled exit,
            // never a panic.
            task.abort();
            let exit = task.await.unwrap_err();
            assert!(
                exit.is_cancelled(),
                "the run task had already ended: {exit}"
            );
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn one_connected_one_closed_first_cause_wins() {
        timeout(Duration::from_secs(10), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_ok();
            let p1 = h.script.client(tcp_peer(5001), 4096);
            let mut p2 = h.script.client(Peer::Unix { cred: None }, 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            // A clean end of stream is the first cause for client 1.
            drop(p1);
            eventually(&h.log, "closed:1:Eof").await;
            // A bad preamble is the first cause for client 2, even though its
            // stream then ends as well.
            p2.write_all(&[0, 0, 0, 2, 0, 32]).await.unwrap();
            drop(p2);
            eventually(&h.log, "closed:2:BadFrame").await;
            let log = h.log.clone();
            assert_eq!(log.count("connected:"), 2);
            assert_eq!(log.count("closed:"), 2);
            assert!(log.index_of("connected:1:127.0.0.1:5001/1") < log.index_of("closed:1:Eof"));
            assert!(log.index_of("connected:2:unix://:0/2") < log.index_of("closed:2:BadFrame"));
            h.stop().await;
            // The stop delivers nothing extra for already closed clients.
            assert_eq!(log.count("closed:"), 2);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn client_over_limit_is_refused_without_events() {
        timeout(Duration::from_secs(10), async {
            let mut config = quiescent_config();
            config.max_clients = 1;
            let h = harness(config, |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_ok();
            let _first = h.script.client(tcp_peer(5002), 4096);
            let mut second = h.script.client(tcp_peer(5003), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "connected:1:").await;
            // The refused stream never becomes a client and is dropped unread.
            eventually(&h.log, "ClientRefused { ident: \"127.0.0.1:5003\" }").await;
            let mut byte = [0; 1];
            let read = timeout(Duration::from_secs(2), second.read(&mut byte))
                .await
                .expect("the refused stream is dropped");
            assert_eq!(read.unwrap(), 0);
            assert_eq!(h.log.count("connected:"), 1);
            assert_eq!(h.log.count("closed:"), 0);
            let log = h.log.clone();
            h.stop().await;
            // The one admitted client gets exactly its Stopping close.
            assert_eq!(log.count("closed:"), 1);
            assert_eq!(log.count("closed:1:Stopping"), 1);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn draining_writers_count_against_the_client_limit() {
        timeout(Duration::from_secs(10), async {
            let mut config = quiescent_config();
            config.max_clients = 2;
            // Long enough that every draining writer below is still alive
            // when the last stream is accepted.
            config.drain_timeout = Duration::from_secs(2);
            let h = harness(
                config,
                |c| {
                    // One oversized send and a flushing close per client: the
                    // writer blocks mid-write on a peer that never reads and
                    // keeps draining after Closed has freed the table slot.
                    vec![
                        Action::Send {
                            client: c,
                            frame: frame(1, "big", &[0xa5; 2000]),
                        },
                        Action::Disconnect { client: c },
                    ]
                },
                |_, _| vec![],
                |_, _| vec![],
            );
            h.script.bind_ok();
            // Every peer keeps its end open and never reads.
            let mut peers = Vec::new();
            for port in 5020..5025 {
                peers.push(h.script.client(tcp_peer(port), 1));
            }
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            // Four clients each leave one draining writer behind, filling
            // the writer allowance of twice max_clients; the table is empty
            // again after every Closed, so only the writer count refuses the
            // fifth stream.
            eventually_count(&h.log, "connected:", 4).await;
            eventually(&h.log, "ClientRefused").await;
            assert_eq!(
                h.log.count("connected:"),
                4,
                "a stream was admitted over the writer task limit; log:\n{:#?}",
                h.log.entries()
            );
            assert_eq!(h.log.count("closed:"), 4, "log:\n{:#?}", h.log.entries());
            assert!(
                h.log.entries().iter().all(|e| !e.contains("connected:5:")),
                "the fifth stream became a client; log:\n{:#?}",
                h.log.entries()
            );
            // The refused stream is dropped unread.
            let mut byte = [0; 1];
            let read = timeout(Duration::from_secs(2), peers[4].read(&mut byte))
                .await
                .expect("the refused stream is dropped");
            assert_eq!(read.unwrap(), 0);
            let log = h.log.clone();
            h.stop().await;
            assert_eq!(log.count("connected:"), 4);
            assert_eq!(log.count("closed:"), 4);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn disconnect_then_stop_keeps_first_cause() {
        timeout(Duration::from_secs(10), async {
            let h = harness(
                quiescent_config(),
                |_| vec![],
                |c, _| {
                    if c == ClientId(1) {
                        vec![Action::Disconnect { client: c }, Action::Stop]
                    } else {
                        vec![]
                    }
                },
                |_, _| vec![],
            );
            h.script.bind_ok();
            let mut p1 = h.script.client(tcp_peer(5004), 4096);
            let _p2 = h.script.client(tcp_peer(5005), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "connected:2:").await;
            p1.write_all(&frame(1, "t", b"x").encode_unchecked().unwrap())
                .await
                .unwrap();
            // The Disconnect and Stop apply with the frame's own batch.
            eventually(&h.log, "frame:1:1").await;
            let log = h.log.clone();
            h.stop().await;
            // The Disconnect kept its cause; the others stopped.
            assert_eq!(log.count("closed:"), 2);
            assert_eq!(log.count("closed:1:Disconnected"), 1);
            assert_eq!(log.count("closed:2:Stopping"), 1);
            assert!(
                log.index_of("connected:1:127.0.0.1:5004/1")
                    < log.index_of("closed:1:Disconnected")
            );
            assert!(log.index_of("closed:1:Disconnected") < log.index_of("closed:2:Stopping"));
            let _ = p1;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn stop_discards_later_actions_and_applies_only_closed_effects() {
        timeout(Duration::from_secs(10), async {
            let h = harness(
                quiescent_config(),
                |_| vec![],
                |_, _| {
                    vec![
                        Action::Effect("before".into()),
                        Action::Stop,
                        Action::Effect("after".into()),
                    ]
                },
                |c, reason| {
                    if reason == CloseReason::Stopping {
                        vec![
                            Action::Send {
                                client: c,
                                frame: frame(9, "never", b"x"),
                            },
                            Action::Effect("stopping".into()),
                        ]
                    } else {
                        vec![]
                    }
                },
            );
            h.script.bind_ok();
            let mut p1 = h.script.client(tcp_peer(5006), 4096);
            let mut p2 = h.script.client(tcp_peer(5007), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "connected:2:").await;
            p1.write_all(&frame(1, "t", b"x").encode_unchecked().unwrap())
                .await
                .unwrap();
            // The effects and the Stop apply with the frame's own batch.
            eventually(&h.log, "frame:1:1").await;
            let log = h.log.clone();
            h.stop().await;
            // The batch was cut at Stop; the Closed(Stopping) effects ran and
            // their sends did not.
            assert!(log.entries().iter().any(|e| e == "effect:before"));
            assert!(!log.entries().iter().any(|e| e == "effect:after"));
            assert_eq!(log.count("effect:stopping"), 2);
            assert_eq!(log.count("closed:1:Stopping"), 1);
            assert_eq!(log.count("closed:2:Stopping"), 1);
            assert!(log.index_of("closed:1:Stopping") < log.index_of("closed:2:Stopping"));
            let mut tail = Vec::new();
            p1.read_to_end(&mut tail).await.unwrap();
            assert!(tail.is_empty());
            p2.read_to_end(&mut tail).await.unwrap();
            assert!(tail.is_empty());
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn queue_full_closes_only_the_slow_client() {
        timeout(Duration::from_secs(10), async {
            let mut config = quiescent_config();
            // Small enough that one big in-flight frame saturates the queue.
            config.queue_bytes = 300;
            let h = harness(
                config,
                |c| {
                    vec![Action::Send {
                        client: c,
                        frame: frame(1, "big", &[0xa5; 450]),
                    }]
                },
                |c, f| {
                    if c == ClientId(2) {
                        // A probe to the slow client and the echo to the fast one.
                        vec![
                            Action::Send {
                                client: ClientId(1),
                                frame: frame(2, "probe", b""),
                            },
                            Action::Send {
                                client: c,
                                frame: f.clone(),
                            },
                        ]
                    } else {
                        vec![]
                    }
                },
                |_, _| vec![],
            );
            h.script.bind_ok();
            // The slow peer never reads; the fast peer does.
            let _slow = h.script.client(tcp_peer(5008), 1);
            let mut fast = h.script.client(tcp_peer(5009), 8192);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            let expected = frame(1, "big", &[0xa5; 450])
                .encode_unchecked()
                .unwrap()
                .to_vec();
            let mut seen = vec![0; expected.len()];
            fast.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, expected);
            let echo = frame(3, "ping", b"body");
            fast.write_all(&echo.encode_unchecked().unwrap())
                .await
                .unwrap();
            eventually(&h.log, "closed:1:QueueFull").await;
            let echoed = echo.encode_unchecked().unwrap().to_vec();
            let mut back = vec![0; echoed.len()];
            fast.read_exact(&mut back).await.unwrap();
            assert_eq!(back, echoed);
            assert_eq!(h.log.count("closed:"), 1);
            let log = h.log.clone();
            h.stop().await;
            assert_eq!(log.count("closed:2:Stopping"), 1);
            assert_eq!(log.count("closed:"), 2);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn send_to_a_dead_write_queue_is_dropped_not_queue_full() {
        // A run-level test: the interleaving it needs — a frame handled while
        // its destination's writer has already ended, with that writer's
        // WriteFailed still queued behind the frame — cannot be forced through
        // the public path, because the one inbound FIFO delivers WriteFailed
        // ahead of any frame enqueued after the writer ended. So the trigger
        // frame is queued ahead of a real writer's real write failure, and the
        // send decision is tested at the run level.
        timeout(Duration::from_secs(10), async {
            let log = Log::default();
            let handler = TestHandler {
                log: log.clone(),
                on_connected: Arc::new(|_| vec![]),
                // The trigger frame makes the handler send to the dying client.
                on_frame: Arc::new(|_, _| {
                    vec![Action::Send {
                        client: ClientId(1),
                        frame: frame(9, "reply", b"x"),
                    }]
                }),
                // The first close ends the run loop.
                on_closed: Arc::new(|_, _| vec![Action::Stop]),
            };
            let config = quiescent_config();
            let queue = QueueLimit::new(config.queue_frames, config.queue_bytes);
            let (sender, frames) = mpsc::channel(config.queue_frames);
            let (close_tx, close_rx) = oneshot::channel();
            let (inbound, inbound_rx) = mpsc::channel(INBOUND_CAPACITY);
            let (_control_tx, control) = mpsc::unbounded_channel();
            let mut run = Run {
                config: config.clone(),
                registry: Registry::default(),
                handler,
                sink: TestSink { log: log.clone() },
                clock: Box::new(|| Timestamp(0)),
                inbound,
                inbound_rx: Some(inbound_rx),
                control: Some(control),
                conns: JoinSet::new(),
                listeners: JoinSet::new(),
                clients: HashMap::new(),
                roles: HashMap::new(),
                next_id: 2,
                pending_closed: VecDeque::new(),
                stopping: false,
            };
            // Client 1 is open with a live write queue; client 2 only sends
            // the trigger frame.
            run.clients.insert(
                ClientId(1),
                Client {
                    lifecycle: Lifecycle::new(),
                    queue: queue.clone(),
                    sender: Some(sender),
                    reader: None,
                    writer: None,
                    close: Some(close_tx),
                },
            );
            run.clients.insert(
                ClientId(2),
                Client {
                    lifecycle: Lifecycle::new(),
                    queue: QueueLimit::new(config.queue_frames, config.queue_bytes),
                    sender: None,
                    reader: None,
                    writer: None,
                    close: None,
                },
            );
            // A first send gives the writer something to write and fail on.
            run.apply(vec![Action::Send {
                client: ClientId(1),
                frame: frame(1, "kick", b"x"),
            }]);
            // The trigger frame goes in ahead of the WriteFailed the writer
            // reports below.
            run.inbound
                .send(Inbound::Frame {
                    client: ClientId(2),
                    frame: frame(2, "trigger", b"y"),
                })
                .await
                .unwrap();
            // A real writer over a write half whose peer is gone: it errors,
            // reports WriteFailed, and ends, dropping its end of the frame
            // queue so sends to client 1 now see a closed queue.
            let (peer, writer) = duplex(1);
            drop(peer);
            let exit = write_task(
                writer,
                ClientId(1),
                frames,
                queue,
                run.inbound.clone(),
                close_rx,
            )
            .await;
            assert!(matches!(exit, TaskExit::Reported));
            // The frame is handled before the WriteFailed behind it, and the
            // close it causes must not outrank the write error.
            run.drive().await;
            assert_eq!(log.count("closed:1:"), 1, "log:\n{:#?}", log.entries());
            assert!(
                log.entries().iter().any(|e| e == "frame:2:2"),
                "the trigger frame was never handled; log:\n{:#?}",
                log.entries()
            );
            assert!(
                log.entries().iter().any(|e| e == "closed:1:WriteError"),
                "Closed did not carry WriteError; log:\n{:#?}",
                log.entries()
            );
            assert!(
                !log.entries().iter().any(|e| e.contains("QueueFull")),
                "the closed queue was misreported as QueueFull; log:\n{:#?}",
                log.entries()
            );
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn full_queue_on_an_ended_writer_is_dropped_not_queue_full() {
        // The same interleaving as above, but the queue has room for one
        // frame only and the failed write left its reservation outstanding,
        // so the dead writer's queue looks full. A full-looking queue on an
        // ended writer is a leftover of the failed write, not overload: the
        // frame must be dropped and Closed must keep the writer's WriteError
        // instead of being misreported as QueueFull.
        timeout(Duration::from_secs(10), async {
            let log = Log::default();
            let handler = TestHandler {
                log: log.clone(),
                on_connected: Arc::new(|_| vec![]),
                // The trigger frame makes the handler send to the dying client.
                on_frame: Arc::new(|_, _| {
                    vec![Action::Send {
                        client: ClientId(1),
                        frame: frame(9, "reply", b"x"),
                    }]
                }),
                // The first close ends the run loop.
                on_closed: Arc::new(|_, _| vec![Action::Stop]),
            };
            let mut config = quiescent_config();
            // Room for one frame only: the failed write's outstanding
            // reservation makes the dead queue look full.
            config.queue_frames = 1;
            let queue = QueueLimit::new(config.queue_frames, config.queue_bytes);
            let (sender, frames) = mpsc::channel(config.queue_frames);
            let (close_tx, close_rx) = oneshot::channel();
            let (inbound, inbound_rx) = mpsc::channel(INBOUND_CAPACITY);
            let (_control_tx, control) = mpsc::unbounded_channel();
            let mut run = Run {
                config: config.clone(),
                registry: Registry::default(),
                handler,
                sink: TestSink { log: log.clone() },
                clock: Box::new(|| Timestamp(0)),
                inbound,
                inbound_rx: Some(inbound_rx),
                control: Some(control),
                conns: JoinSet::new(),
                listeners: JoinSet::new(),
                clients: HashMap::new(),
                roles: HashMap::new(),
                next_id: 2,
                pending_closed: VecDeque::new(),
                stopping: false,
            };
            // Client 1 is open with a live write queue; client 2 only sends
            // the trigger frame.
            run.clients.insert(
                ClientId(1),
                Client {
                    lifecycle: Lifecycle::new(),
                    queue: queue.clone(),
                    sender: Some(sender),
                    reader: None,
                    writer: None,
                    close: Some(close_tx),
                },
            );
            run.clients.insert(
                ClientId(2),
                Client {
                    lifecycle: Lifecycle::new(),
                    queue: QueueLimit::new(config.queue_frames, config.queue_bytes),
                    sender: None,
                    reader: None,
                    writer: None,
                    close: None,
                },
            );
            // A first send fills the one queue slot the writer will fail to
            // write, leaving its reservation outstanding.
            run.apply(vec![Action::Send {
                client: ClientId(1),
                frame: frame(1, "kick", b"x"),
            }]);
            // The trigger frame goes in ahead of the WriteFailed the writer
            // reports below.
            run.inbound
                .send(Inbound::Frame {
                    client: ClientId(2),
                    frame: frame(2, "trigger", b"y"),
                })
                .await
                .unwrap();
            // A real writer over a write half whose peer is gone: it errors,
            // reports WriteFailed, and ends without releasing the failed
            // frame's reservation, dropping its end of the frame queue so
            // sends to client 1 now see a closed, full-looking queue.
            let (peer, writer) = duplex(1);
            drop(peer);
            let exit = write_task(
                writer,
                ClientId(1),
                frames,
                queue,
                run.inbound.clone(),
                close_rx,
            )
            .await;
            assert!(matches!(exit, TaskExit::Reported));
            run.drive().await;
            assert_eq!(log.count("closed:1:"), 1, "log:\n{:#?}", log.entries());
            assert!(
                log.entries().iter().any(|e| e == "frame:2:2"),
                "the trigger frame was never handled; log:\n{:#?}",
                log.entries()
            );
            assert!(
                log.entries().iter().any(|e| e == "closed:1:WriteError"),
                "Closed did not carry WriteError; log:\n{:#?}",
                log.entries()
            );
            assert!(
                !log.entries().iter().any(|e| e.contains("QueueFull")),
                "the full-looking queue of an ended writer was misreported as QueueFull; log:\n{:#?}",
                log.entries()
            );
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn effects_arrive_in_order() {
        timeout(Duration::from_secs(10), async {
            let h = harness(
                quiescent_config(),
                |c| vec![Action::Effect(format!("greet:{}", c.0))],
                |_, f| {
                    vec![
                        Action::Effect(format!("one:{}", f.header.seq)),
                        Action::Effect(format!("two:{}", f.header.seq)),
                    ]
                },
                |_, _| vec![],
            );
            h.script.bind_ok();
            let mut peer = h.script.client(tcp_peer(5010), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            for seq in 1..=2u32 {
                peer.write_all(&frame(seq, "t", b"").encode_unchecked().unwrap())
                    .await
                    .unwrap();
            }
            eventually_count(&h.log, "effect:two", 2).await;
            let log = &h.log;
            let ordered = [
                "connected:1:127.0.0.1:5010/1",
                "effect:greet:1",
                "frame:1:1",
                "effect:one:1",
                "effect:two:1",
                "frame:1:2",
                "effect:one:2",
                "effect:two:2",
            ];
            let positions: Vec<usize> = ordered.iter().map(|e| log.index_of(e)).collect();
            assert!(
                positions.windows(2).all(|w| w[0] < w[1]),
                "effects out of order: {:#?}",
                log.entries()
            );
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn unknown_scheme_listen_notices_and_replies() {
        timeout(Duration::from_secs(10), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            let error = h
                .handle
                .listen("nope://addr", Retry::Bounded)
                .await
                .unwrap_err();
            assert_eq!(error, ListenError::UnknownScheme("nope://addr".into()));
            eventually(&h.log, "BindFailed { uri: \"nope://addr\"").await;
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn listen_after_stop_returns_stopped() {
        timeout(Duration::from_secs(10), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            let handle = h.handle.clone();
            h.stop().await;
            assert_eq!(
                handle.listen("test://addr", Retry::Forever).await,
                Err(ListenError::Stopped)
            );
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn retryable_bind_failure_is_retried_then_succeeds() {
        // Paused time jumps straight over the 10 s retry delay, so the outer
        // bound just has to sit above it.
        timeout(Duration::from_secs(30), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_fail(true);
            h.script.bind_ok();
            let bound = h
                .handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            assert_eq!(bound.local, "test://local");
            eventually(&h.log, "BindRetry").await;
            eventually(
                &h.log,
                "Bound { uri: \"test://addr\", local: \"test://local\" }",
            )
            .await;
            // The first of 18 attempts failed, so 17 remain.
            assert!(
                h.log
                    .entries()
                    .iter()
                    .any(|e| e.contains("remaining: Some(17)"))
            );
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn non_retryable_bind_gives_up_at_once() {
        timeout(Duration::from_secs(10), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_fail(false);
            let error = h
                .handle
                .listen("test://addr", Retry::Forever)
                .await
                .unwrap_err();
            assert_eq!(
                error,
                ListenError::Bind {
                    uri: "test://addr".into(),
                    error: "scripted bind".into(),
                }
            );
            eventually(&h.log, "BindFailed").await;
            assert!(!h.log.entries().iter().any(|e| e.contains("BindRetry")));
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn accept_error_waits_and_continues() {
        timeout(Duration::from_secs(30), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_ok();
            h.script.accept_fail();
            let mut peer = h.script.client(tcp_peer(5011), 4096);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "AcceptError").await;
            // D25: the listener waits 100 ms before accepting again.
            let waited_from = Instant::now();
            eventually(&h.log, "connected:1:127.0.0.1:5011/1").await;
            assert!(Instant::now() - waited_from >= ACCEPT_ERROR_DELAY);
            let expected = frame(4, "after", b"wait")
                .encode_unchecked()
                .unwrap()
                .to_vec();
            peer.write_all(&expected).await.unwrap();
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn panicking_reader_yields_one_closed_read_error() {
        timeout(Duration::from_secs(10), async {
            let h = harness(quiescent_config(), |_| vec![], |_, _| vec![], |_, _| vec![]);
            h.script.bind_ok();
            let _peer = h.script.panicking_client(tcp_peer(5012));
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "closed:1:ReadError").await;
            eventually(&h.log, "TaskFailed { client: ClientId(1) }").await;
            assert_eq!(h.log.count("connected:"), 1);
            assert_eq!(h.log.count("closed:"), 1);
            let log = h.log.clone();
            h.stop().await;
            assert_eq!(log.count("closed:"), 1);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn drain_deadline_bounds_stop_when_peer_never_reads() {
        // The paused clock jumps straight to the drain deadline, so the stop
        // must take exactly the configured deadline: not less (nothing else
        // ends the stuck writer) and not more (the deadline, not the stuck
        // writer, bounds the shutdown).
        timeout(Duration::from_secs(10), async {
            let config = Config {
                drain_timeout: Duration::from_millis(150),
                ..Config::default()
            };
            let deadline = config.drain_timeout;
            let h = harness(
                config,
                |c| {
                    vec![Action::Send {
                        client: c,
                        frame: frame(1, "stuck", &[0xb7; 2000]),
                    }]
                },
                |_, _| vec![],
                |_, _| vec![],
            );
            h.script.bind_ok();
            // The peer never reads, so the writer stays blocked mid-write.
            let _peer = h.script.client(tcp_peer(5013), 1);
            h.handle
                .listen("test://addr", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "connected:1:").await;
            let log = h.log.clone();
            let started = Instant::now();
            // Bounded by the shared drain deadline, not by the stuck writer.
            h.stop().await;
            assert_eq!(Instant::now() - started, deadline);
            assert!(log.entries().iter().any(|e| e == "closed:1:Stopping"));
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn action_listen_starts_a_bounded_retry_listener() {
        timeout(Duration::from_secs(30), async {
            let h = harness(
                quiescent_config(),
                |_| vec![],
                |_, _| {
                    vec![Action::Listen {
                        uri: "test://action".into(),
                    }]
                },
                |_, _| vec![],
            );
            h.script.bind_ok();
            let mut peer = h.script.client(tcp_peer(5014), 4096);
            // The action listener first fails a retryable bind, then binds.
            h.script.bind_fail(true);
            h.script.bind_ok();
            h.handle
                .listen("test://first", Retry::Bounded)
                .await
                .unwrap();
            eventually(&h.log, "connected:1:").await;
            peer.write_all(&frame(1, "t", b"x").encode_unchecked().unwrap())
                .await
                .unwrap();
            eventually(&h.log, "BindRetry { uri: \"test://action\"").await;
            // The retry delay is 10 s (rbus src/rtmessage/rtrouteBase.c:50-145);
            // the paused clock jumps over it in one sleep.
            sleep(Duration::from_secs(10)).await;
            eventually(
                &h.log,
                "Bound { uri: \"test://action\", local: \"test://local\" }",
            )
            .await;
            // Action listeners use the bounded policy: 17 attempts remain.
            assert!(
                h.log
                    .entries()
                    .iter()
                    .any(|e| e.contains("remaining: Some(17)"))
            );
            h.stop().await;
        })
        .await
        .expect("test timed out");
    }
}
