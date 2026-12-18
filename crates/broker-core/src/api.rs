//! The core interface (plan section 3.3): the transport calls [`Core::handle`] from one task, in arrival order, and executes the returned actions.

use std::net::SocketAddr;

use bytes::Bytes;
use rbus_wire::frame::RawFrame;

/// Synchronous interface between the transport and broker core.
pub trait Core: Send + 'static {
    /// Called from one task only, in arrival order. Never blocks or awaits.
    fn handle(&mut self, event: Event) -> Vec<Action>;
}

/// Monotonic time in milliseconds supplied by the transport with every event; the core never reads a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Timestamp(
    /// Monotonic milliseconds supplied by the transport.
    pub u64,
);

/// An event delivered by the transport to the core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Time of the event.
    pub now: Timestamp,
    /// The event kind and its associated data.
    pub kind: EventKind,
}

/// A transport event delivered to the core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventKind {
    /// A connection was accepted and is delivered before any frame for it.
    Connected {
        /// Transport-assigned, never-reused client identifier.
        client: ClientId,
        /// Peer address and optional Unix credentials.
        peer: Peer,
        /// Identifier formatted as `"<addr>:<port>/<n>"` for logs.
        ident: String,
    },
    /// One decoded frame, in arrival order.
    Frame {
        /// Client that sent the frame.
        client: ClientId,
        /// Decoded wire frame.
        frame: RawFrame,
    },
    /// A connection ended, exactly once after its `Connected` event.
    Closed {
        /// Client whose connection ended.
        client: ClientId,
        /// Why the connection ended.
        reason: CloseReason,
    },
}

/// Transport-assigned client identifier that is never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(
    /// Unique identifier assigned by the transport.
    pub u64,
);

/// The kind of peer that connected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Peer {
    /// A Unix-domain peer; credentials are from `SO_PEERCRED`, if readable.
    Unix {
        /// Peer credentials, or `None` if they could not be read.
        cred: Option<Cred>,
    },
    /// A TCP peer.
    Tcp {
        /// Peer socket address.
        addr: SocketAddr,
    },
}

/// Unix peer credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cred {
    /// User ID.
    pub uid: u32,
    /// Group ID.
    pub gid: u32,
    /// Process ID, if known.
    pub pid: Option<i32>,
}

/// Reason a connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// The stream ended cleanly.
    Eof,
    /// A read error occurred.
    ReadError,
    /// A framing error occurred.
    BadFrame,
    /// The client's write queue was full.
    QueueFull,
    /// A write error occurred.
    WriteError,
    /// The core returned [`Action::Disconnect`].
    Disconnected,
    /// The broker is stopping; no advisories are sent.
    Stopping,
}

/// An instruction for the transport or an effect for the binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Enqueue a frame for a client; silently dropped if the client is gone.
    ///
    /// The payload may be empty (an undeliverable bounce, plan 5.4). Encode it with
    /// `RawFrame::encode_unchecked` or `RawHeader::encode_into`; `RawFrame::encode`
    /// rejects an empty payload.
    Send {
        /// Destination client.
        client: ClientId,
        /// Frame to enqueue; its payload is `Bytes` so fan-out never copies it.
        frame: RawFrame,
    },
    /// Close a client's connection.
    Disconnect {
        /// Client to close.
        client: ClientId,
    },
    /// Add a listener at runtime (`diag addNewListener`).
    Listen {
        /// Listener URI.
        uri: String,
    },
    /// Stop the broker; actions after this in the same batch are discarded.
    Stop,
    /// An effect, not socket I/O, to be passed to the binary.
    Effect(Effect),
}

/// An effect for the binary or transport to execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Retune the binary's and transport's own logging.
    SetLogLevel(Level),
    /// Emit a log record already filtered and throttled by the core.
    Log {
        /// Log level.
        level: Level,
        /// Log message.
        message: String,
    },
    /// Emit one traffic-monitor record for a forwarded frame.
    TrafficLog {
        /// Sender inbox.
        sender_inbox: Bytes,
        /// Destination inbox.
        dest_inbox: Bytes,
        /// Frame topic.
        topic: Bytes,
        /// Frame reply topic.
        reply_topic: Bytes,
        /// Frame payload.
        payload: Bytes,
    },
    /// Output of a diagnostic routing dump.
    RoutingDump(String),
}

/// Log levels in `rtLogLevel` order (`Debug < Info < Warn < Error < Fatal`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    /// Debug-level message.
    Debug,
    /// Informational message.
    Info,
    /// Warning message.
    Warn,
    /// Error message.
    Error,
    /// Fatal message.
    Fatal,
}

/// Startup configuration built by the binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerConfig {
    /// Broker effective user ID, used for diagnostic permission checks.
    pub euid: u32,
    /// Startup state of the traffic monitor.
    pub traffic_monitor: bool,
    /// Initial core log level.
    pub log_level: Level,
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rbus_wire::frame::{Flags, RawHeader};

    use super::*;

    #[test]
    fn levels_follow_rt_log_level_order() {
        assert!(Level::Debug < Level::Info);
        assert!(Level::Info < Level::Warn);
        assert!(Level::Warn < Level::Error);
        assert!(Level::Error < Level::Fatal);
    }

    struct EchoCore;

    impl Core for EchoCore {
        fn handle(&mut self, event: Event) -> Vec<Action> {
            match event.kind {
                EventKind::Frame { client, frame } => vec![Action::Send { client, frame }],
                _ => Vec::new(),
            }
        }
    }

    #[test]
    fn core_trait_object_echoes_frame() {
        let client = ClientId(42);
        let frame = RawFrame::new(
            RawHeader {
                seq: 7,
                flags: Flags::NONE,
                control_data: 0,
                topic: Bytes::from_static(b"topic"),
                reply_topic: Bytes::new(),
                roundtrip: None,
            },
            Bytes::from_static(b"payload"),
        );
        let mut core: Box<dyn Core> = Box::new(EchoCore);

        assert_eq!(
            core.handle(Event {
                now: Timestamp(1),
                kind: EventKind::Frame {
                    client,
                    frame: frame.clone(),
                },
            }),
            vec![Action::Send { client, frame }]
        );
        assert!(
            core.handle(Event {
                now: Timestamp(2),
                kind: EventKind::Closed {
                    client,
                    reason: CloseReason::Eof,
                },
            })
            .is_empty()
        );
    }
}
