#![forbid(unsafe_code)]
//! Synchronous interface between a transport and its handler.

use std::net::SocketAddr;

use rbus_wire::frame::RawFrame;

/// Synchronous interface between the transport and a handler.
pub trait Handler: Send + 'static {
    /// The handler's own effects. The transport never looks inside them.
    type Effect: Send + 'static;
    /// Called from one task only, in arrival order. Never blocks or awaits.
    fn handle(&mut self, event: Event) -> Vec<Action<Self::Effect>>;
}

/// Monotonic time in milliseconds supplied by the transport with every event; the handler never reads a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Timestamp(
    /// Monotonic milliseconds supplied by the transport.
    pub u64,
);

/// An event delivered by the transport to the handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Time of the event.
    pub now: Timestamp,
    /// The event kind and its associated data.
    pub kind: EventKind,
}

/// A transport event delivered to the handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventKind {
    /// A connection was accepted and is delivered before any frame for it.
    Connected {
        /// Server-assigned, never-reused client identifier.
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

/// Server-assigned client identifier that is never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(
    /// Unique identifier assigned by the server.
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
    /// An in-process peer (the `mem` stream kind); it has no identity.
    Local,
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
    /// The handler returned [`Action::Disconnect`].
    Disconnected,
    /// The server is stopping.
    Stopping,
}

/// An instruction for the transport, or one of the handler's own effects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action<E> {
    /// Enqueue a frame for a client; silently dropped if the client is gone.
    ///
    /// The payload may be empty. Encode it with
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
    /// Add a listener at runtime.
    Listen {
        /// Listener URI.
        uri: String,
    },
    /// Stop the server; actions after this in the same batch are discarded.
    Stop,
    /// A handler effect to be passed to its sink.
    Effect(E),
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rbus_wire::frame::{Flags, RawHeader};

    use super::*;

    struct EchoCore;

    impl Handler for EchoCore {
        type Effect = ();

        fn handle(&mut self, event: Event) -> Vec<Action<Self::Effect>> {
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
        let mut core: Box<dyn Handler<Effect = ()>> = Box::new(EchoCore);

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
