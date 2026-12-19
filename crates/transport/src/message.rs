//! Messages sent to the server's core task.
use crate::{Notice, Stream};
use rbus_transport_api::{ClientId, CloseReason, Peer};
use rbus_wire::frame::RawFrame;

// All listeners and clients share one bounded FIFO, so ReadEnd follows that client's frames.
pub(crate) enum Inbound {
    Accepted {
        stream: Box<dyn Stream>,
        peer: Peer,
    },
    Frame {
        client: ClientId,
        frame: RawFrame,
    },
    ReadEnd {
        client: ClientId,
        reason: CloseReason,
    },
    WriteFailed {
        client: ClientId,
    },
    /// A transport notice from a listener task; only the run loop touches the sink.
    Notice(Notice),
}
pub(crate) enum TaskExit {
    Reported,
    Cancelled,
}
