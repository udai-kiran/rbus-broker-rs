//! The core interface: the transport calls [`Core::handle`] and executes the returned actions.

use bytes::Bytes;

// On `CloseReason::Stopping` the broker sends no disconnect advisory, as C sends none when it exits
// (rbus src/rtmessage/rtrouted.c:2171).
pub use rbus_transport_api::{
    ClientId, CloseReason, Cred, Event, EventKind, Handler as Core, Peer, Timestamp,
};

/// An instruction for the transport or a broker effect.
pub type Action = rbus_transport_api::Action<Effect>;

/// An effect for the app to execute; the transport passes it on without looking inside.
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
    use super::*;

    #[test]
    fn levels_follow_rt_log_level_order() {
        assert!(Level::Debug < Level::Info);
        assert!(Level::Info < Level::Warn);
        assert!(Level::Warn < Level::Error);
        assert!(Level::Error < Level::Fatal);
    }
}
