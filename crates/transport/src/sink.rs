//! Nonblocking delivery of handler effects and transport notices.
use rbus_transport_api::ClientId;

/// Receives effects and notices from the core task; neither method may block or wait.
pub trait Sink<E>: Send + 'static {
    /// Deliver one handler effect. Called from the core task; must not block or wait.
    fn effect(&mut self, effect: E);
    /// Deliver a transport notice. Called from the core task; must not block or wait.
    fn notice(&mut self, notice: Notice);
}
/// A transport lifecycle or failure notice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// A listener was bound.
    Bound {
        /// Requested URI.
        uri: String,
        /// Actual local address.
        local: String,
    },
    /// A listener could not be bound.
    BindFailed {
        /// Requested URI.
        uri: String,
        /// Error description.
        error: String,
    },
    /// A bind will be retried.
    BindRetry {
        /// Requested URI.
        uri: String,
        /// Error description.
        error: String,
        /// Remaining attempts, or unlimited.
        remaining: Option<u32>,
    },
    /// A listener failed to accept a connection.
    AcceptError {
        /// Listener URI.
        uri: String,
        /// Error description.
        error: String,
    },
    /// A connection exceeded the client limit.
    ClientRefused {
        /// Peer identifier.
        ident: String,
    },
    /// A client task failed unexpectedly.
    TaskFailed {
        /// Affected client.
        client: ClientId,
    },
}
