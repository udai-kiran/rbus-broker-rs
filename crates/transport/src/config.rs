//! Server configuration and build-time validation.

use rbus_transport_api::Timestamp;
use std::{fmt, time::Duration};

/// Maximum wire header length (D14: 72 bytes plus two 255-byte topics).
pub const MAX_HEADER_LEN: usize = 582;
/// Clock used to timestamp events as the server receives them.
pub type Clock = Box<dyn FnMut() -> Timestamp + Send>;

/// Limits and timing for a transport server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Maximum queued frames per client.
    pub queue_frames: usize,
    /// Maximum queued bytes per client, except for one frame in an empty queue.
    pub queue_bytes: usize,
    /// Maximum payload size in bytes.
    pub max_payload: usize,
    /// Maximum number of admitted clients.
    pub max_clients: usize,
    /// Maximum time to drain writers.
    pub drain_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            queue_frames: 256,
            queue_bytes: 16 * 1024 * 1024,
            max_payload: 8 * 1024 * 1024,
            max_clients: 1024,
            drain_timeout: Duration::from_secs(1),
        }
    }
}
impl Config {
    /// Reject limits that cannot be used safely by the server.
    pub fn validate(&self) -> Result<(), BuildError> {
        if self.queue_frames == 0 {
            return Err(BuildError::ZeroQueueFrames);
        }
        if self.queue_bytes == 0 {
            return Err(BuildError::ZeroQueueBytes);
        }
        if self.max_payload == 0 {
            return Err(BuildError::ZeroMaxPayload);
        }
        if self.max_clients == 0 {
            return Err(BuildError::ZeroMaxClients);
        }
        if self.max_payload > usize::MAX - MAX_HEADER_LEN {
            return Err(BuildError::MaxPayloadOverflow);
        }
        if self.queue_frames > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(BuildError::QueueFramesTooLarge);
        }
        // The server turns this into `Instant::now() + drain_timeout`
        // deadlines, which overflow and panic above about a day.
        if self.drain_timeout > Duration::from_secs(24 * 60 * 60) {
            return Err(BuildError::DrainTimeoutTooLarge);
        }
        Ok(())
    }
}
/// An invalid server configuration or registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildError {
    /// Frame queue capacity is zero.
    ZeroQueueFrames,
    /// Byte queue capacity is zero.
    ZeroQueueBytes,
    /// Maximum payload is zero.
    ZeroMaxPayload,
    /// Client capacity is zero.
    ZeroMaxClients,
    /// The maximum payload plus header overflows `usize`.
    MaxPayloadOverflow,
    /// The frame queue exceeds Tokio's semaphore limit.
    QueueFramesTooLarge,
    /// The drain timeout is longer than the server can use for deadlines.
    DrainTimeoutTooLarge,
    /// A scheme was registered more than once.
    DuplicateScheme(String),
}
impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroQueueFrames => write!(f, "queue_frames must be nonzero"),
            Self::ZeroQueueBytes => write!(f, "queue_bytes must be nonzero"),
            Self::ZeroMaxPayload => write!(f, "max_payload must be nonzero"),
            Self::ZeroMaxClients => write!(f, "max_clients must be nonzero"),
            Self::MaxPayloadOverflow => write!(f, "max_payload plus header overflows usize"),
            Self::QueueFramesTooLarge => write!(f, "queue_frames exceeds Tokio's maximum permits"),
            Self::DrainTimeoutTooLarge => write!(f, "drain_timeout must not exceed 24 hours"),
            Self::DuplicateScheme(scheme) => write!(f, "duplicate scheme: {scheme}"),
        }
    }
}
impl std::error::Error for BuildError {}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_and_boundaries() {
        let mut c = Config::default();
        assert_eq!(
            (
                c.queue_frames,
                c.queue_bytes,
                c.max_payload,
                c.max_clients,
                c.drain_timeout
            ),
            (
                256,
                16 * 1024 * 1024,
                8 * 1024 * 1024,
                1024,
                Duration::from_secs(1)
            )
        );
        assert_eq!(c.validate(), Ok(()));
        c.queue_frames = 1;
        c.queue_bytes = 1;
        c.max_payload = 1;
        c.max_clients = 1;
        assert_eq!(c.validate(), Ok(()));
        c.queue_frames = tokio::sync::Semaphore::MAX_PERMITS;
        c.max_payload = usize::MAX - MAX_HEADER_LEN;
        assert_eq!(c.validate(), Ok(()));
        c.queue_frames += 1;
        assert_eq!(c.validate(), Err(BuildError::QueueFramesTooLarge));
        c.queue_frames = 1;
        c.max_payload += 1;
        assert_eq!(c.validate(), Err(BuildError::MaxPayloadOverflow));
    }
    #[test]
    fn drain_timeout_above_one_day_is_rejected() {
        let one_day = Duration::from_secs(24 * 60 * 60);
        let mut c = Config {
            drain_timeout: one_day,
            ..Config::default()
        };
        assert_eq!(c.validate(), Ok(()));
        // Above one day the server's `Instant::now() + drain_timeout`
        // deadlines overflow and panic, so the build must reject it.
        c.drain_timeout = one_day + Duration::from_secs(1);
        assert_eq!(c.validate(), Err(BuildError::DrainTimeoutTooLarge));
        c.drain_timeout = Duration::MAX;
        assert_eq!(c.validate(), Err(BuildError::DrainTimeoutTooLarge));
    }
    #[test]
    fn zero_limits_and_error_display() {
        let mut c = Config {
            queue_frames: 0,
            ..Config::default()
        };
        assert_eq!(c.validate(), Err(BuildError::ZeroQueueFrames));
        c.queue_frames = 1;
        c.queue_bytes = 0;
        assert_eq!(c.validate(), Err(BuildError::ZeroQueueBytes));
        c.queue_bytes = 1;
        c.max_payload = 0;
        assert_eq!(c.validate(), Err(BuildError::ZeroMaxPayload));
        c.max_payload = 1;
        c.max_clients = 0;
        assert_eq!(c.validate(), Err(BuildError::ZeroMaxClients));
        for error in [
            BuildError::ZeroQueueFrames,
            BuildError::ZeroQueueBytes,
            BuildError::ZeroMaxPayload,
            BuildError::ZeroMaxClients,
            BuildError::MaxPayloadOverflow,
            BuildError::QueueFramesTooLarge,
            BuildError::DrainTimeoutTooLarge,
            BuildError::DuplicateScheme("tcp".into()),
        ] {
            assert!(!error.to_string().is_empty());
            let _: &dyn std::error::Error = &error;
        }
    }
}
