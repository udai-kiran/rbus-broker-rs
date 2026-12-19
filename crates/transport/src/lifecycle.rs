//! The close lifecycle of one admitted connection.

use rbus_transport_api::CloseReason;

/// The transition requested when a connection receives its first close cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Closing {
    /// The cause that permanently determines this connection's closure.
    pub(crate) reason: CloseReason,
    /// Whether queued writes should be flushed before the writer exits.
    pub(crate) flush: bool,
}

/// Tracks the close lifecycle of one admitted connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lifecycle {
    state: State,
}

/// The current state of a connection lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// The connection can still process frames and sends.
    Open,
    /// The first close cause has been recorded and awaits delivery.
    Closing(CloseReason),
    /// The close cause has been delivered.
    Closed(CloseReason),
}

impl Lifecycle {
    /// Creates an open lifecycle for a newly admitted connection.
    pub(crate) fn new() -> Self {
        Self { state: State::Open }
    }

    /// Records the first close cause and returns its writer transition.
    ///
    /// Later causes, including `Stopping`, do not replace the first cause.
    pub(crate) fn cause(&mut self, reason: CloseReason) -> Option<Closing> {
        if self.state != State::Open {
            return None;
        }
        self.state = State::Closing(reason);
        Some(Closing {
            reason,
            flush: flush_for(reason),
        })
    }

    /// Delivers the recorded close cause once and marks the lifecycle closed.
    pub(crate) fn deliver_closed(&mut self) -> Option<CloseReason> {
        if let State::Closing(reason) = self.state {
            self.state = State::Closed(reason);
            Some(reason)
        } else {
            None
        }
    }

    /// Returns whether this connection can still process frames and sends.
    pub(crate) fn is_open(&self) -> bool {
        self.state == State::Open
    }
}

/// Returns whether the connection should flush queued writes for this cause.
fn flush_for(reason: CloseReason) -> bool {
    !matches!(reason, CloseReason::QueueFull | CloseReason::WriteError)
}

#[cfg(test)]
mod tests {
    use super::{Lifecycle, flush_for};
    use rbus_transport_api::CloseReason;

    const REASONS: [CloseReason; 7] = [
        CloseReason::Eof,
        CloseReason::ReadError,
        CloseReason::BadFrame,
        CloseReason::QueueFull,
        CloseReason::WriteError,
        CloseReason::Disconnected,
        CloseReason::Stopping,
    ];

    #[test]
    fn every_ordered_pair_delivers_only_the_first_cause() {
        for first in REASONS {
            for later in REASONS {
                let mut lifecycle = Lifecycle::new();
                let transition = lifecycle.cause(first).expect("first cause wins");
                assert_eq!(transition.reason, first);
                assert_eq!(transition.flush, flush_for(first));
                assert!(!lifecycle.is_open());
                assert_eq!(lifecycle.cause(later), None);
                assert_eq!(lifecycle.deliver_closed(), Some(first));
                assert_eq!(lifecycle.deliver_closed(), None);
                assert_eq!(lifecycle.cause(later), None);
            }
        }
    }

    #[test]
    fn delivery_without_a_cause_is_none() {
        let mut lifecycle = Lifecycle::new();
        assert!(lifecycle.is_open());
        assert_eq!(lifecycle.deliver_closed(), None);
        assert!(lifecycle.is_open());
    }

    #[test]
    fn flush_rule_matches_each_reason() {
        for reason in REASONS {
            assert_eq!(
                flush_for(reason),
                !matches!(reason, CloseReason::QueueFull | CloseReason::WriteError),
                "unexpected flush rule for {reason:?}"
            );

            let mut lifecycle = Lifecycle::new();
            assert_eq!(lifecycle.cause(reason).unwrap().flush, flush_for(reason));
        }
    }
}
