//! Pure state for deciding whether another listener bind attempt is allowed.

use std::time::Duration;

use crate::Retry;

/// Result of recording a failed bind attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// Retry after the fixed delay; `remaining` is bounded attempts left, if applicable.
    RetryAfter {
        /// Delay before the next bind attempt.
        delay: Duration,
        /// Number of bind attempts left for a bounded policy; absent for forever.
        remaining: Option<u32>,
    },
    /// No further bind attempts should be made.
    GiveUp,
}

/// Tracks retryable bind failures for a listener.
pub(crate) struct BindRetry {
    policy: Retry,
    attempts_left: u32,
    gave_up: bool,
}

impl BindRetry {
    /// Create retry state for the given policy.
    pub(crate) fn new(policy: Retry) -> Self {
        Self {
            policy,
            attempts_left: 18,
            gave_up: false,
        }
    }

    /// Record a failed bind and decide whether another attempt should follow.
    pub(crate) fn failed(&mut self, retryable: bool) -> Next {
        if self.gave_up || !retryable {
            self.gave_up = true;
            return Next::GiveUp;
        }

        match self.policy {
            Retry::Bounded => {
                self.attempts_left -= 1;
                if self.attempts_left == 0 {
                    self.gave_up = true;
                    Next::GiveUp
                } else {
                    Next::RetryAfter {
                        delay: Duration::from_secs(10),
                        remaining: Some(self.attempts_left),
                    }
                }
            }
            Retry::Forever => Next::RetryAfter {
                delay: Duration::from_secs(10),
                remaining: None,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_has_eighteen_attempts_total() {
        let mut retry = BindRetry::new(Retry::Bounded);
        for remaining in (1..=17).rev() {
            assert_eq!(
                retry.failed(true),
                Next::RetryAfter {
                    delay: Duration::from_secs(10),
                    remaining: Some(remaining),
                }
            );
        }
        assert_eq!(retry.failed(true), Next::GiveUp);
        assert_eq!(retry.failed(true), Next::GiveUp);
    }

    #[test]
    fn forever_keeps_retrying() {
        let mut retry = BindRetry::new(Retry::Forever);
        for _ in 0..10_000 {
            assert_eq!(
                retry.failed(true),
                Next::RetryAfter {
                    delay: Duration::from_secs(10),
                    remaining: None,
                }
            );
        }
    }

    #[test]
    fn non_retryable_failure_gives_up_immediately() {
        for policy in [Retry::Bounded, Retry::Forever] {
            let mut retry = BindRetry::new(policy);
            assert_eq!(retry.failed(false), Next::GiveUp);
            assert_eq!(retry.failed(true), Next::GiveUp);
        }
    }

    #[test]
    fn non_retryable_failure_after_retry_gives_up() {
        for policy in [Retry::Bounded, Retry::Forever] {
            let mut retry = BindRetry::new(policy);
            assert!(matches!(retry.failed(true), Next::RetryAfter { .. }));
            assert_eq!(retry.failed(false), Next::GiveUp);
            assert_eq!(retry.failed(true), Next::GiveUp);
        }
    }
}
