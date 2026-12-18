//! Per-event context and the core's logger (plan 3.3 Logging).

use crate::api::{Action, Effect, Level, Timestamp};
use crate::state::State;

/// Length C keeps of the remembered expression: snprintf into a 127-byte buffer.
pub(crate) const THROTTLE_STORED_LEN: usize = 126;
/// The throttle interval in milliseconds (rbus src/rtmessage/rtrouted.c:448).
pub(crate) const THROTTLE_WINDOW_MS: u64 = 60_000;

/// Core logger with level filtering and duplicate-registration throttling state.
pub(crate) struct Logger {
    /// Minimum level emitted by this logger.
    level: Level,
    /// Last remembered duplicate expression and the time it was logged.
    dup: Option<(Vec<u8>, Timestamp)>,
}

impl Logger {
    /// Creates a logger with the given minimum level.
    pub(crate) fn new(level: Level) -> Self {
        Self { level, dup: None }
    }

    /// Returns the current minimum log level.
    #[allow(dead_code)] // Used by the diag handlers (M7).
    pub(crate) fn level(&self) -> Level {
        self.level
    }

    /// Sets the minimum log level.
    #[allow(dead_code)] // Used by the diag handlers (M7).
    pub(crate) fn set_level(&mut self, level: Level) {
        self.level = level;
    }

    /// Returns whether a message at `level` passes the minimum level filter.
    pub(crate) fn enabled(&self, level: Level) -> bool {
        level >= self.level
    }

    /// Pushes Action::Effect(Effect::Log{level, message: message()}) only if enabled; `message` is not called otherwise.
    pub(crate) fn log(
        &self,
        out: &mut Vec<Action>,
        level: Level,
        message: impl FnOnce() -> String,
    ) {
        if self.enabled(level) {
            out.push(Action::Effect(Effect::Log {
                level,
                message: message(),
            }));
        }
    }

    /// Pushes Action::Effect(Effect::RoutingDump(text())) only if Info is enabled (plan 10: dumps are filtered at Info at event time).
    #[allow(dead_code)] // Used by the diag handlers (M7).
    pub(crate) fn routing_dump(&self, out: &mut Vec<Action>, text: impl FnOnce() -> String) {
        if self.enabled(Level::Info) {
            out.push(Action::Effect(Effect::RoutingDump(text())));
        }
    }

    /// rtRouted_ShouldLimitLog (rbus src/rtmessage/rtrouted.c:445-473). Returns true when the duplicate warning should be logged.
    pub(crate) fn should_log_duplicate(&mut self, expression: &[u8], now: Timestamp) -> bool {
        if let Some((stored, stored_time)) = &mut self.dup {
            if expression.len() <= THROTTLE_STORED_LEN && stored.as_slice() == expression {
                if now.0.saturating_sub(stored_time.0) >= THROTTLE_WINDOW_MS {
                    *stored_time = now;
                    return true;
                }
                return false;
            }
        }

        let stored_len = expression.len().min(THROTTLE_STORED_LEN);
        self.dup = Some((expression[..stored_len].to_vec(), now));
        true
    }
}

/// Per-event context shared by dispatch and handlers.
pub(crate) struct Ctx<'a> {
    /// Mutable broker state.
    pub(crate) state: &'a mut State,
    /// Core logger.
    pub(crate) log: &'a mut Logger,
    /// Actions produced for this event.
    pub(crate) out: &'a mut Vec<Action>,
    /// Timestamp supplied with this event.
    pub(crate) now: Timestamp,
    /// Whether traffic monitoring is enabled.
    pub(crate) traffic_monitor: bool,
}

impl Ctx<'_> {
    /// Shorthand for self.log.log(self.out, level, message).
    pub(crate) fn log(&mut self, level: Level, message: impl FnOnce() -> String) {
        self.log.log(self.out, level, message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn level_filter() {
        let logger = Logger::new(Level::Warn);
        let mut out = Vec::new();

        logger.log(&mut out, Level::Info, || panic!("filtered closure called"));
        assert!(out.is_empty());

        logger.log(&mut out, Level::Warn, || "warning".to_owned());
        logger.log(&mut out, Level::Error, || "error".to_owned());
        assert_eq!(
            out,
            vec![
                Action::Effect(Effect::Log {
                    level: Level::Warn,
                    message: "warning".to_owned(),
                }),
                Action::Effect(Effect::Log {
                    level: Level::Error,
                    message: "error".to_owned(),
                }),
            ]
        );
    }

    #[test]
    fn s5_9_routing_dump_filtered_at_info() {
        let mut out = Vec::new();
        Logger::new(Level::Info).routing_dump(&mut out, || "info dump".to_owned());
        assert_eq!(
            out,
            vec![Action::Effect(Effect::RoutingDump("info dump".to_owned()))]
        );

        out.clear();
        Logger::new(Level::Warn).routing_dump(&mut out, || panic!("filtered closure called"));
        assert!(out.is_empty());

        Logger::new(Level::Debug).routing_dump(&mut out, || "debug dump".to_owned());
        assert_eq!(
            out,
            vec![Action::Effect(Effect::RoutingDump("debug dump".to_owned()))]
        );
    }

    #[test]
    fn s5_2_throttle_60s_window() {
        let mut logger = Logger::new(Level::Warn);
        assert!(logger.should_log_duplicate(b"A", Timestamp(0)));
        assert!(!logger.should_log_duplicate(b"A", Timestamp(59_999)));
        assert!(logger.should_log_duplicate(b"A", Timestamp(60_000)));
        assert!(!logger.should_log_duplicate(b"A", Timestamp(60_001)));
        assert!(logger.should_log_duplicate(b"A", Timestamp(120_000)));
    }

    #[test]
    fn s5_2_throttle_a_b_a_logs_three_times() {
        let mut logger = Logger::new(Level::Warn);
        assert!(logger.should_log_duplicate(b"A", Timestamp(0)));
        assert!(logger.should_log_duplicate(b"B", Timestamp(1)));
        assert!(logger.should_log_duplicate(b"A", Timestamp(2)));
    }

    #[test]
    fn s5_2_throttle_127_byte_expression_never_throttled() {
        let mut logger = Logger::new(Level::Warn);
        let long = vec![b'x'; 127];
        assert!(logger.should_log_duplicate(&long, Timestamp(0)));
        assert!(logger.should_log_duplicate(&long, Timestamp(1)));
        assert!(logger.should_log_duplicate(&long, Timestamp(2)));

        let mut logger = Logger::new(Level::Warn);
        let exact = vec![b'x'; 126];
        assert!(logger.should_log_duplicate(&exact, Timestamp(0)));
        assert!(!logger.should_log_duplicate(&exact, Timestamp(1)));
    }

    #[test]
    fn s5_2_throttle_runs_regardless_of_level() {
        let mut logger = Logger::new(Level::Fatal);
        assert!(logger.should_log_duplicate(b"A", Timestamp(0)));
        assert!(!logger.should_log_duplicate(b"A", Timestamp(1)));
    }

    #[test]
    fn ctx_log_uses_logger() {
        let mut state = State::new();
        let mut logger = Logger::new(Level::Debug);
        let mut out = Vec::new();
        let mut ctx = Ctx {
            state: &mut state,
            log: &mut logger,
            out: &mut out,
            now: Timestamp(10),
            traffic_monitor: false,
        };
        ctx.log(Level::Info, || "event".to_owned());
        assert_eq!(ctx.out.len(), 1);
        assert!(matches!(
            &ctx.out[0],
            Action::Effect(Effect::Log {
                level: Level::Info,
                message
            }) if message == "event"
        ));
    }
}
