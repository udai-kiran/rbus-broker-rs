//! Nonblocking logging for the broker and transport.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rbus_broker_core::api::{Effect, Level};
use rbus_transport::{Notice, Sink};

struct Shared {
    level: AtomicU8,
    dropped: AtomicUsize,
    closing: AtomicBool,
}

fn level_number(level: Level) -> u8 {
    match level {
        Level::Debug => 0,
        Level::Info => 1,
        Level::Warn => 2,
        Level::Error => 3,
        Level::Fatal => 4,
    }
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::Debug => "DEBUG",
        Level::Info => "INFO",
        Level::Warn => "WARN",
        Level::Error => "ERROR",
        Level::Fatal => "FATAL",
    }
}

struct Record {
    level: Level,
    message: String,
}

enum Item {
    Record(Record),
    Close,
}

fn report_drops(writer: &mut dyn Write, shared: &Shared) {
    let dropped = shared.dropped.swap(0, Ordering::Relaxed);
    if dropped != 0 {
        let _ = writeln!(writer, "WARN {dropped} log records dropped");
    }
}

/// Owns the background writer and controls its shutdown.
pub struct Logger {
    handle: LogHandle,
    done: mpsc::Receiver<()>,
    thread: Option<JoinHandle<()>>,
}

impl Logger {
    /// Starts a dedicated writer thread with a bounded queue of 1024 records.
    pub fn new(writer: impl Write + Send + 'static, level: Level) -> Logger {
        let (sender, receiver) = mpsc::sync_channel::<Item>(1024);
        let (done_sender, done) = mpsc::channel();
        let shared = Arc::new(Shared {
            level: AtomicU8::new(level_number(level)),
            dropped: AtomicUsize::new(0),
            closing: AtomicBool::new(false),
        });
        let worker_shared = Arc::clone(&shared);
        let thread = thread::spawn(move || {
            let mut writer: Box<dyn Write + Send> = Box::new(writer);
            let mut draining = false;
            loop {
                let item = if draining || worker_shared.closing.load(Ordering::Acquire) {
                    draining = true;
                    receiver.try_recv().ok()
                } else {
                    receiver.recv().ok()
                };
                match item {
                    Some(Item::Record(record)) => {
                        let _ = writeln!(writer, "{} {}", level_name(record.level), record.message);
                        report_drops(&mut *writer, &worker_shared);
                        let _ = writer.flush();
                    }
                    Some(Item::Close) => draining = true,
                    None => break,
                }
            }
            report_drops(&mut *writer, &worker_shared);
            let _ = writer.flush();
            drop(writer);
            let _ = done_sender.send(());
        });
        Logger {
            handle: LogHandle { sender, shared },
            done,
            thread: Some(thread),
        }
    }

    /// Returns a cloneable, nonblocking producer handle.
    pub fn handle(&self) -> LogHandle {
        self.handle.clone()
    }

    /// Requests a queue drain and waits up to two seconds for the writer.
    /// A blocked writer is detached when the timeout expires.
    pub fn close(mut self) {
        self.handle.shared.closing.store(true, Ordering::Release);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut close_sent = false;
        while !close_sent && std::time::Instant::now() < deadline {
            match self.handle.sender.try_send(Item::Close) {
                Ok(()) | Err(TrySendError::Disconnected(_)) => close_sent = true,
                Err(TrySendError::Full(_)) => thread::sleep(Duration::from_millis(1)),
            }
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if self.done.recv_timeout(remaining).is_ok() {
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for Logger {
    fn drop(&mut self) {
        self.handle.shared.closing.store(true, Ordering::Release);
        let _ = self.handle.sender.try_send(Item::Close);
    }
}

/// A cloneable, nonblocking producer sharing the logger's level and drop count.
#[derive(Clone)]
pub struct LogHandle {
    sender: SyncSender<Item>,
    shared: Arc<Shared>,
}

impl LogHandle {
    /// Queues a message if its level meets the current threshold.
    pub fn log(&self, level: Level, message: impl Into<String>) {
        if level_number(level) >= self.shared.level.load(Ordering::Relaxed) {
            self.record(level, message.into());
        }
    }

    /// Queues a record without applying the level threshold.
    pub fn record(&self, level: Level, message: String) {
        if self.shared.closing.load(Ordering::Acquire) {
            return;
        }
        if let Err(TrySendError::Full(_)) = self
            .sender
            .try_send(Item::Record(Record { level, message }))
        {
            self.shared.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Changes the shared level threshold for subsequent calls to [`Self::log`].
    pub fn set_level(&self, level: Level) {
        self.shared
            .level
            .store(level_number(level), Ordering::Relaxed);
    }

    /// Returns the current shared level threshold.
    pub fn level(&self) -> Level {
        match self.shared.level.load(Ordering::Relaxed) {
            0 => Level::Debug,
            1 => Level::Info,
            2 => Level::Warn,
            3 => Level::Error,
            _ => Level::Fatal,
        }
    }
}

/// Routes core effects and transport notices into a logger.
pub struct RouterSink {
    handle: LogHandle,
}

impl RouterSink {
    /// Creates a sink using the supplied producer handle.
    pub fn new(handle: LogHandle) -> RouterSink {
        RouterSink { handle }
    }
}

impl Sink<Effect> for RouterSink {
    fn effect(&mut self, effect: Effect) {
        match effect {
            Effect::Log { level, message } => self.handle.record(level, message),
            Effect::SetLogLevel(level) => self.handle.set_level(level),
            Effect::RoutingDump(text) => self.handle.record(Level::Info, text),
            // Traffic monitoring is implemented in a later milestone.
            Effect::TrafficLog { .. } => {}
        }
    }

    fn notice(&mut self, notice: Notice) {
        let (level, message) = match notice {
            Notice::Bound { uri, local } => (Level::Info, format!("bound {uri} at {local}")),
            Notice::BindFailed { uri, error } => {
                (Level::Error, format!("failed to bind {uri}: {error}"))
            }
            Notice::BindRetry {
                uri,
                error,
                remaining,
            } => (
                Level::Warn,
                format!("retrying bind {uri}: {error}; remaining attempts: {remaining:?}"),
            ),
            Notice::AcceptError { uri, error } => {
                (Level::Error, format!("accept failed on {uri}: {error}"))
            }
            Notice::ClientRefused { ident } => (Level::Warn, format!("client refused: {ident}")),
            Notice::TaskFailed { client } => {
                (Level::Error, format!("client task failed: {client:?}"))
            }
        };
        self.handle.log(level, message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbus_broker_core::api::ClientId;
    use std::io;
    use std::sync::Mutex;
    use std::time::Instant;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl Buffer {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[test]
    fn filtering_and_queued_records() {
        let output = Buffer::default();
        let logger = Logger::new(output.clone(), Level::Info);
        let handle = logger.handle();
        let clone = handle.clone();
        handle.log(Level::Debug, "hidden");
        handle.log(Level::Info, "before");
        clone.set_level(Level::Error);
        assert_eq!(handle.level(), Level::Error);
        handle.log(Level::Warn, "hidden too");
        handle.record(Level::Debug, "already filtered".into());
        handle.log(Level::Fatal, "after");
        logger.close();
        assert_eq!(
            output.text(),
            "INFO before\nDEBUG already filtered\nFATAL after\n"
        );
    }

    #[test]
    fn effects_and_notices() {
        let output = Buffer::default();
        let logger = Logger::new(output.clone(), Level::Debug);
        let mut sink = RouterSink::new(logger.handle());
        sink.effect(Effect::SetLogLevel(Level::Fatal));
        sink.notice(Notice::ClientRefused {
            ident: "hidden-peer".into(),
        });
        sink.effect(Effect::Log {
            level: Level::Debug,
            message: "core".into(),
        });
        sink.effect(Effect::RoutingDump("routes".into()));
        sink.effect(Effect::TrafficLog {
            sender_inbox: Default::default(),
            dest_inbox: Default::default(),
            topic: Default::default(),
            reply_topic: Default::default(),
            payload: Default::default(),
        });
        sink.effect(Effect::SetLogLevel(Level::Debug));
        sink.notice(Notice::Bound {
            uri: "uri".into(),
            local: "local".into(),
        });
        sink.notice(Notice::BindFailed {
            uri: "uri".into(),
            error: "oops".into(),
        });
        sink.notice(Notice::BindRetry {
            uri: "uri".into(),
            error: "oops".into(),
            remaining: Some(2),
        });
        sink.notice(Notice::AcceptError {
            uri: "uri".into(),
            error: "oops".into(),
        });
        sink.notice(Notice::ClientRefused {
            ident: "peer".into(),
        });
        sink.notice(Notice::TaskFailed {
            client: ClientId(7),
        });
        logger.close();
        assert!(!output.text().contains("hidden-peer"));
        assert_eq!(
            output.text(),
            concat!(
                "DEBUG core\n",
                "INFO routes\n",
                "INFO bound uri at local\n",
                "ERROR failed to bind uri: oops\n",
                "WARN retrying bind uri: oops; remaining attempts: Some(2)\n",
                "ERROR accept failed on uri: oops\n",
                "WARN client refused: peer\n",
                "ERROR client task failed: ClientId(7)\n"
            )
        );
    }

    struct BlockingWriter {
        output: Buffer,
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        dropped: Option<mpsc::Sender<()>>,
    }
    impl Drop for BlockingWriter {
        fn drop(&mut self) {
            if let Some(sender) = self.dropped.take() {
                let _ = sender.send(());
            }
        }
    }
    impl Write for BlockingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let _ = self.entered.send(());
            let _ = self.release.recv();
            self.output.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn blocked_writer_drops_without_blocking_producers() {
        let output = Buffer::default();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let logger = Logger::new(
            BlockingWriter {
                output: output.clone(),
                entered: entered_tx,
                release: release_rx,
                dropped: None,
            },
            Level::Debug,
        );
        let handle = logger.handle();
        let mut sink = RouterSink::new(handle.clone());
        handle.log(Level::Info, "first");
        entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let (finished_tx, finished_rx) = mpsc::channel();
        thread::spawn(move || {
            for _ in 0..5000 {
                handle.log(Level::Info, "queued");
                sink.effect(Effect::Log {
                    level: Level::Info,
                    message: "effect".into(),
                });
            }
            finished_tx.send(()).unwrap();
        });
        finished_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        drop(release_tx);
        logger.close();
        let text = output.text();
        let written = text
            .lines()
            .filter(|line| line.starts_with("INFO "))
            .count();
        let dropped: usize = text
            .lines()
            .filter_map(|line| line.strip_prefix("WARN "))
            .filter_map(|line| line.strip_suffix(" log records dropped"))
            .map(|count| count.parse::<usize>().unwrap())
            .sum();
        assert!(dropped > 0);
        assert_eq!(10_001 - written, dropped);
    }

    #[test]
    fn close_times_out_with_live_handles_and_blocked_writer() {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let logger = Logger::new(
            BlockingWriter {
                output: Buffer::default(),
                entered: entered_tx,
                release: release_rx,
                dropped: None,
            },
            Level::Info,
        );
        let handle = logger.handle();
        handle.log(Level::Info, "blocked");
        entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        thread::spawn(move || {
            let start = Instant::now();
            logger.close();
            done_tx.send(start.elapsed()).unwrap();
        });
        let elapsed = done_rx.recv_timeout(Duration::from_millis(3500)).unwrap();
        assert!(elapsed >= Duration::from_millis(1800));
        assert!(elapsed < Duration::from_millis(3500));
        drop(release_tx);
    }

    #[test]
    fn close_times_out_with_full_queue_and_blocked_writer() {
        let output = Buffer::default();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (dropped_tx, dropped_rx) = mpsc::channel();
        let logger = Logger::new(
            BlockingWriter {
                output: output.clone(),
                entered: entered_tx,
                release: release_rx,
                dropped: Some(dropped_tx),
            },
            Level::Info,
        );
        let handle = logger.handle();
        handle.log(Level::Info, "blocked");
        entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let producer = handle.clone();
        let (produced_tx, produced_rx) = mpsc::channel();
        thread::spawn(move || {
            for _ in 0..1024 {
                producer.log(Level::Info, "queued");
            }
            produced_tx.send(()).unwrap();
        });
        produced_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        thread::spawn(move || {
            let start = Instant::now();
            logger.close();
            done_tx.send(start.elapsed()).unwrap();
        });
        let elapsed = done_rx.recv_timeout(Duration::from_millis(3500)).unwrap();
        assert!(elapsed >= Duration::from_millis(1800));
        assert!(elapsed < Duration::from_millis(3500));
        drop(release_tx);
        dropped_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(output.text().lines().count(), 1025);
        assert_eq!(handle.level(), Level::Info);
    }
    #[test]
    fn notice_threshold_filters_warn() {
        let output = Buffer::default();
        let logger = Logger::new(output.clone(), Level::Error);
        let mut sink = RouterSink::new(logger.handle());
        sink.notice(Notice::ClientRefused {
            ident: "peer".into(),
        });
        sink.notice(Notice::AcceptError {
            uri: "uri".into(),
            error: "oops".into(),
        });
        logger.close();
        assert_eq!(output.text(), "ERROR accept failed on uri: oops\n");
    }

    #[test]
    fn flushes_records_and_final_report() {
        struct CountingWriter(Arc<AtomicUsize>);
        impl Write for CountingWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }
        let count = Arc::new(AtomicUsize::new(0));
        let logger = Logger::new(CountingWriter(Arc::clone(&count)), Level::Info);
        logger.handle().log(Level::Info, "record");
        logger.close();
        assert_eq!(count.load(Ordering::Relaxed), 2);
    }
}
