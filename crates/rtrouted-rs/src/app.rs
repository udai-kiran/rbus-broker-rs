//! Application wiring for `rtrouted-rs`.

use crate::{
    cli,
    logsink::{LogHandle, Logger, RouterSink},
    pidlock, rundir,
};
use rbus_broker_core::{
    api::{BrokerConfig, Level},
    broker::Broker,
};
use rbus_transport::{BuildError, Builder, Config, Registry, Retry, StreamKind};
use std::{ffi::OsString, future::Future, path::PathBuf, sync::Arc, time::Duration};
use tokio::task::JoinSet;

/// Files and default listener used by the router process.
pub struct Paths {
    /// Process lock file.
    pub pid_file: PathBuf,
    /// Runtime marker directory.
    pub rbus_dir: PathBuf,
    /// Listener used when none is specified.
    pub default_uri: String,
    /// Default configuration file.
    pub config_file: PathBuf,
    /// Traffic monitor marker.
    pub monitor_marker: PathBuf,
}
impl Default for Paths {
    fn default() -> Self {
        Self {
            pid_file: "/tmp/rtrouted.pid".into(),
            rbus_dir: "/tmp/.rbus".into(),
            default_uri: "unix:///tmp/rtrouted".into(),
            config_file: "/etc/rtrouted.conf".into(),
            monitor_marker: "/nvram/rtrouted_traffic_monitor".into(),
        }
    }
}
/// Configuration for a running server.
pub struct ServeOptions {
    /// Requested listener URIs.
    pub uris: Vec<String>,
    /// Transport limits.
    pub config: Config,
    /// Initial broker configuration.
    pub broker: BrokerConfig,
    /// Time allowed for the first listener to bind.
    pub bind_deadline: Duration,
}
/// Reason the server finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The server stopped normally.
    Stopped,
    /// No listener could be established in time.
    NoListener,
}
// rbus src/rtmessage/rtrouted.c:2086
fn retry_for(index: usize) -> Retry {
    if index == 0 {
        Retry::Bounded
    } else {
        Retry::Forever
    }
}

/// Runs the broker and its listeners until stopped or startup fails.
pub async fn serve(
    options: ServeOptions,
    registry: Registry,
    log: LogHandle,
    stop: impl Future<Output = ()>,
) -> Result<Outcome, BuildError> {
    let (server, handle) = Builder::new(options.config, registry)
        .build(Broker::new(options.broker), RouterSink::new(log.clone()))?;
    let mut requests = JoinSet::new();
    for (index, uri) in options.uris.iter().cloned().enumerate() {
        let handle = handle.clone();
        requests.spawn(async move {
            let result = handle.listen(&uri, retry_for(index)).await;
            (uri, result)
        });
    }
    let run = server.run();
    tokio::pin!(run);
    tokio::pin!(stop);
    let deadline = tokio::time::sleep(options.bind_deadline);
    tokio::pin!(deadline);
    let mut bound = false;
    let mut errors = Vec::new();
    loop {
        tokio::select! {
            biased;
            () = &mut stop => { handle.stop().await; run.await; return Ok(Outcome::Stopped); }
            () = &mut run => return Ok(Outcome::Stopped),
            result = requests.join_next(), if !requests.is_empty() => {
                match result.expect("nonempty join set") {
                    Ok((_, Ok(_))) => bound = true,
                    Ok((uri, Err(error))) => errors.push(format!("{uri}: {error}")),
                    Err(error) => errors.push(format!("listener task failed: {error}")),
                }
            }
            () = std::future::ready(()), if !bound && requests.is_empty() => {
                log.log(Level::Fatal, format!("all binds failed: {}", errors.join(", ")));
                handle.stop().await; run.await; return Ok(Outcome::NoListener);
            }
            () = &mut deadline, if !bound => {
                while let Some(result) = requests.try_join_next() {
                    match result {
                        Ok((_, Ok(_))) => bound = true,
                        Ok((uri, Err(error))) => errors.push(format!("{uri}: {error}")),
                        Err(error) => errors.push(format!("listener task failed: {error}")),
                    }
                }
                if bound { continue; }
                log.log(Level::Fatal, format!("nothing bound within the deadline: URIs {:?}; errors: {}", options.uris, errors.join(", ")));
                handle.stop().await; run.await; return Ok(Outcome::NoListener);
            }
        }
    }
}
/// Configures and runs a router process.
pub struct RouterApp {
    paths: Paths,
    kinds: Vec<Arc<dyn StreamKind>>,
    bind_deadline: Duration,
}
impl Default for RouterApp {
    fn default() -> Self {
        Self::new()
    }
}
impl RouterApp {
    /// Creates an app with default paths and no stream kinds.
    pub fn new() -> Self {
        Self {
            paths: Paths::default(),
            kinds: Vec::new(),
            bind_deadline: Duration::from_secs(180),
        }
    }
    /// Registers a stream kind for use by listeners.
    pub fn register(mut self, kind: impl StreamKind) -> Self {
        self.kinds.push(Arc::new(kind));
        self
    }
    /// Overrides the process paths.
    pub fn paths(mut self, paths: Paths) -> Self {
        self.paths = paths;
        self
    }
    /// Overrides the first-listener deadline.
    pub fn bind_deadline(mut self, deadline: Duration) -> Self {
        self.bind_deadline = deadline;
        self
    }
    /// Runs the app with command-line arguments, returning a process exit code.
    pub fn run(self, args: impl IntoIterator<Item = OsString>) -> u8 {
        let logger = Logger::new(std::io::stderr(), Level::Info);
        let log = logger.handle();
        // rbus src/rtmessage/rtrouted.c:1938-1953
        let lock = match pidlock::acquire(&self.paths.pid_file) {
            pidlock::Acquire::Held => {
                log.log(
                    Level::Warn,
                    "another instance of rtrouted is already running",
                );
                logger.close();
                return 12;
            }
            pidlock::Acquire::Unopenable(error) => {
                log.log(Level::Error, format!("cannot open pid file: {error}"));
                logger.close();
                return 0;
            }
            pidlock::Acquire::Locked(lock) => lock,
        };
        if let Some(warning) = lock.warning() {
            log.log(Level::Warn, warning);
        }
        let code = self.run_locked(args, &log);
        logger.close();
        lock.release();
        code
    }
    fn run_locked(self, args: impl IntoIterator<Item = OsString>, log: &LogHandle) -> u8 {
        let options = match cli::parse(args, &self.paths.default_uri) {
            cli::Parsed::Help { warnings } => {
                for warning in warnings {
                    log.log(Level::Warn, warning);
                }
                let _ = std::io::Write::write_all(&mut std::io::stdout(), cli::HELP.as_bytes());
                return 0;
            }
            cli::Parsed::Refused { reason, warnings } => {
                for warning in warnings {
                    log.log(Level::Warn, warning);
                }
                log.log(Level::Fatal, reason);
                return 1;
            }
            cli::Parsed::Run { options, warnings } => {
                for warning in warnings {
                    log.log(Level::Warn, warning);
                }
                options
            }
        };
        if let Some(level) = options.log_level {
            log.set_level(level);
        }
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                log.log(Level::Fatal, format!("cannot create runtime: {error}"));
                return 1;
            }
        };
        runtime.block_on(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let mut term = match signal(SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(error) => {
                    log.log(
                        Level::Fatal,
                        format!("cannot install SIGTERM handler: {error}"),
                    );
                    return 1;
                }
            };
            let mut int = match signal(SignalKind::interrupt()) {
                Ok(signal) => signal,
                Err(error) => {
                    log.log(
                        Level::Fatal,
                        format!("cannot install SIGINT handler: {error}"),
                    );
                    return 1;
                }
            };
            if let Err(error) = rundir::create(&self.paths.rbus_dir) {
                log.log(
                    Level::Warn,
                    format!("cannot create runtime directory: {error}"),
                );
            }
            let config_file = options
                .config_file
                .map(PathBuf::from)
                .unwrap_or(self.paths.config_file);
            if config_file.exists() {
                log.log(
                    Level::Warn,
                    format!(
                        "configuration file {} is not read yet",
                        config_file.display()
                    ),
                );
            }
            if options.debug_route || self.paths.monitor_marker.exists() {
                log.log(Level::Warn, "traffic monitor is not implemented yet");
            }
            let mut registry = Registry::default();
            for kind in self.kinds {
                if let Err(error) = registry.register(kind) {
                    log.log(Level::Fatal, error.to_string());
                    return 1;
                }
            }
            let mut config = Config::default();
            if let Some(max_clients) = options.max_clients {
                config.max_clients = max_clients;
            }
            let broker = BrokerConfig {
                euid: rustix::process::geteuid().as_raw(),
                traffic_monitor: false,
                log_level: log.level(),
            };
            let stop = async {
                tokio::select! { _ = term.recv() => (), _ = int.recv() => () }
            };
            match serve(
                ServeOptions {
                    uris: options.sockets,
                    config,
                    broker,
                    bind_deadline: self.bind_deadline,
                },
                registry,
                log.clone(),
                stop,
            )
            .await
            {
                Ok(Outcome::Stopped) => 0,
                Ok(Outcome::NoListener) => 2,
                Err(error) => {
                    log.log(Level::Fatal, error.to_string());
                    1
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_listener_has_bounded_retry() {
        assert!(matches!(retry_for(0), Retry::Bounded));
        assert!(matches!(retry_for(1), Retry::Forever));
        assert!(matches!(retry_for(usize::MAX), Retry::Forever));
    }
}
