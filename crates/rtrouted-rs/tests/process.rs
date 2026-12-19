//! Process-level listener startup tests.
#![forbid(unsafe_code)]
use rbus_broker::{Paths, RouterApp};
use rbus_transport::{TcpKind, UnixKind};
use std::{
    ffi::OsString,
    io::{BufRead, BufReader, Read},
    net::TcpListener,
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        net::UnixStream,
    },
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "broker-process-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[test]
fn child_process() {
    let Some(dir) = std::env::var_os("RTR_CHILD_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let paths = Paths {
        pid_file: std::env::var_os("RTR_CHILD_PID_FILE")
            .map_or_else(|| dir.join("pid"), PathBuf::from),
        rbus_dir: std::env::var_os("RTR_CHILD_RBUS_DIR")
            .map_or_else(|| dir.join("rbus"), PathBuf::from),
        default_uri: format!("unix://{}", dir.join("broker.sock").display()),
        config_file: dir.join("config"),
        monitor_marker: dir.join("monitor"),
    };
    let mut app = RouterApp::new()
        .register(UnixKind::default())
        .register(TcpKind)
        .paths(paths);
    if let Ok(ms) = std::env::var("RTR_CHILD_DEADLINE_MS") {
        app = app.bind_deadline(Duration::from_millis(ms.parse().unwrap()));
    }
    let raw_args = std::env::var_os("RTR_CHILD_ARGS").unwrap_or_default();
    let args: Vec<OsString> = raw_args
        .as_bytes()
        .split(|byte| *byte == b'\n')
        .filter(|arg| !arg.is_empty())
        .map(|arg| OsString::from_vec(arg.to_vec()))
        .collect();
    std::process::exit(app.run(args).into());
}
#[test]
fn p3_no_listener_exits_all_failed() {
    let dir = Temp::new();
    let args = vec![
        "-s".into(),
        format!("unix://{}", dir.0.join("missing/a").display()),
        "-s".into(),
        format!("unix://{}", dir.0.join("missing/b").display()),
    ];
    let child = Running::start_with_deadline(&dir, &args, None, None, Some(1000));
    let (status, _, stderr) = child.finish();
    assert_eq!(status.code(), Some(2), "{}", stderr);
    assert!(stderr.contains("all binds failed"), "{}", stderr);
    assert!(
        stderr.lines().any(|line| line.contains("all binds failed")
            && line.contains(&args[1])
            && line.contains(&args[3])),
        "{stderr}"
    );
}
#[test]
fn p3_no_listener_exits_deadline() {
    let dir = Temp::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let args = vec![
        "-s".into(),
        format!("tcp://{}", listener.local_addr().unwrap()),
    ];
    let started = Instant::now();
    let child = Running::start_with_deadline(&dir, &args, None, None, Some(500));
    let (status, _, stderr) = child.finish();
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "child exited before bind deadline: {:?}",
        started.elapsed()
    );
    assert_eq!(status.code(), Some(2), "{}", stderr);
    assert!(
        stderr.contains("nothing bound within the deadline"),
        "{}",
        stderr
    );
}
#[test]
fn p3_no_listener_exits_one_bound() {
    let dir = Temp::new();
    let socket = dir.0.join("broker.sock");
    let args = vec![
        "-s".into(),
        format!("unix://{}", socket.display()),
        "-s".into(),
        "bad://invalid".into(),
    ];
    let mut child = Running::start_with_deadline(&dir, &args, None, None, Some(500));
    let _client = child.connect(&socket);
    thread::sleep(Duration::from_millis(700));
    assert!(
        child.child.try_wait().unwrap().is_none(),
        "child exited after binding"
    );
    stop(&child);
    check_exit(child.finish(), 0);
}

#[test]
fn p3_secondary_listener_keeps_retrying_after_deadline() {
    let dir = Temp::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let socket = dir.0.join("broker.sock");
    let args = vec![
        "-s".into(),
        format!("unix://{}", socket.display()),
        "-s".into(),
        format!("tcp://{address}"),
    ];
    let mut child = Running::start_with_deadline(&dir, &args, None, None, Some(500));
    let _client = child.connect(&socket);
    thread::sleep(Duration::from_millis(1200));
    drop(listener);
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        if std::net::TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok() {
            break;
        }
        assert!(
            child.child.try_wait().unwrap().is_none(),
            "child exited before TCP listener started"
        );
        assert!(Instant::now() < deadline, "TCP listener did not start");
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        child.child.try_wait().unwrap().is_none(),
        "child exited after TCP listener started"
    );
    stop(&child);
    check_exit(child.finish(), 0);
}

const TIMEOUT: Duration = Duration::from_secs(10);

// The guard reaps the child even if an assertion or a timed wait fails.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
    reader: Option<thread::JoinHandle<String>>,
}
impl Running {
    fn start(
        dir: &Temp,
        args: &[String],
        pid: Option<&std::path::Path>,
        rbus: Option<&std::path::Path>,
    ) -> Self {
        Self::start_with_deadline(dir, args, pid, rbus, None)
    }
    fn start_with_deadline(
        dir: &Temp,
        args: &[String],
        pid: Option<&std::path::Path>,
        rbus: Option<&std::path::Path>,
        deadline: Option<u64>,
    ) -> Self {
        Self::start_raw(dir, OsString::from(args.join("\n")), pid, rbus, deadline)
    }
    fn start_raw(
        dir: &Temp,
        args: OsString,
        pid: Option<&std::path::Path>,
        rbus: Option<&std::path::Path>,
        deadline: Option<u64>,
    ) -> Self {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["child_process", "--exact", "--nocapture"])
            .env("RTR_CHILD_DIR", &dir.0)
            .env("RTR_CHILD_ARGS", args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(ms) = deadline {
            command.env("RTR_CHILD_DEADLINE_MS", ms.to_string());
        }
        if let Some(path) = pid {
            command.env("RTR_CHILD_PID_FILE", path);
        }
        if let Some(path) = rbus {
            command.env("RTR_CHILD_RBUS_DIR", path);
        }
        let mut child = command.spawn().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        let reader = thread::spawn(move || {
            let mut all = String::new();
            for line in BufReader::new(stderr).lines() {
                let line = line.unwrap();
                all.push_str(&line);
                all.push('\n');
                let _ = tx.send(line);
            }
            all
        });
        Self {
            child,
            lines,
            reader: Some(reader),
        }
    }
    fn line(&mut self, needle: &str) -> String {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(remaining)
                .unwrap_or_else(|error| panic!("waiting for {needle:?}: {error}"));
            if line.contains(needle) {
                return line;
            }
        }
    }
    fn connect(&mut self, socket: &std::path::Path) -> UnixStream {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(stream) = UnixStream::connect(socket) {
                return stream;
            }
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "child exited before listener started"
            );
            assert!(
                Instant::now() < deadline,
                "listener did not start: {}",
                socket.display()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
    fn signal(&self, signal: rustix::process::Signal) {
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(self.child.id() as i32).unwrap(),
            signal,
        )
        .unwrap();
    }
    fn finish(mut self) -> (std::process::ExitStatus, String, String) {
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "child did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        let mut stdout = String::new();
        self.child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut stdout)
            .unwrap();
        let stderr = self.reader.take().unwrap().join().unwrap();
        (status, stdout, stderr)
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}
fn check_exit(result: (std::process::ExitStatus, String, String), code: i32) -> (String, String) {
    let (status, stdout, stderr) = result;
    assert_eq!(
        status.code(),
        Some(code),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    (stdout, stderr)
}
fn stop(child: &Running) {
    child.signal(rustix::process::Signal::TERM);
}

#[test]
fn p1_second_instance_exit_12() {
    let dir = Temp::new();
    let mut first = Running::start(&dir, &[], None, None);
    let _client = first.connect(&dir.0.join("broker.sock"));
    for args in [vec![], vec!["--help".into()]] {
        let second = Running::start(&dir, &args, None, None);
        let (_, stderr) = check_exit(second.finish(), 12);
        assert!(
            stderr.contains("another instance of rtrouted is already running"),
            "{stderr}"
        );
    }
    stop(&first);
    check_exit(first.finish(), 0);
}
#[test]
fn p1_unopenable_pid_file_exits_0() {
    let dir = Temp::new();
    let child = Running::start(&dir, &[], Some(&dir.0.join("missing/pid")), None);
    let (_, stderr) = check_exit(child.finish(), 0);
    assert!(stderr.contains("cannot open pid file:"), "{stderr}");
}
fn signal_cleans_up(signal: rustix::process::Signal) {
    let dir = Temp::new();
    let socket = dir.0.join("broker.sock");
    let pid = dir.0.join("pid");
    let mut child = Running::start(&dir, &[], None, None);
    let _client = child.connect(&socket);
    assert!(pid.exists());
    child.signal(signal);
    check_exit(child.finish(), 0);
    assert!(!socket.exists());
    assert!(!pid.exists());
}
#[test]
fn p4_sigterm_cleans_up() {
    signal_cleans_up(rustix::process::Signal::TERM);
}
#[test]
fn p4_sigint_cleans_up() {
    signal_cleans_up(rustix::process::Signal::INT);
}
#[test]
fn p4_term_while_binds_pending() {
    let dir = Temp::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let args = vec![
        "-s".into(),
        format!("tcp://{}", listener.local_addr().unwrap()),
    ];
    let mut child = Running::start(&dir, &args, None, None);
    child.line("retrying bind");
    stop(&child);
    check_exit(child.finish(), 0);
    assert!(!dir.0.join("pid").exists());
}
#[test]
fn p7_rundir_created() {
    let dir = Temp::new();
    let mut child = Running::start(&dir, &[], None, None);
    let _client = child.connect(&dir.0.join("broker.sock"));
    assert!(dir.0.join("rbus").is_dir());
    stop(&child);
    check_exit(child.finish(), 0);
}
#[test]
fn p7_rundir_failure_warns_and_continues() {
    let dir = Temp::new();
    let mut child = Running::start(&dir, &[], None, Some(&dir.0.join("missing/rbus")));
    child.line("cannot create runtime directory:");
    let _client = child.connect(&dir.0.join("broker.sock"));
    stop(&child);
    check_exit(child.finish(), 0);
}
#[test]
fn max_clients_reaches_transport() {
    let dir = Temp::new();
    let args = vec!["--max-clients".into(), "1".into()];
    let mut child = Running::start(&dir, &args, None, None);
    let socket = dir.0.join("broker.sock");
    let mut first = child.connect(&socket);
    let mut second = child.connect(&socket);
    second.set_read_timeout(Some(TIMEOUT)).unwrap();
    child.line("client refused");
    let mut buffer = [0];
    match second.read(&mut buffer) {
        Ok(0) => (),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            ) => {}
        result => panic!("expected server to close second connection, got {result:?}"),
    }
    first
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        matches!(first.read(&mut buffer), Err(ref error) if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
    );
    stop(&child);
    check_exit(child.finish(), 0);
}
#[test]
fn error_level_filters_client_refused_notice() {
    let dir = Temp::new();
    let args = vec![
        "-l".into(),
        "error".into(),
        "--max-clients".into(),
        "1".into(),
    ];
    let mut child = Running::start(&dir, &args, None, None);
    let socket = dir.0.join("broker.sock");
    let _first = child.connect(&socket);
    let mut second = child.connect(&socket);
    second.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut buffer = [0];
    match second.read(&mut buffer) {
        Ok(0) => (),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            ) => {}
        result => panic!("expected server to close second connection, got {result:?}"),
    }
    stop(&child);
    let (_, stderr) = check_exit(child.finish(), 0);
    assert!(
        !stderr.lines().any(|line| line.contains("client refused")),
        "{stderr}"
    );
}
#[test]
fn d26_non_utf8_socket_exits_1() {
    let dir = Temp::new();
    let mut socket = dir.0.join("bad-").into_os_string().into_vec();
    socket.push(0xff);
    let socket = PathBuf::from(OsString::from_vec(socket));
    let mut args = b"-s\nunix://".to_vec();
    args.extend_from_slice(socket.as_os_str().as_bytes());
    let child = Running::start_raw(&dir, OsString::from_vec(args), None, None, None);
    let (_, stderr) = check_exit(child.finish(), 1);
    assert!(
        stderr.lines().any(|line| line.contains("not UTF-8")),
        "{stderr}"
    );
    assert!(!dir.0.join("pid").exists());
    assert!(!socket.exists());
    assert!(!dir.0.join("broker.sock").exists());
}
#[test]
fn log_level_reaches_core_and_sink() {
    for debug in [true, false] {
        let dir = Temp::new();
        let args = if debug {
            vec!["-l".into(), "debug".into()]
        } else {
            vec!["--max-clients".into(), "1".into()]
        };
        let mut child = Running::start(&dir, &args, None, None);
        let _client = child.connect(&dir.0.join("broker.sock"));
        if debug {
            let line = child.line("new client");
            assert!(line.starts_with("DEBUG"), "{line}");
        } else {
            let _second = child.connect(&dir.0.join("broker.sock"));
            child.line("client refused");
        }
        stop(&child);
        let (_, stderr) = check_exit(child.finish(), 0);
        if !debug {
            assert!(
                !stderr.lines().any(|line| line.starts_with("DEBUG")),
                "{stderr}"
            );
        }
    }
}
#[test]
fn help_exits_0() {
    let dir = Temp::new();
    let child = Running::start(&dir, &["--help".into()], None, None);
    let (stdout, _) = check_exit(child.finish(), 0);
    assert!(stdout.contains("rtrouted-rs"), "{stdout}");
    assert!(stdout.contains("--max-clients"), "{stdout}");
    assert!(!dir.0.join("pid").exists());
}
