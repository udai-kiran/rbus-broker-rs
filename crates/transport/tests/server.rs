//! Integration tests for the public transport API.
#![forbid(unsafe_code)]

use bytes::Bytes;
use rbus_transport::{
    Builder, Config, Notice, Registry, Retry, ServerHandle, Sink, TcpKind, UnixKind,
};
use rbus_transport_api::{Action, CloseReason, Event, EventKind, Handler, Peer};
use rbus_wire::frame::{Flags, RawFrame, RawHeader};
use std::{
    future::Future,
    os::unix::fs::MetadataExt,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, UnixStream},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(5);
static NEXT: AtomicU64 = AtomicU64::new(0);
trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}
type Client = Box<dyn Socket>;
type Script = Box<dyn FnMut(&Event) -> Vec<Action<u32>> + Send>;
struct Stub {
    events: mpsc::UnboundedSender<Event>,
    script: Script,
}
impl Handler for Stub {
    type Effect = u32;
    fn handle(&mut self, event: Event) -> Vec<Action<u32>> {
        let actions = (self.script)(&event);
        self.events.send(event).unwrap();
        actions
    }
}
struct Recorder(mpsc::UnboundedSender<Notice>, mpsc::UnboundedSender<u32>);
impl Sink<u32> for Recorder {
    fn effect(&mut self, effect: u32) {
        self.1.send(effect).unwrap();
    }
    fn notice(&mut self, notice: Notice) {
        self.0.send(notice).unwrap();
    }
}
#[derive(Clone, Copy)]
enum Kind {
    Unix,
    Tcp,
}
struct Harness {
    handle: ServerHandle,
    task: JoinHandle<()>,
    local: String,
    path: Option<PathBuf>,
    events: mpsc::UnboundedReceiver<Event>,
    notices: mpsc::UnboundedReceiver<Notice>,
    effects: mpsc::UnboundedReceiver<u32>,
}
impl Harness {
    async fn new(kind: Kind, config: Config, script: Script) -> Self {
        let mut registry = Registry::default();
        registry.register(Arc::new(UnixKind::default())).unwrap();
        registry.register(Arc::new(TcpKind)).unwrap();
        let (et, events) = mpsc::unbounded_channel();
        let (nt, notices) = mpsc::unbounded_channel();
        let (ft, effects) = mpsc::unbounded_channel();
        let (server, handle) = Builder::new(config, registry)
            .build(Stub { events: et, script }, Recorder(nt, ft))
            .unwrap();
        let task = tokio::spawn(server.run());
        let path = match kind {
            Kind::Unix => Some(std::env::temp_dir().join(format!(
                "rb-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ))),
            Kind::Tcp => None,
        };
        let uri = path.as_ref().map_or_else(
            || "tcp://127.0.0.1:0".to_string(),
            |p| format!("unix://{}", p.display()),
        );
        let local = timeout(LIMIT, handle.listen(&uri, Retry::Bounded))
            .await
            .unwrap()
            .unwrap()
            .local;
        Self {
            handle,
            task,
            local,
            path,
            events,
            notices,
            effects,
        }
    }
    async fn connect(&self) -> Client {
        if let Some(path) = &self.path {
            Box::new(
                timeout(LIMIT, UnixStream::connect(path))
                    .await
                    .unwrap()
                    .unwrap(),
            )
        } else {
            Box::new(
                timeout(
                    LIMIT,
                    TcpStream::connect(self.local.trim_start_matches("tcp://")),
                )
                .await
                .unwrap()
                .unwrap(),
            )
        }
    }
    async fn event(&mut self) -> EventKind {
        timeout(LIMIT, self.events.recv())
            .await
            .unwrap()
            .unwrap()
            .kind
    }
    async fn stop(self) {
        self.handle.stop().await;
        timeout(LIMIT, self.task).await.unwrap().unwrap();
        if let Some(path) = self.path {
            assert!(!path.exists());
        }
    }
}
fn frame(seq: u32, payload: &[u8]) -> RawFrame {
    RawFrame::new(
        RawHeader {
            seq,
            flags: Flags::NONE,
            control_data: 0,
            topic: Bytes::from_static(b"test"),
            reply_topic: Bytes::new(),
            roundtrip: None,
        },
        Bytes::copy_from_slice(payload),
    )
}
fn echo() -> Script {
    Box::new(|event| match &event.kind {
        EventKind::Frame { client, frame } => vec![Action::Send {
            client: *client,
            frame: frame.clone(),
        }],
        _ => vec![],
    })
}
async fn send(client: &mut Client, frame: &RawFrame) {
    timeout(LIMIT, client.write_all(&frame.encode_unchecked().unwrap()))
        .await
        .unwrap()
        .unwrap();
}
async fn receive(client: &mut Client, frame: &RawFrame) {
    let expected = frame.encode_unchecked().unwrap();
    let mut got = vec![0; expected.len()];
    timeout(LIMIT, client.read_exact(&mut got))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, expected);
}
async fn both<F>(f: F)
where
    F: Fn(Kind) -> Pin<Box<dyn Future<Output = ()>>>,
{
    for kind in [Kind::Unix, Kind::Tcp] {
        timeout(LIMIT * 3, f(kind)).await.unwrap();
    }
}
fn connected(event: EventKind) -> rbus_transport_api::ClientId {
    if let EventKind::Connected { client, .. } = event {
        client
    } else {
        panic!("expected connection: {event:?}")
    }
}
fn closed(event: EventKind, expected: CloseReason) {
    assert!(
        matches!(event, EventKind::Closed { reason, .. } if reason == expected),
        "{event:?}"
    );
}

#[tokio::test]
async fn t1_one_connected_one_closed() {
    both(|kind| Box::pin(async move {
    let mut h = Harness::new(kind, Config::default(), echo()).await; let c = h.connect().await; let id = connected(h.event().await); drop(c);
    assert!(matches!(h.event().await, EventKind::Closed { client, reason: CloseReason::Eof } if client == id));
    h.handle.stop().await; timeout(LIMIT, &mut h.task).await.unwrap().unwrap();
    assert!(h.events.try_recv().is_err());
    if let Some(path) = h.path { assert!(!path.exists()); }
})).await;
}
#[tokio::test]
async fn t2_arrival_order() {
    both(|kind| Box::pin(async move {
    let mut h = Harness::new(kind, Config::default(), echo()).await; let mut c = h.connect().await; connected(h.event().await);
    for n in 0..5 { send(&mut c, &frame(n, b"x")).await; }
    for n in 0..5 { assert!(matches!(h.event().await, EventKind::Frame { frame, .. } if frame.header.seq == n)); receive(&mut c, &frame(n, b"x")).await; }
    h.stop().await;
})).await;
}
#[tokio::test]
async fn connected_send_empty_timed_and_half_close() {
    both(|kind| {
        Box::pin(async move {
            let script: Script = Box::new(|e| match &e.kind {
                EventKind::Connected { client, .. } => vec![Action::Send {
                    client: *client,
                    frame: frame(9, b""),
                }],
                EventKind::Frame { client, frame } => vec![Action::Send {
                    client: *client,
                    frame: frame.clone(),
                }],
                _ => vec![],
            });
            let mut h = Harness::new(kind, Config::default(), script).await;
            let mut c = h.connect().await;
            connected(h.event().await);
            receive(&mut c, &frame(9, b"")).await;
            let mut timed = frame(1, b"");
            timed.header.roundtrip = Some([1, 2, 3, 4, 5]);
            send(&mut c, &timed).await;
            timeout(LIMIT, c.shutdown()).await.unwrap().unwrap();
            receive(&mut c, &timed).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            closed(h.event().await, CloseReason::Eof);
            h.stop().await;
        })
    })
    .await;
}
async fn malformed(kind: Kind, bytes: Vec<u8>, config: Config, reason: CloseReason) {
    let mut h = Harness::new(kind, config, echo()).await;
    let mut c = h.connect().await;
    connected(h.event().await);
    timeout(LIMIT, c.write_all(&bytes)).await.unwrap().unwrap();
    closed(h.event().await, reason);
    h.stop().await;
}
#[tokio::test]
async fn d2_bad_header_disconnects() {
    both(|kind| {
        Box::pin(async move {
            malformed(kind, vec![0; 6], Config::default(), CloseReason::BadFrame).await;
        })
    })
    .await;
}
#[tokio::test]
async fn d3_oversized_payload_disconnects() {
    both(|kind| {
        Box::pin(async move {
            let bytes = frame(1, b"too long").encode_unchecked().unwrap().to_vec();
            malformed(
                kind,
                bytes,
                Config {
                    max_payload: 3,
                    ..Config::default()
                },
                CloseReason::BadFrame,
            )
            .await;
        })
    })
    .await;
}
#[tokio::test]
async fn d14_583_refused_from_preamble() {
    both(|kind| {
        Box::pin(async move {
            let mut bytes = frame(1, b"x").encode_unchecked().unwrap()[..6].to_vec();
            bytes[4..6].copy_from_slice(&583u16.to_be_bytes());
            malformed(kind, bytes, Config::default(), CloseReason::BadFrame).await;
        })
    })
    .await;
}
#[tokio::test]
async fn d12_header_length_mismatch_disconnects() {
    both(|kind| {
        Box::pin(async move {
            let mut bytes = frame(1, b"x").encode_unchecked().unwrap().to_vec();
            bytes.resize(52, 0);
            bytes[4..6].copy_from_slice(&52u16.to_be_bytes());
            bytes[50..52].copy_from_slice(&[0xaa, 0xaa]);
            malformed(kind, bytes, Config::default(), CloseReason::BadFrame).await;
        })
    })
    .await;
}
#[tokio::test]
async fn truncated_tail_read_error() {
    both(|kind| {
        Box::pin(async move {
            let mut h = Harness::new(kind, Config::default(), echo()).await;
            let mut c = h.connect().await;
            connected(h.event().await);
            let bytes = frame(1, b"abc").encode_unchecked().unwrap();
            timeout(LIMIT, c.write_all(&bytes[..bytes.len() - 1]))
                .await
                .unwrap()
                .unwrap();
            timeout(LIMIT, c.shutdown()).await.unwrap().unwrap();
            closed(h.event().await, CloseReason::ReadError);
            h.stop().await;
        })
    })
    .await;
}
#[tokio::test]
async fn d22_client_limit_refuses_without_events() {
    both(|kind| {
        Box::pin(async move {
            let mut h = Harness::new(
                kind,
                Config {
                    max_clients: 1,
                    ..Config::default()
                },
                echo(),
            )
            .await;
            let _first = h.connect().await;
            connected(h.event().await);
            let mut second = h.connect().await;
            let mut byte = [0];
            assert_eq!(
                timeout(LIMIT, second.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            loop {
                if matches!(
                    timeout(LIMIT, h.notices.recv()).await.unwrap().unwrap(),
                    Notice::ClientRefused { .. }
                ) {
                    break;
                }
            }
            assert!(h.events.try_recv().is_err());
            h.stop().await;
        })
    })
    .await;
}
#[tokio::test]
async fn t7_stop_drains_and_reports() {
    both(|kind| {
        Box::pin(async move {
            let mut h = Harness::new(kind, Config::default(), echo()).await;
            let mut c = h.connect().await;
            connected(h.event().await);
            send(&mut c, &frame(1, b"reply")).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            h.handle.stop().await;
            receive(&mut c, &frame(1, b"reply")).await;
            closed(h.event().await, CloseReason::Stopping);
            h.stop().await;
        })
    })
    .await;
}
#[tokio::test]
async fn t6_tcp_ip() {
    let mut h = Harness::new(Kind::Tcp, Config::default(), echo()).await;
    let _c = h.connect().await;
    assert!(
        matches!(h.event().await, EventKind::Connected { peer: Peer::Tcp { addr }, .. } if addr.ip().is_loopback())
    );
    h.stop().await;
}
#[tokio::test]
async fn t6_unix_identity() {
    let mut h = Harness::new(Kind::Unix, Config::default(), echo()).await;
    let _c = h.connect().await;
    let metadata = std::fs::metadata("/proc/self").unwrap();
    assert!(
        matches!(h.event().await, EventKind::Connected { peer: Peer::Unix { cred: Some(cred) }, .. } if cred.pid == Some(std::process::id() as i32) && cred.uid == metadata.uid() && cred.gid == metadata.gid())
    );
    h.stop().await;
}
#[tokio::test]
async fn ordered_effects() {
    both(|kind| {
        Box::pin(async move {
            let script: Script = Box::new(|e| {
                if matches!(e.kind, EventKind::Frame { .. }) {
                    vec![Action::Effect(1), Action::Effect(2)]
                } else {
                    vec![]
                }
            });
            let mut h = Harness::new(kind, Config::default(), script).await;
            let mut c = h.connect().await;
            connected(h.event().await);
            send(&mut c, &frame(1, b"x")).await;
            assert_eq!(timeout(LIMIT, h.effects.recv()).await.unwrap(), Some(1));
            assert_eq!(timeout(LIMIT, h.effects.recv()).await.unwrap(), Some(2));
            h.stop().await;
        })
    })
    .await;
}

async fn queue_limit(kind: Kind, config: Config) {
    let script: Script = Box::new(|event| match event.kind {
        EventKind::Connected { client, .. } => vec![
            Action::Send {
                client,
                frame: frame(1, &[7; 256]),
            },
            Action::Send {
                client,
                frame: frame(2, &[8; 256]),
            },
        ],
        _ => vec![],
    });
    let mut h = Harness::new(kind, config, script).await;
    let _client = h.connect().await;
    connected(h.event().await);
    closed(h.event().await, CloseReason::QueueFull);
    h.stop().await;
}

#[tokio::test]
async fn t3_byte_bound() {
    both(|kind| {
        Box::pin(queue_limit(
            kind,
            Config {
                queue_bytes: 1,
                queue_frames: 8,
                ..Config::default()
            },
        ))
    })
    .await;
}

#[tokio::test]
async fn t3_frame_bound() {
    both(|kind| {
        Box::pin(queue_limit(
            kind,
            Config {
                queue_frames: 1,
                queue_bytes: 1 << 20,
                ..Config::default()
            },
        ))
    })
    .await;
}

#[tokio::test]
async fn builder_rejects_zero_and_overflow_limits() {
    for config in [
        Config {
            queue_frames: 0,
            ..Config::default()
        },
        Config {
            queue_bytes: 0,
            ..Config::default()
        },
        Config {
            max_payload: 0,
            ..Config::default()
        },
        Config {
            max_clients: 0,
            ..Config::default()
        },
        Config {
            max_payload: usize::MAX,
            ..Config::default()
        },
    ] {
        let (events, _) = mpsc::unbounded_channel();
        let (notices, _) = mpsc::unbounded_channel();
        let (effects, _) = mpsc::unbounded_channel();
        assert!(
            Builder::new(config, Registry::default())
                .build(
                    Stub {
                        events,
                        script: echo()
                    },
                    Recorder(notices, effects)
                )
                .is_err()
        );
    }
}

#[tokio::test]
async fn d4_full_queue_disconnects() {
    both(|kind| {
        Box::pin(queue_limit(
            kind,
            Config {
                queue_frames: 1,
                ..Config::default()
            },
        ))
    })
    .await;
}

#[tokio::test]
async fn t3_slow_reader_closed_others_flow() {
    both(|kind| Box::pin(async move {
        let mut slow = None;
        let script: Script = Box::new(move |event| match &event.kind {
            EventKind::Connected { client, .. } if slow.is_none() => { slow = Some(*client); vec![] }
            EventKind::Frame { client, frame: incoming } => {
                let mut actions = vec![Action::Send { client: *client, frame: incoming.clone() }];
                if let Some(target) = slow.take() {
                    for n in 0..3 { actions.push(Action::Send { client: target, frame: frame(n, &[3; 1024]) }); }
                }
                actions
            }
            _ => vec![],
        });
        let mut h = Harness::new(kind, Config { queue_frames: 2, ..Config::default() }, script).await;
        let _slow = h.connect().await;
        let slow_id = connected(h.event().await);
        let mut fast = h.connect().await;
        connected(h.event().await);
        send(&mut fast, &frame(1, b"first")).await;
        assert!(matches!(h.event().await, EventKind::Frame { .. }));
        assert!(matches!(h.event().await, EventKind::Closed { client, reason: CloseReason::QueueFull } if client == slow_id));
        receive(&mut fast, &frame(1, b"first")).await;
        send(&mut fast, &frame(2, b"still flowing")).await;
        receive(&mut fast, &frame(2, b"still flowing")).await;
        h.stop().await;
    })).await;
}

#[tokio::test]
async fn t5_unix_tcp_nodelay_runtime_listen() {
    both(|kind| {
        Box::pin(async move {
            let script: Script = Box::new(|e| match &e.kind {
                EventKind::Frame {
                    client,
                    frame: incoming,
                } => vec![
                    Action::Listen {
                        uri: "tcp://127.0.0.1:0".into(),
                    },
                    Action::Send {
                        client: *client,
                        frame: incoming.clone(),
                    },
                ],
                _ => vec![],
            });
            let mut h = Harness::new(kind, Config::default(), script).await;
            loop {
                if matches!(
                    timeout(LIMIT, h.notices.recv()).await.unwrap().unwrap(),
                    Notice::Bound { .. }
                ) {
                    break;
                }
            }
            let mut first = h.connect().await;
            connected(h.event().await);
            send(&mut first, &frame(1, b"listen")).await;
            receive(&mut first, &frame(1, b"listen")).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            let local = loop {
                if let Notice::Bound { uri, local } =
                    timeout(LIMIT, h.notices.recv()).await.unwrap().unwrap()
                {
                    if uri == "tcp://127.0.0.1:0" {
                        break local;
                    }
                }
            };
            let mut tcp: Client = Box::new(
                timeout(
                    LIMIT,
                    TcpStream::connect(local.trim_start_matches("tcp://")),
                )
                .await
                .unwrap()
                .unwrap(),
            );
            connected(h.event().await);
            send(&mut tcp, &frame(2, b"tcp")).await;
            receive(&mut tcp, &frame(2, b"tcp")).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            let bound = timeout(LIMIT, h.handle.listen("tcp://127.0.0.1:0", Retry::Bounded))
                .await
                .unwrap()
                .unwrap();
            let _another = timeout(
                LIMIT,
                TcpStream::connect(bound.local.trim_start_matches("tcp://")),
            )
            .await
            .unwrap()
            .unwrap();
            connected(h.event().await);
            // TCP_NODELAY belongs to the accepted socket and cannot be queried on its peer.
            // Its value on accept is asserted in src/tcp.rs.
            h.stop().await;
        })
    })
    .await;
}

fn invalid_outbound() -> RawFrame {
    let mut f = frame(1, b"x");
    f.header.topic = Bytes::from(vec![b'x'; 256]);
    f
}

#[tokio::test]
async fn d8_failed_write_closes_destination() {
    both(|kind| Box::pin(async move {
        let script: Script = Box::new(|e| match e.kind {
            EventKind::Connected { client, .. } => vec![Action::Send { client, frame: invalid_outbound() }],
            _ => vec![],
        });
        let mut h = Harness::new(kind, Config::default(), script).await;
        let _c = h.connect().await;
        let id = connected(h.event().await);
        assert!(matches!(h.event().await, EventKind::Closed { client, reason: CloseReason::WriteError } if client == id));
        h.stop().await;
    })).await;
}

#[tokio::test]
async fn d10_slow_bind_does_not_stall() {
    both(|kind| {
        Box::pin(async move {
            let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let uri = format!("tcp://{}", busy.local_addr().unwrap());
            let mut h = Harness::new(kind, Config::default(), echo()).await;
            let handle = h.handle.clone();
            let pending = tokio::spawn(async move { handle.listen(&uri, Retry::Forever).await });
            loop {
                if matches!(
                    timeout(LIMIT, h.notices.recv()).await.unwrap().unwrap(),
                    Notice::BindRetry { .. }
                ) {
                    break;
                }
            }
            let mut c = h.connect().await;
            connected(h.event().await);
            send(&mut c, &frame(1, b"active")).await;
            receive(&mut c, &frame(1, b"active")).await;
            assert!(!pending.is_finished());
            h.stop().await;
            assert!(timeout(LIMIT, pending).await.unwrap().unwrap().is_err());
        })
    })
    .await;
}

#[tokio::test]
async fn d11_stale_socket_removed_live_kept() {
    let mut h = Harness::new(Kind::Unix, Config::default(), echo()).await;
    let path = std::env::temp_dir().join(format!(
        "rb-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(tokio::net::UnixListener::bind(&path).unwrap());
    let uri = format!("unix://{}", path.display());
    timeout(LIMIT, h.handle.listen(&uri, Retry::Bounded))
        .await
        .unwrap()
        .unwrap();
    assert!(path.exists());
    assert!(
        timeout(LIMIT, h.handle.listen(&uri, Retry::Bounded))
            .await
            .unwrap()
            .is_err()
    );
    let mut c: Client = Box::new(
        timeout(LIMIT, UnixStream::connect(&path))
            .await
            .unwrap()
            .unwrap(),
    );
    let id = connected(h.event().await);
    send(&mut c, &frame(1, b"explicit client")).await;
    assert!(matches!(h.event().await, EventKind::Frame { client, .. } if client == id));
    receive(&mut c, &frame(1, b"explicit client")).await;
    h.stop().await;
    assert!(!path.exists());
}

#[tokio::test]
async fn d23_stop_removes_sockets_and_drops_undispatched() {
    both(|kind| {
        Box::pin(async move {
            let script: Script = Box::new(|e| match e.kind {
                EventKind::Frame { .. } => vec![Action::Stop, Action::Effect(99)],
                _ => vec![],
            });
            let mut h = Harness::new(kind, Config::default(), script).await;
            let mut c = h.connect().await;
            connected(h.event().await);
            let mut bytes = frame(1, b"first").encode_unchecked().unwrap().to_vec();
            bytes.extend_from_slice(&frame(2, b"discard").encode_unchecked().unwrap());
            timeout(LIMIT, c.write_all(&bytes)).await.unwrap().unwrap();
            assert!(
                matches!(h.event().await, EventKind::Frame { frame, .. } if frame.header.seq == 1)
            );
            closed(h.event().await, CloseReason::Stopping);
            timeout(LIMIT, &mut h.task).await.unwrap().unwrap();
            assert!(h.events.try_recv().is_err());
            assert!(h.effects.try_recv().is_err());
            if let Some(path) = h.path {
                assert!(!path.exists());
            }
        })
    })
    .await;
}

#[tokio::test]
async fn d24_queued_frames_flushed_then_cut_at_deadline() {
    both(|kind| {
        Box::pin(async move {
            const FRAME_COUNT: u32 = 256;
            let payload = vec![7; 64 * 1024];
            let outbound_payload = payload.clone();
            let script: Script = Box::new(move |e| match e.kind {
                EventKind::Frame { client, .. } => (0..FRAME_COUNT)
                    .map(|seq| Action::Send {
                        client,
                        frame: frame(seq, &outbound_payload),
                    })
                    .collect(),
                _ => vec![],
            });
            let mut h = Harness::new(
                kind,
                Config {
                    queue_frames: FRAME_COUNT as usize,
                    queue_bytes: 32 * 1024 * 1024,
                    drain_timeout: Duration::from_secs(10),
                    ..Config::default()
                },
                script,
            )
            .await;
            let mut c = h.connect().await;
            connected(h.event().await);
            send(&mut c, &frame(0, b"start")).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            // The handler queues 16 MiB in one batch before this task can run.
            // The client has not read, so the socket buffers cannot hold it all.
            h.handle.stop().await;
            for seq in 0..FRAME_COUNT {
                receive(&mut c, &frame(seq, &payload)).await;
            }
            let mut byte = [0];
            assert_eq!(timeout(LIMIT, c.read(&mut byte)).await.unwrap().unwrap(), 0);
            closed(h.event().await, CloseReason::Stopping);
            h.stop().await;

            let script: Script = Box::new(|e| match e.kind {
                EventKind::Frame { client, .. } => vec![Action::Send {
                    client,
                    frame: frame(2, &vec![7; 16 * 1024 * 1024]),
                }],
                _ => vec![],
            });
            let deadline = Duration::from_millis(100);
            let mut h = Harness::new(
                kind,
                Config {
                    queue_bytes: 32 * 1024 * 1024,
                    drain_timeout: deadline,
                    ..Config::default()
                },
                script,
            )
            .await;
            let mut c = h.connect().await;
            connected(h.event().await);
            send(&mut c, &frame(0, b"start")).await;
            assert!(matches!(h.event().await, EventKind::Frame { .. }));
            let start = std::time::Instant::now();
            h.handle.stop().await;
            timeout(LIMIT, &mut h.task).await.unwrap().unwrap();
            let elapsed = start.elapsed();
            assert!(elapsed >= deadline, "drain ended too early: {elapsed:?}");
            assert!(
                elapsed < Duration::from_millis(900),
                "drain exceeded deadline: {elapsed:?}"
            );
            closed(h.event().await, CloseReason::Stopping);
            if let Some(path) = h.path {
                assert!(!path.exists());
            }
        })
    })
    .await;
}

#[tokio::test]
async fn disconnect_then_stop_with_failing_writer_across_listeners() {
    for first in [Kind::Unix, Kind::Tcp] {
        let mut destination = None;
        let script: Script = Box::new(move |e| match e.kind {
            EventKind::Connected { client, .. } if destination.is_none() => {
                destination = Some(client);
                vec![]
            }
            EventKind::Frame { client, .. } => vec![
                Action::Send {
                    client: destination.unwrap(),
                    frame: invalid_outbound(),
                },
                Action::Disconnect { client },
                Action::Stop,
            ],
            _ => vec![],
        });
        let mut h = Harness::new(first, Config::default(), script).await;
        let _destination = h.connect().await;
        let dest = connected(h.event().await);
        let extra_path = std::env::temp_dir().join(format!(
            "rb-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let uri = match first {
            Kind::Unix => "tcp://127.0.0.1:0".to_string(),
            Kind::Tcp => format!("unix://{}", extra_path.display()),
        };
        let bound = timeout(LIMIT, h.handle.listen(&uri, Retry::Bounded))
            .await
            .unwrap()
            .unwrap();
        let mut trigger: Client = match first {
            Kind::Unix => Box::new(
                timeout(
                    LIMIT,
                    TcpStream::connect(bound.local.trim_start_matches("tcp://")),
                )
                .await
                .unwrap()
                .unwrap(),
            ),
            Kind::Tcp => Box::new(
                timeout(LIMIT, UnixStream::connect(&extra_path))
                    .await
                    .unwrap()
                    .unwrap(),
            ),
        };
        let trigger_id = connected(h.event().await);
        send(&mut trigger, &frame(1, b"stop")).await;
        assert!(matches!(h.event().await, EventKind::Frame { .. }));
        let a = h.event().await;
        let b = h.event().await;
        assert!([&a, &b].iter().any(|e| matches!(e, EventKind::Closed { client, reason: CloseReason::Disconnected } if *client == trigger_id)));
        assert!(
            [&a, &b]
                .iter()
                .any(|e| matches!(e, EventKind::Closed { client, reason: CloseReason::Stopping } if *client == dest))
        );
        h.handle.stop().await;
        timeout(LIMIT, &mut h.task).await.unwrap().unwrap();
        assert!(h.events.try_recv().is_err());
        if let Some(path) = h.path {
            assert!(!path.exists());
        }
        assert!(!extra_path.exists());
    }
}
