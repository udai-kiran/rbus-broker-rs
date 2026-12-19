//! In-memory broker routing integration test.
#![forbid(unsafe_code)]

use rbus_broker::{Outcome, ServeOptions, logsink::Logger, serve};
use rbus_broker_core::api::{BrokerConfig, Level};
use rbus_transport::{Config, MemKind, Registry, Stream, StreamKind};
use rbus_wire::frame::{Flags, Frame, FrameDecoder, Header};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);

async fn send(stream: &mut Box<dyn Stream>, frame: Frame) {
    timeout(WAIT, stream.write_all(&frame.encode().unwrap()))
        .await
        .unwrap()
        .unwrap();
}
async fn receive(stream: &mut Box<dyn Stream>) -> Frame {
    timeout(WAIT, async {
        let mut decoder = FrameDecoder::new();
        loop {
            if let Some(frame) = decoder.next_frame().unwrap() {
                return frame;
            }
            let mut byte = [0];
            stream.read_exact(&mut byte).await.unwrap();
            decoder.push(&byte);
        }
    })
    .await
    .unwrap()
}
async fn subscribe(stream: &mut Box<dyn Stream>, inbox: &str, topic: &str, id: u32) {
    let payload = format!(r#"{{"add":1,"topic":"{topic}","route_id":{id}}}"#);
    send(
        stream,
        Frame::new(
            Header::new(0, Flags::REQUEST, "_RTROUTED.INBOX.SUBSCRIBE", inbox),
            payload.into_bytes(),
        ),
    )
    .await;
    let reply = receive(stream).await;
    assert_eq!(reply.header.flags, Flags::RESPONSE);
    assert_eq!(reply.header.topic, inbox);
    assert_eq!(&reply.payload[..], br#"{"result":0}"#);
}

#[tokio::test(flavor = "current_thread")]
async fn routes_requests_replies_and_disconnects() {
    let kind = MemKind::default();
    let mut registry = Registry::default();
    registry.register(Arc::new(kind.clone())).unwrap();
    let logger = Logger::new(std::io::sink(), Level::Debug);
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(serve(
        ServeOptions {
            uris: vec!["mem://broker".into()],
            config: Config::default(),
            broker: BrokerConfig {
                euid: 0,
                traffic_monitor: false,
                log_level: Level::Debug,
            },
            bind_deadline: WAIT,
        },
        registry,
        logger.handle(),
        async {
            let _ = stopped.await;
        },
    ));
    let mut a = timeout(WAIT, async {
        loop {
            if let Ok(stream) = kind.connect("broker").await {
                break stream;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut b = timeout(WAIT, kind.connect("broker"))
        .await
        .unwrap()
        .unwrap();
    subscribe(&mut a, "a.INBOX.main", "a.INBOX.main", 7).await;
    subscribe(&mut b, "b.INBOX.main", "b.INBOX.main", 1).await;
    subscribe(&mut b, "b.INBOX.main", "Device.Foo", 2).await;
    send(
        &mut a,
        Frame::new(
            Header::new(42, Flags::REQUEST, "Device.Foo", "a.INBOX.main"),
            &b"q"[..],
        ),
    )
    .await;
    let request = receive(&mut b).await;
    assert_eq!(request.header.topic, "Device.Foo");
    assert_eq!(request.header.reply_topic, "a.INBOX.main");
    assert_eq!(
        (
            request.header.seq,
            request.header.control_data,
            request.header.flags,
            &request.payload[..]
        ),
        (42, 2, Flags::REQUEST, &b"q"[..])
    );
    send(
        &mut b,
        Frame::new(
            Header::new(42, Flags::RESPONSE, "a.INBOX.main", "Device.Foo"),
            &b"r"[..],
        ),
    )
    .await;
    let reply = receive(&mut a).await;
    assert_eq!(reply.header.topic, "a.INBOX.main");
    assert_eq!(reply.header.reply_topic, "Device.Foo");
    assert_eq!(
        (
            reply.header.seq,
            reply.header.control_data,
            reply.header.flags,
            &reply.payload[..]
        ),
        (42, 7, Flags::RESPONSE, &b"r"[..])
    );
    subscribe(&mut b, "b.INBOX.main", "_RTROUTED.ADVISORY", 3).await;
    drop(a);
    let advisory = receive(&mut b).await;
    assert_eq!(advisory.header.topic, "_RTROUTED.ADVISORY");
    assert_eq!(advisory.header.control_data, 3);
    assert_eq!(
        &advisory.payload[..],
        br#"{"event":1,"inbox":"a.INBOX.main"}"#
    );
    stop.send(()).unwrap();
    assert_eq!(
        timeout(WAIT, server).await.unwrap().unwrap().unwrap(),
        Outcome::Stopped
    );
    logger.close();
}
