//! Unix socket interoperability with the rbus client.
#![forbid(unsafe_code)]

use rbus::{Object, Rbus, provider::DataModel};
use rbus_broker::{Outcome, ServeOptions, logsink::Logger, serve};
use rbus_broker_core::api::{BrokerConfig, Level};
use rbus_transport::{Config, Registry, UnixKind};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::oneshot, time::timeout};

const WAIT: Duration = Duration::from_secs(5);

struct TempDir(std::path::PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn client_interoperates() {
    let dir = std::env::temp_dir().join(format!(
        "rbus-interop-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let dir = TempDir(dir);
    let socket = dir.0.join("broker.sock");
    let uri = format!("unix://{}", socket.display());
    let (stop, stopped) = oneshot::channel();
    let (done, finished) = oneshot::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let logger = Logger::new(std::io::sink(), Level::Debug);
            let mut registry = Registry::default();
            registry.register(Arc::new(UnixKind::default())).unwrap();
            let outcome = serve(
                ServeOptions {
                    uris: vec![uri],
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
            )
            .await;
            logger.close();
            let _ = done.send(outcome);
        });
    });
    timeout(WAIT, async {
        loop {
            if tokio::net::UnixStream::connect(&socket).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("broker did not accept connections");
    let provider = timeout(
        WAIT,
        Rbus::builder("test.provider").socket(&socket).connect(),
    )
    .await
    .unwrap()
    .unwrap();
    let consumer = timeout(
        WAIT,
        Rbus::builder("test.consumer").socket(&socket).connect(),
    )
    .await
    .unwrap()
    .unwrap();
    let value = Arc::new(AtomicU32::new(1));
    let get_value = value.clone();
    let set_value = value.clone();
    let received = Arc::new(std::sync::Mutex::new(None));
    let captured = Arc::clone(&received);
    let model = DataModel::new()
        .writable_property(
            "Device.Test.Value",
            move |_| {
                let value = get_value.clone();
                async move { Ok(value.load(Ordering::SeqCst)) }
            },
            move |_, new: u32| {
                let value = set_value.clone();
                async move {
                    value.store(new, Ordering::SeqCst);
                    Ok(())
                }
            },
        )
        .method("Device.Test.Echo()", move |_, args: Object| {
            let captured = Arc::clone(&captured);
            async move {
                *captured.lock().unwrap() = Some(args.clone());
                Ok(args)
            }
        });
    let _provided = timeout(WAIT, provider.provide(model))
        .await
        .unwrap()
        .unwrap();
    let discovery = consumer.discover();
    let components = timeout(WAIT, discovery.components())
        .await
        .unwrap()
        .unwrap();
    assert!(
        components
            .iter()
            .any(|component| component == provider.component())
    );
    let elements = timeout(WAIT, discovery.elements(provider.component()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        elements
            .iter()
            .any(|name| name.as_str() == "Device.Test.Value")
    );
    assert!(
        elements
            .iter()
            .any(|name| name.as_str() == "Device.Test.Echo()")
    );
    assert_eq!(
        timeout(WAIT, discovery.owner("Device.Test.Value"))
            .await
            .unwrap()
            .unwrap(),
        provider.component()
    );
    assert_eq!(
        timeout(WAIT, consumer.get::<u32>("Device.Test.Value"))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    timeout(WAIT, consumer.set("Device.Test.Value", 2u32))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value.load(Ordering::SeqCst), 2);
    let input = Object::new().with("count", 42u32).with("message", "hello");
    let output: Object = timeout(WAIT, consumer.invoke("Device.Test.Echo()", input.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*received.lock().unwrap(), Some(input.clone()));
    assert_eq!(output, input);
    let mut changes = timeout(WAIT, consumer.subscribe_value::<u32>("Device.Test.Value"))
        .await
        .unwrap()
        .unwrap();
    timeout(WAIT, consumer.set("Device.Test.Value", 3u32))
        .await
        .unwrap()
        .unwrap();
    let change = timeout(WAIT, changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(change.new, 3);
    drop(changes);
    drop(_provided);
    timeout(WAIT, consumer.close()).await.unwrap().unwrap();
    timeout(WAIT, provider.close()).await.unwrap().unwrap();
    stop.send(()).unwrap();
    assert_eq!(
        timeout(WAIT, finished).await.unwrap().unwrap().unwrap(),
        Outcome::Stopped
    );
    thread.join().unwrap();
    std::fs::remove_dir_all(&dir.0).unwrap();
}
