//! In-process stream transport.

use crate::{Acceptor, BindError, BoxFuture, Stream, StreamKind};
use rbus_transport_api::Peer;
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{DuplexStream, duplex},
    sync::mpsc,
};

type Names = Arc<Mutex<HashMap<String, mpsc::Sender<DuplexStream>>>>;

/// An in-process stream kind whose clones share listener names.
#[derive(Debug, Clone, Default)]
pub struct MemKind {
    names: Names,
}

struct MemAcceptor {
    name: String,
    names: Names,
    receiver: mpsc::Receiver<DuplexStream>,
}

impl Drop for MemAcceptor {
    fn drop(&mut self) {
        self.names
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.name);
    }
}

impl Acceptor for MemAcceptor {
    fn local_address(&self) -> String {
        self.name.clone()
    }

    fn accept(&mut self) -> BoxFuture<'_, io::Result<(Box<dyn Stream>, Peer)>> {
        Box::pin(async move {
            let stream = self.receiver.recv().await.ok_or_else(refused)?;
            Ok((Box::new(stream) as Box<dyn Stream>, Peer::Local))
        })
    }
}

fn refused() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionRefused,
        "memory listener not available",
    )
}

impl StreamKind for MemKind {
    fn scheme(&self) -> &'static str {
        "mem"
    }

    fn bind<'a>(&'a self, address: &'a str) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>> {
        Box::pin(async move {
            let mut names = self.names.lock().unwrap_or_else(|e| e.into_inner());
            if names.contains_key(address) {
                return Err(BindError {
                    error: io::Error::new(
                        io::ErrorKind::AddrInUse,
                        "memory listener already bound",
                    ),
                    retryable: false,
                });
            }
            let (sender, receiver) = mpsc::channel(128);
            names.insert(address.to_owned(), sender);
            Ok(Box::new(MemAcceptor {
                name: address.to_owned(),
                names: Arc::clone(&self.names),
                receiver,
            }) as Box<dyn Acceptor>)
        })
    }

    fn connect<'a>(&'a self, address: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Stream>>> {
        Box::pin(async move {
            let sender = self
                .names
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(address)
                .cloned()
                .ok_or_else(refused)?;
            let (client, server) = duplex(64 * 1024);
            sender.send(server).await.map_err(|_| refused())?;
            Ok(Box::new(client) as Box<dyn Stream>)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{Duration, timeout};

    const WAIT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn round_trip() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            assert_eq!(kind.scheme(), "mem");
            let mut listener = kind.bind("test").await.unwrap();
            assert_eq!(listener.local_address(), "test");
            let mut client = kind.connect("test").await.unwrap();
            let (mut server, peer) = listener.accept().await.unwrap();
            assert_eq!(peer, Peer::Local);
            client.write_all(b"hello").await.unwrap();
            let mut data = [0; 5];
            server.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"hello");
            server.write_all(b"world").await.unwrap();
            client.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"world");
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn duplicate_bind_is_not_retryable() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            let _listener = kind.bind("test").await.unwrap();
            let error = match kind.bind("test").await {
                Ok(_) => panic!("duplicate bind succeeded"),
                Err(error) => error,
            };
            assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
            assert!(!error.retryable);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn unknown_name_is_refused() {
        timeout(WAIT, async {
            let error = match MemKind::default().connect("unknown").await {
                Ok(_) => panic!("unknown name connected"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn drop_frees_name() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            drop(kind.bind("test").await.unwrap());
            let _listener = kind.bind("test").await.unwrap();
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn clones_share_names() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            let clone = kind.clone();
            let mut listener = kind.bind("test").await.unwrap();
            let _client = clone.connect("test").await.unwrap();
            assert_eq!(listener.accept().await.unwrap().1, Peer::Local);
            assert!(clone.bind("test").await.is_err());
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn dropped_acceptor_refuses_connect() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            drop(kind.bind("test").await.unwrap());
            let error = match kind.connect("test").await {
                Ok(_) => panic!("dropped listener connected"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        })
        .await
        .expect("test timed out");
    }
    #[tokio::test]
    async fn full_queue_cancellation_and_dropped_acceptor() {
        timeout(WAIT, async {
            let kind = MemKind::default();
            let mut listener = kind.bind("full").await.unwrap();
            let mut clients = Vec::new();
            for _ in 0..128 {
                clients.push(kind.connect("full").await.unwrap());
            }
            assert!(
                timeout(Duration::from_millis(50), kind.connect("full"))
                    .await
                    .is_err()
            );
            let _accepted = listener.accept().await.unwrap();
            clients.push(kind.connect("full").await.unwrap());
            let pending = kind.connect("full");
            tokio::pin!(pending);
            assert!(
                timeout(Duration::from_millis(50), &mut pending)
                    .await
                    .is_err()
            );
            drop(listener);
            let error = match pending.await {
                Ok(_) => panic!("pending connection succeeded after listener dropped"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        })
        .await
        .expect("test timed out");
    }
}
