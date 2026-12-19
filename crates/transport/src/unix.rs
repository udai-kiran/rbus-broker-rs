//! Unix-domain stream transport.

use crate::{Acceptor, BindError, BoxFuture, Stream, StreamKind};
use rbus_transport_api::{Cred, Peer};
use std::{
    collections::HashSet,
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::net::{UnixListener, UnixSocket, UnixStream};

/// A Unix-domain stream kind.
#[derive(Default)]
pub struct UnixKind {
    bind_lock: tokio::sync::Mutex<()>,
    owned: Arc<Mutex<HashSet<(u64, u64)>>>,
}

struct SocketPath {
    path: PathBuf,
    device: u64,
    inode: u64,
    owned: Arc<Mutex<HashSet<(u64, u64)>>>,
}

impl SocketPath {
    fn new(path: &Path, owned: Arc<Mutex<HashSet<(u64, u64)>>>) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(path)?;
        owned
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((metadata.dev(), metadata.ino()));
        Ok(Self {
            path: path.to_owned(),
            device: metadata.dev(),
            inode: metadata.ino(),
            owned,
        })
    }

    fn still_owned(&self) -> bool {
        fs::symlink_metadata(&self.path)
            .is_ok_and(|metadata| metadata.dev() == self.device && metadata.ino() == self.inode)
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        let mut owned = self.owned.lock().unwrap_or_else(|e| e.into_inner());
        if self.still_owned() {
            let _ = fs::remove_file(&self.path);
        }
        owned.remove(&(self.device, self.inode));
    }
}

struct UnixAcceptor {
    listener: UnixListener,
    path: SocketPath,
}

impl Acceptor for UnixAcceptor {
    fn local_address(&self) -> String {
        self.path.path.to_string_lossy().into_owned()
    }

    fn accept(&mut self) -> BoxFuture<'_, io::Result<(Box<dyn Stream>, Peer)>> {
        Box::pin(async move {
            let (stream, _) = self.listener.accept().await?;
            let cred = stream.peer_cred().ok().map(|cred| Cred {
                uid: cred.uid(),
                gid: cred.gid(),
                pid: cred.pid(),
            });
            Ok((Box::new(stream) as Box<dyn Stream>, Peer::Unix { cred }))
        })
    }
}

impl UnixKind {
    async fn bind_path(&self, path: &Path) -> io::Result<Box<dyn Acceptor>> {
        // Different path aliases can name the same socket, so serialize bind, probe, and ownership registration together.
        let _held = self.bind_lock.lock().await;
        let socket = UnixSocket::new_stream()?;
        if let Err(error) = socket.bind(path) {
            if error.kind() != io::ErrorKind::AddrInUse {
                return Err(error);
            }
            let metadata = match fs::symlink_metadata(path) {
                Ok(metadata) if metadata.file_type().is_socket() => metadata,
                _ => return Err(error),
            };
            if self
                .owned
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&(metadata.dev(), metadata.ino()))
            {
                return Err(error);
            }
            // D11 still probes a live socket owned by another process.
            if !matches!(UnixStream::connect(path).await, Err(ref e) if e.kind() == io::ErrorKind::ConnectionRefused)
            {
                return Err(error);
            }
            let current = fs::symlink_metadata(path)?;
            if !current.file_type().is_socket()
                || current.dev() != metadata.dev()
                || current.ino() != metadata.ino()
            {
                return Err(error);
            }
            fs::remove_file(path)?;
            socket.bind(path)?;
        }
        let guard = SocketPath::new(path, Arc::clone(&self.owned))?;
        // rbus src/rtmessage/rtrouteBase.c:133-137 sets world-readable and writable mode, best effort.
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o666));
        let listener = socket.listen(128)?;
        Ok(Box::new(UnixAcceptor {
            listener,
            path: guard,
        }))
    }
}

impl StreamKind for UnixKind {
    fn scheme(&self) -> &'static str {
        "unix"
    }

    fn bind<'a>(&'a self, address: &'a str) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>> {
        Box::pin(async move {
            // rbus src/rtmessage/rtrouteBase.c:108-114 uses one Unix bind attempt.
            self.bind_path(Path::new(address))
                .await
                .map_err(|error| BindError {
                    error,
                    retryable: false,
                })
        })
    }

    fn connect<'a>(&'a self, address: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Stream>>> {
        Box::pin(
            async move { Ok(Box::new(UnixStream::connect(address).await?) as Box<dyn Stream>) },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    static NEXT: AtomicU64 = AtomicU64::new(0);
    fn path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "rb-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }
    fn run(f: impl std::future::Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f);
    }
    fn addr(path: &Path) -> &str {
        path.to_str().unwrap()
    }

    #[test]
    fn round_trip_credentials_permissions_and_drop() {
        run(async {
            let path = path();
            let kind = UnixKind::default();
            assert_eq!(kind.scheme(), "unix");
            let mut listener = kind.bind(addr(&path)).await.unwrap();
            assert_eq!(listener.local_address(), addr(&path));
            let metadata = fs::metadata(&path).unwrap();
            assert_eq!(metadata.mode() & 0o777, 0o666);
            let mut client = kind.connect(addr(&path)).await.unwrap();
            let (mut server, peer) = listener.accept().await.unwrap();
            assert_eq!(
                peer,
                Peer::Unix {
                    cred: Some(Cred {
                        uid: metadata.uid(),
                        gid: metadata.gid(),
                        pid: Some(std::process::id() as i32)
                    })
                }
            );
            client.write_all(b"hello").await.unwrap();
            let mut data = [0; 5];
            server.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"hello");
            drop(listener);
            assert!(!path.exists());
        });
    }

    #[test]
    fn stale_socket_is_removed() {
        run(async {
            let path = path();
            drop(UnixListener::bind(&path).unwrap());
            let listener = UnixKind::default().bind(addr(&path)).await.unwrap();
            assert!(path.exists());
            drop(listener);
            assert!(!path.exists());
        });
    }

    #[test]
    fn live_listener_is_not_stolen() {
        run(async {
            let path = path();
            let kind = UnixKind::default();
            let mut first = kind.bind(addr(&path)).await.unwrap();
            let error = match kind.bind(addr(&path)).await {
                Ok(_) => panic!("duplicate bind succeeded"),
                Err(error) => error,
            };
            assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), first.accept())
                    .await
                    .is_err()
            );
            let _client = kind.connect(addr(&path)).await.unwrap();
            first.accept().await.unwrap();
        });
    }

    #[test]
    fn owned_socket_parent_alias_does_not_connect() {
        run(async {
            let directory = path();
            let alias = path();
            fs::create_dir(&directory).unwrap();
            std::os::unix::fs::symlink(&directory, &alias).unwrap();
            let socket = directory.join("socket");
            let alias_socket = alias.join("socket");
            let kind = UnixKind::default();
            let mut owner = kind.bind(addr(&socket)).await.unwrap();
            let error = match kind.bind(addr(&alias_socket)).await {
                Ok(_) => panic!("alias bind succeeded"),
                Err(error) => error,
            };
            assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), owner.accept())
                    .await
                    .is_err()
            );
            drop(owner);
            fs::remove_file(alias).unwrap();
            fs::remove_dir(directory).unwrap();
        });
    }

    #[test]
    fn unlinked_owned_socket_can_be_rebound() {
        run(async {
            let path = path();
            let kind = UnixKind::default();
            let old = kind.bind(addr(&path)).await.unwrap();
            fs::remove_file(&path).unwrap();
            let new = kind.bind(addr(&path)).await.unwrap();
            drop(old);
            assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
            drop(new);
            assert!(!path.exists());
        });
    }

    #[test]
    fn d11_foreign_live_socket_is_not_stolen() {
        run(async {
            let path = path();
            let owner = UnixKind::default();
            let foreign = UnixKind::default();
            let mut listener = owner.bind(addr(&path)).await.unwrap();
            let error = match foreign.bind(addr(&path)).await {
                Ok(_) => panic!("foreign bind succeeded"),
                Err(error) => error,
            };
            assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
            // Consume the D11 probe before checking a real client.
            listener.accept().await.unwrap();
            let _client = owner.connect(addr(&path)).await.unwrap();
            listener.accept().await.unwrap();
        });
    }

    #[test]
    fn owned_path_is_released_when_replaced() {
        run(async {
            let path = path();
            let kind = UnixKind::default();
            let listener = kind.bind(addr(&path)).await.unwrap();
            fs::remove_file(&path).unwrap();
            fs::write(&path, b"replacement").unwrap();
            drop(listener);
            assert_eq!(fs::read(&path).unwrap(), b"replacement");
            fs::remove_file(&path).unwrap();
            let listener = kind.bind(addr(&path)).await.unwrap();
            drop(listener);
            assert!(!path.exists());
        });
    }

    #[test]
    fn regular_file_is_left_alone() {
        run(async {
            let path = path();
            fs::write(&path, b"keep").unwrap();
            assert!(UnixKind::default().bind(addr(&path)).await.is_err());
            assert_eq!(fs::read(&path).unwrap(), b"keep");
            fs::remove_file(path).unwrap();
        });
    }

    #[test]
    fn replacement_is_not_removed_on_drop() {
        run(async {
            let path = path();
            let listener = UnixKind::default().bind(addr(&path)).await.unwrap();
            fs::remove_file(&path).unwrap();
            fs::write(&path, b"replacement").unwrap();
            drop(listener);
            assert_eq!(fs::read(&path).unwrap(), b"replacement");
            fs::remove_file(path).unwrap();
        });
    }

    #[test]
    fn concurrent_binds_have_one_winner() {
        run(async {
            let path = path();
            let kind = UnixKind::default();
            let (a, b) = tokio::join!(kind.bind(addr(&path)), kind.bind(addr(&path)));
            assert_ne!(a.is_ok(), b.is_ok());
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_binds_through_parent_alias_have_one_accepting_winner() {
        use std::time::Duration;

        for _ in 0..2000 {
            let directory = path();
            let alias = path();
            fs::create_dir(&directory).unwrap();
            std::os::unix::fs::symlink(&directory, &alias).unwrap();
            let real_socket = directory.join("socket");
            let alias_socket = alias.join("socket");
            let kind = Arc::new(UnixKind::default());
            let barrier = Arc::new(tokio::sync::Barrier::new(2));

            let real_kind = Arc::clone(&kind);
            let real_barrier = Arc::clone(&barrier);
            let real_task = tokio::spawn(async move {
                real_barrier.wait().await;
                real_kind.bind(addr(&real_socket)).await
            });

            let alias_kind = Arc::clone(&kind);
            let alias_barrier = Arc::clone(&barrier);
            let alias_task = tokio::spawn(async move {
                alias_barrier.wait().await;
                alias_kind.bind(addr(&alias_socket)).await
            });

            let real = real_task.await.unwrap();
            let aliased = alias_task.await.unwrap();
            assert_ne!(real.is_ok(), aliased.is_ok());

            let mut winner = real.or(aliased).unwrap();
            let client = tokio::time::timeout(
                Duration::from_secs(1),
                kind.connect(addr(&directory.join("socket"))),
            )
            .await
            .expect("connect through real path timed out")
            .unwrap();
            let (_server, _) = tokio::time::timeout(Duration::from_secs(1), winner.accept())
                .await
                .expect("accept timed out")
                .unwrap();
            drop(client);
            drop(winner);
            fs::remove_file(alias).unwrap();
            fs::remove_dir(directory).unwrap();
        }
    }

    #[test]
    fn missing_directory_is_not_retryable() {
        run(async {
            let path = path().join("socket");
            let error = match UnixKind::default().bind(addr(&path)).await {
                Ok(_) => panic!("unexpected bind success"),
                Err(error) => error,
            };
            assert_eq!(error.error.kind(), io::ErrorKind::NotFound);
            assert!(!error.retryable);
        });
    }
}
