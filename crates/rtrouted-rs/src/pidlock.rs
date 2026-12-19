//! Pid file lock for `rtrouted-rs`.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use rustix::fs::{FlockOperation, flock};

pub(crate) enum Acquire {
    Locked(PidLock),
    Held,
    Unopenable(io::Error),
}

pub(crate) struct PidLock {
    file: File,
    path: PathBuf,
    locked: bool,
    warning: Option<String>,
}

fn same_file(file: &File, path: &Path) -> io::Result<bool> {
    let held = file.metadata()?;
    let current = fs::metadata(path)?;
    Ok(held.dev() == current.dev() && held.ino() == current.ino())
}

// rbus src/rtmessage/rtrouted.c:1938-1953
pub(crate) fn acquire(path: &Path) -> Acquire {
    loop {
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o644)
            .open(path)
        {
            Ok(file) => file,
            Err(error) => return Acquire::Unopenable(error),
        };
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => {
                let warning = match same_file(&file, path) {
                    Ok(true) => None,
                    Ok(false) => continue,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => Some(format!("failed to inspect pid file: {error}")),
                };
                return Acquire::Locked(PidLock {
                    file,
                    path: path.to_owned(),
                    locked: true,
                    warning,
                });
            }
            Err(error) if error == rustix::io::Errno::WOULDBLOCK => return Acquire::Held,
            Err(error) => {
                return Acquire::Locked(PidLock {
                    file,
                    path: path.to_owned(),
                    locked: false,
                    warning: Some(format!("failed to lock pid file: {error}")),
                });
            }
        }
    }
}

impl PidLock {
    pub(crate) fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }

    pub(crate) fn release(self) {
        if self.locked && same_file(&self.file, &self.path).unwrap_or(false) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "rtrouted-pidlock-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn lock(path: &Path) -> PidLock {
        match acquire(path) {
            Acquire::Locked(lock) => lock,
            Acquire::Held => panic!("lock unexpectedly held"),
            Acquire::Unopenable(error) => panic!("failed to open lock: {error}"),
        }
    }

    #[test]
    fn held_then_release_and_acquire_again() {
        let dir = TempDir::new();
        let path = dir.0.join("pid");
        let held = lock(&path);
        assert!(held.warning().is_none());
        assert!(matches!(acquire(&path), Acquire::Held));
        held.release();
        assert!(!path.exists());
        lock(&path).release();
    }

    #[test]
    fn drop_keeps_file() {
        let dir = TempDir::new();
        let path = dir.0.join("pid");
        drop(lock(&path));
        assert!(path.exists());
    }

    #[test]
    fn release_preserves_replacement() {
        let dir = TempDir::new();
        let path = dir.0.join("pid");
        let held = lock(&path);
        fs::remove_file(&path).unwrap();
        fs::write(&path, b"replacement").unwrap();
        held.release();
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn missing_parent_is_unopenable() {
        let dir = TempDir::new();
        match acquire(&dir.0.join("missing/pid")) {
            Acquire::Unopenable(error) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
            _ => panic!("expected open error"),
        }
    }

    #[test]
    fn existing_contents_survive_acquire() {
        let dir = TempDir::new();
        let path = dir.0.join("pid");
        fs::write(&path, b"existing").unwrap();
        let held = lock(&path);
        assert_eq!(fs::read(&path).unwrap(), b"existing");
        held.release();
    }

    #[test]
    fn unlocked_release_keeps_file() {
        let dir = TempDir::new();
        let path = dir.0.join("pid");
        fs::write(&path, b"existing").unwrap();
        let unlocked = PidLock {
            file: File::open(&path).unwrap(),
            path: path.clone(),
            locked: false,
            warning: Some("lock failed".to_owned()),
        };
        assert_eq!(unlocked.warning(), Some("lock failed"));
        unlocked.release();
        assert!(path.exists());
    }
}
