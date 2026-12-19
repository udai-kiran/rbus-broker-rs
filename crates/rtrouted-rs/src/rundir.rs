//! Runtime directory handling for `rtrouted-rs`.

use std::fs::DirBuilder;
use std::io;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;

// rbus src/rtmessage/rtrouted.c:1954-1958
pub(crate) fn create(path: &Path) -> io::Result<()> {
    match DirBuilder::new().mode(0o755).create(path) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "rtrouted-rundir-{}-{}",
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

    #[test]
    fn creates_directory() {
        let dir = TempDir::new();
        let path = dir.0.join("run");
        create(&path).unwrap();
        assert!(path.is_dir());
    }

    #[test]
    fn existing_is_ok() {
        let dir = TempDir::new();
        create(&dir.0).unwrap();
    }

    #[test]
    fn missing_parent_is_error() {
        let dir = TempDir::new();
        assert_eq!(
            create(&dir.0.join("missing/run")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
