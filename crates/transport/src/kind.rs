//! Stream-kind contracts and URI scheme registry.
use crate::BuildError;
use rbus_transport_api::Peer;
use std::{collections::HashMap, future::Future, io, pin::Pin, sync::Arc};
use tokio::io::{AsyncRead, AsyncWrite};

/// A sendable boxed future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// An asynchronous bidirectional byte stream.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
/// A bound listener. Dropping it releases what it bound.
pub trait Acceptor: Send + 'static {
    /// Actual local address of the bound listener.
    fn local_address(&self) -> String;
    /// Accept one stream and its peer description.
    fn accept(&mut self) -> BoxFuture<'_, io::Result<(Box<dyn Stream>, Peer)>>;
}
/// A stream implementation associated with one URI scheme.
pub trait StreamKind: Send + Sync + 'static {
    /// URI scheme handled by this kind.
    fn scheme(&self) -> &'static str;
    /// Bind an address, reporting whether retrying could help on failure.
    fn bind<'a>(&'a self, address: &'a str) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>>;
    /// Connect to an address.
    fn connect<'a>(&'a self, address: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Stream>>>;
}
/// A bind failure and whether another attempt could succeed; retry policy belongs to the server.
#[derive(Debug)]
pub struct BindError {
    /// Underlying error.
    pub error: io::Error,
    /// Whether retrying can help.
    pub retryable: bool,
}
/// Stream kinds indexed by URI scheme.
#[derive(Default)]
pub struct Registry {
    kinds: HashMap<&'static str, Arc<dyn StreamKind>>,
}
impl Registry {
    /// Register a kind, rejecting duplicate schemes.
    pub fn register(&mut self, kind: Arc<dyn StreamKind>) -> Result<(), BuildError> {
        let scheme = kind.scheme();
        if self.kinds.contains_key(scheme) {
            return Err(BuildError::DuplicateScheme(scheme.to_owned()));
        }
        self.kinds.insert(scheme, kind);
        Ok(())
    }
    /// Resolve a URI with a nonempty address, splitting at the first `://`.
    pub fn resolve<'u>(&self, uri: &'u str) -> Option<(Arc<dyn StreamKind>, &'u str)> {
        let (scheme, address) = uri.split_once("://")?;
        if address.is_empty() {
            return None;
        }
        Some((Arc::clone(self.kinds.get(scheme)?), address))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Kind;
    impl StreamKind for Kind {
        fn scheme(&self) -> &'static str {
            "test"
        }
        fn bind<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Box<dyn Acceptor>, BindError>> {
            Box::pin(async {
                Err(BindError {
                    error: io::Error::other("bind"),
                    retryable: false,
                })
            })
        }
        fn connect<'a>(&'a self, _: &'a str) -> BoxFuture<'a, io::Result<Box<dyn Stream>>> {
            Box::pin(async { Err(io::Error::other("connect")) })
        }
    }
    #[test]
    fn registry_resolves_and_rejects_invalid_uris() {
        let mut registry = Registry::default();
        registry.register(Arc::new(Kind)).unwrap();
        assert_eq!(
            registry.register(Arc::new(Kind)),
            Err(BuildError::DuplicateScheme("test".into()))
        );
        assert!(registry.resolve("unknown://address").is_none());
        assert!(registry.resolve("test:address").is_none());
        assert!(registry.resolve("test://").is_none());
        let (kind, address) = registry.resolve("test://a://b").unwrap();
        assert_eq!(kind.scheme(), "test");
        assert_eq!(address, "a://b");
    }
}
