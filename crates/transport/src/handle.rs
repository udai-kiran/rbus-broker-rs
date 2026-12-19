//! Control channel contracts for the transport server.
use std::fmt;
use tokio::sync::{mpsc, oneshot};

/// Policy for retryable bind failures. Non-retryable failures are tried once under either policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// At most 18 attempts, 10 seconds apart (rbus src/rtmessage/rtrouteBase.c:50-145).
    Bounded,
    /// Retry indefinitely.
    Forever,
}
/// A successfully bound listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bound {
    /// Requested URI.
    pub uri: String,
    /// Actual local address.
    pub local: String,
}
/// A listener request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenError {
    /// URI scheme is not registered.
    UnknownScheme(String),
    /// Binding the URI failed.
    Bind {
        /// Requested URI.
        uri: String,
        /// Error description.
        error: String,
    },
    /// Server stopped or dropped the reply.
    Stopped,
}
impl fmt::Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownScheme(uri) => write!(f, "unknown scheme: {uri}"),
            Self::Bind { uri, error } => write!(f, "failed to bind {uri}: {error}"),
            Self::Stopped => write!(f, "server stopped"),
        }
    }
}
impl std::error::Error for ListenError {}
/// A cloneable channel to request listeners or stop the server.
#[derive(Clone)]
pub struct ServerHandle {
    pub(crate) sender: mpsc::UnboundedSender<Control>,
}
impl ServerHandle {
    /// Request a listener and wait for its result.
    pub async fn listen(&self, uri: &str, retry: Retry) -> Result<Bound, ListenError> {
        let (reply, receiver) = oneshot::channel();
        self.sender
            .send(Control::Listen {
                uri: uri.to_owned(),
                retry,
                reply,
            })
            .map_err(|_| ListenError::Stopped)?;
        receiver.await.unwrap_or(Err(ListenError::Stopped))
    }
    /// Request that the server stop; does nothing if it has already stopped.
    pub async fn stop(&self) {
        let _ = self.sender.send(Control::Stop);
    }
}
pub(crate) enum Control {
    Listen {
        uri: String,
        retry: Retry,
        reply: oneshot::Sender<Result<Bound, ListenError>>,
    },
    Stop,
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn listen_and_stop_over_control_channel() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let (sender, mut receiver) = mpsc::unbounded_channel();
                let handle = ServerHandle { sender };
                let request = handle.listen("test://address", Retry::Bounded);
                let server = async {
                    match receiver.recv().await.unwrap() {
                        Control::Listen { uri, retry, reply } => {
                            assert_eq!(uri, "test://address");
                            assert_eq!(retry, Retry::Bounded);
                            reply
                                .send(Ok(Bound {
                                    uri,
                                    local: "local".into(),
                                }))
                                .unwrap();
                        }
                        Control::Stop => panic!("unexpected stop"),
                    }
                };
                let (result, ()) = tokio::join!(request, server);
                assert_eq!(
                    result.unwrap(),
                    Bound {
                        uri: "test://address".into(),
                        local: "local".into()
                    }
                );
                handle.stop().await;
                assert!(matches!(receiver.recv().await, Some(Control::Stop)));
                let request = handle.listen("test://dropped", Retry::Forever);
                let server = async {
                    drop(receiver.recv().await);
                };
                let (result, ()) = tokio::join!(request, server);
                assert_eq!(result, Err(ListenError::Stopped));
                drop(receiver);
                assert_eq!(
                    handle.listen("test://closed", Retry::Forever).await,
                    Err(ListenError::Stopped)
                );
                handle.stop().await;
            });
    }
    #[test]
    fn listen_errors_display() {
        for error in [
            ListenError::UnknownScheme("x".into()),
            ListenError::Bind {
                uri: "x".into(),
                error: "bad".into(),
            },
            ListenError::Stopped,
        ] {
            assert!(!error.to_string().is_empty());
            let _: &dyn std::error::Error = &error;
        }
    }
}
