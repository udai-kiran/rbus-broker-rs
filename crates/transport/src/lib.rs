//! Tokio transport for rbus, generic over `rbus_transport_api::Handler`, with no broker logic.
//! The code arrives in PLAN milestone M3a.

#![forbid(unsafe_code)]

mod config;
mod conn;
mod handle;
mod ifaddr;
mod kind;
mod lifecycle;
mod message;
mod queue;
mod retry;
mod server;
mod sink;

pub use config::{BuildError, Clock, Config, MAX_HEADER_LEN};
pub use handle::{Bound, ListenError, Retry, ServerHandle};
pub use kind::{Acceptor, BindError, BoxFuture, Registry, Stream, StreamKind};
pub use server::{Builder, Server};
pub use sink::{Notice, Sink};

mod unix;
pub use unix::UnixKind;

mod tcp;
pub use tcp::TcpKind;

mod mem;
pub use mem::MemKind;
