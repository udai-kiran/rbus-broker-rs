//! The `rtrouted-rs` broker process.
#![forbid(unsafe_code)]
use rbus_broker::RouterApp;
use rbus_transport::{TcpKind, UnixKind};
use std::process::ExitCode;
fn main() -> ExitCode {
    ExitCode::from(
        RouterApp::new()
            .register(UnixKind::default())
            .register(TcpKind)
            .run(std::env::args_os().skip(1)),
    )
}
