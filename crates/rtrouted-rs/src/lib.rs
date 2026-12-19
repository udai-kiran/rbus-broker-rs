//! Process shell of rtrouted-rs: CLI parsing, pid lock, runtime directory,
//! log sink and app wiring around the sans-I/O broker core. The broker logic
//! lives in `rbus-broker-core`; this crate only runs the process.

#![forbid(unsafe_code)]

pub mod app;
mod cli;
pub mod logsink;
mod pidlock;
mod rundir;

pub use app::{Outcome, Paths, RouterApp, ServeOptions, serve};
