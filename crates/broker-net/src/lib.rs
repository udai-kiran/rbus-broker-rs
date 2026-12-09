//! Tokio transport for rbus-broker-rs, generic over the `Core` trait from
//! `rbus-broker-core`. Listeners, per-connection tasks and the core task
//! arrive in milestone M3a. See `docs/PLAN.html`, section 3.5.

#![forbid(unsafe_code)]
