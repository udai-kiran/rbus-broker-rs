//! Sans-I/O routing core of rbus-broker-rs, a Rust port of rtrouted.
//! The routing tree (M1), the broker core (M2) and discovery (M4) are implemented; [`Broker`] implements [`api::Core`].
//! See `docs/PLAN.html`, section 3.

#![forbid(unsafe_code)]

pub mod api;
pub mod broker;
pub mod cjson;
mod ctx;
mod dispatch;
mod handlers;
pub mod limits;
mod outbound;
mod reply;
pub mod state;
pub mod tree;

pub use broker::Broker;

#[cfg(test)]
mod tests {
    #[test]
    fn frame_marker_matches_rbus_wire() {
        assert_eq!(rbus_wire::frame::MARKER, 0xAAAA);
    }
}
