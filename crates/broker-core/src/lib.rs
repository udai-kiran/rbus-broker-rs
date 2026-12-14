//! Sans-I/O routing core of rbus-broker-rs, a Rust port of rtrouted.
//! The routing tree is implemented (M1); state and handlers arrive in M2.
//! See `docs/PLAN.html`, section 3.

#![forbid(unsafe_code)]

pub mod limits;
pub mod tree;

#[cfg(test)]
mod tests {
    #[test]
    fn frame_marker_matches_rbus_wire() {
        assert_eq!(rbus_wire::frame::MARKER, 0xAAAA);
    }
}
