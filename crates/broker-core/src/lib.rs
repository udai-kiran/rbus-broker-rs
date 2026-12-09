//! Sans-I/O routing core of rbus-broker-rs, a Rust port of rtrouted.
//! The routing tree, state and handler table arrive in milestones M1/M2.
//! See `docs/PLAN.html`, section 3.

#![forbid(unsafe_code)]

#[cfg(test)]
mod tests {
    #[test]
    fn frame_marker_matches_rbus_wire() {
        assert_eq!(rbus_wire::frame::MARKER, 0xAAAA);
    }
}
