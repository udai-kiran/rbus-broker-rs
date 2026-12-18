//! Byte-exact framing checks for recorded broker traffic.

use std::path::Path;

use rbus_wire::frame::FrameDecoder;

#[test]
fn every_recorded_frame_round_trips_as_raw_bytes() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut count = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if !path.extension().is_some_and(|ext| ext == "jsonl") {
            continue;
        }
        for (i, line) in std::fs::read_to_string(&path).unwrap().lines().enumerate() {
            let context = format!("{}:{}", path.display(), i + 1);
            let record: serde_json::Value = serde_json::from_str(line).unwrap();
            let hex = record["frame"].as_str().unwrap();
            let wire: Vec<_> = (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect();
            let mut decoder = FrameDecoder::new();
            decoder.push(&wire);
            let frame = decoder
                .next_raw_frame()
                .unwrap_or_else(|err| panic!("{context}: {err}"))
                .unwrap_or_else(|| panic!("{context}: incomplete frame"));
            assert_eq!(decoder.buffered(), 0, "{context}");
            assert_eq!(frame.encode_unchecked().unwrap(), wire, "{context}");
            count += 1;
        }
    }
    assert!(count > 0, "expected recorded frames");
}
