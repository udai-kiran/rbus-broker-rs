//! Replay recorded broker traffic and compare emitted frames.
#![forbid(unsafe_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    path::PathBuf,
    process::Command,
};

use rbus_broker_core::{
    Broker,
    api::{
        Action, BrokerConfig, ClientId, CloseReason, Core, Event, EventKind, Level, Peer, Timestamp,
    },
};
use rbus_wire::frame::{Flags, FrameDecoder, RawFrame};
use serde_json::Value;

const FULL: &[&str] = &[
    "datetime_value",
    "events_general",
    "events_interval",
    "events_value_change",
    "get_single",
    "get_single_rt",
    "methods",
    "subscribe_filter_initial",
    "undeliverable",
];
const PREFIX: &[(&str, u64)] = &[
    ("discovery", 60),
    ("get_all_types", 60),
    ("get_multi", 60),
    ("get_names", 60),
    ("set_values", 67),
    ("tables", 31),
];

fn fixtures() -> PathBuf {
    if let Some(path) = env::var_os("RBUS_WIRE_FIXTURES") {
        return path.into();
    }
    let find = || -> Result<PathBuf, String> {
        let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
        let version = Command::new(rustc)
            .arg("-vV")
            .output()
            .map_err(|e| e.to_string())?;
        if !version.status.success() {
            return Err(format!(
                "rustc -vV failed: {}",
                String::from_utf8_lossy(&version.stderr)
            ));
        }
        let version = String::from_utf8(version.stdout).map_err(|e| e.to_string())?;
        let host = version
            .lines()
            .find_map(|l| l.strip_prefix("host: "))
            .ok_or("missing rustc host")?;
        let cargo = env::var_os("CARGO").unwrap_or_else(|| env!("CARGO").into());
        let output = Command::new(cargo)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .args([
                "metadata",
                "--offline",
                "--locked",
                "--format-version",
                "1",
                "--filter-platform",
                host,
            ])
            .output()
            .map_err(|e| e.to_string())?;
        if !output.status.success() {
            return Err(format!(
                "cargo metadata failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let metadata: Value = serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())?;
        let package = metadata["packages"]
            .as_array()
            .ok_or("missing packages")?
            .iter()
            .find(|p| p["name"] == "rbus-wire" && p["source"].is_null())
            .ok_or("missing rbus-wire package")?;
        let manifest = package["manifest_path"]
            .as_str()
            .ok_or("missing manifest_path")?;
        Ok(PathBuf::from(manifest)
            .parent()
            .ok_or("missing manifest parent")?
            .join("tests/fixtures"))
    };
    find().unwrap_or_else(|e| panic!("cannot locate fixtures; set RBUS_WIRE_FIXTURES: {e}"))
}

fn number(v: &Value, key: &str) -> Result<u64, String> {
    v[key].as_u64().ok_or_else(|| format!("invalid {key}"))
}
fn decode(text: &str) -> Result<(RawFrame, Vec<u8>), String> {
    if text.len() % 2 != 0 {
        return Err("odd hex length".into());
    }
    let bytes = text
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let digit = |b: u8| {
                (b as char)
                    .to_digit(16)
                    .ok_or_else(|| "invalid hex".to_string())
            };
            Ok((digit(pair[0])? * 16 + digit(pair[1])?) as u8)
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut decoder = FrameDecoder::new();
    decoder.push(&bytes);
    let frame = decoder
        .next_raw_frame()
        .map_err(|e| e.to_string())?
        .ok_or("incomplete frame")?;
    if decoder.buffered() != 0 {
        return Err("trailing frame bytes".into());
    }
    Ok((frame, bytes))
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, Clone)]
enum Trigger {
    Frame { conn: u64, n: u64, frame: RawFrame },
    Closed { before_n: u64 },
    Connected { conn: u64, n: u64 },
}

type Actual = BTreeMap<u64, Vec<(RawFrame, Trigger)>>;
type Expected = BTreeMap<u64, Vec<(u64, RawFrame, Vec<u8>)>>;
fn actions(
    actual: &mut Actual,
    actions: Vec<Action>,
    trigger: Trigger,
    name: &str,
) -> Result<(), String> {
    for action in actions {
        match action {
            Action::Send { client, frame } => {
                if matches!(trigger, Trigger::Connected { .. }) {
                    return Err(format!(
                        "{name}: unexpected Send for conn {}, trigger {trigger:?}",
                        client.0
                    ));
                }
                actual
                    .entry(client.0)
                    .or_default()
                    .push((frame, trigger.clone()));
            }
            Action::Disconnect { client } => {
                return Err(format!(
                    "{name}: unexpected Disconnect for conn {}, trigger {trigger:?}",
                    client.0
                ));
            }
            Action::Stop => return Err(format!("{name}: unexpected Stop, trigger {trigger:?}")),
            Action::Listen { .. } => {
                return Err(format!("{name}: unexpected Listen, trigger {trigger:?}"));
            }
            Action::Effect(_) => {}
        }
    }
    Ok(())
}
fn replay(name: &str, limit: Option<u64>) -> Result<usize, String> {
    let input = fs::read_to_string(fixtures().join(format!("{name}.jsonl")))
        .map_err(|e| format!("{name}: {e}"))?;
    let mut records = input
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).map_err(|e| format!("{name}: {e}")))
        .collect::<Result<Vec<_>, _>>()?;
    for r in &records {
        number(r, "n")?;
    }
    records.sort_by_key(|r| r["n"].as_u64().unwrap());
    let sidecar = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/replay")
        .join(format!("{name}.closes.json"));
    let closes: Vec<Value> = match fs::read(&sidecar) {
        Ok(data) => serde_json::from_slice(&data).map_err(|e| format!("{name}: {e}"))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("{name}: {}: {e}", sidecar.display())),
    };
    let mut broker = Broker::new(BrokerConfig {
        euid: 0,
        traffic_monitor: false,
        log_level: Level::Debug,
    });
    let mut connected = BTreeSet::new();
    let mut actual = Actual::new();
    let mut expected = Expected::new();
    let mut input_numbers = Vec::new();
    let mut record_count = 0;
    for record in records {
        let n = number(&record, "n")?;
        if limit.is_some_and(|limit| n >= limit) {
            continue;
        }
        record_count += 1;
        for close in &closes {
            if number(close, "before_n")? == n {
                let client = ClientId(number(close, "conn")?);
                actions(
                    &mut actual,
                    broker.handle(Event {
                        now: Timestamp(n),
                        kind: EventKind::Closed {
                            client,
                            reason: CloseReason::Eof,
                        },
                    }),
                    Trigger::Closed { before_n: n },
                    name,
                )?;
            }
        }
        let conn = number(&record, "conn")?;
        let client = ClientId(conn);
        if connected.insert(conn) {
            actions(
                &mut actual,
                broker.handle(Event {
                    now: Timestamp(n),
                    kind: EventKind::Connected {
                        client,
                        peer: Peer::Unix { cred: None },
                        ident: format!("conn{conn}"),
                    },
                }),
                Trigger::Connected { conn, n },
                name,
            )?;
        }
        let (frame, bytes) = decode(record["frame"].as_str().ok_or("invalid frame")?)
            .map_err(|e| format!("{name} conn {conn} n {n}: {e}"))?;
        match record["dir"].as_str() {
            Some("to_broker") => {
                input_numbers.push((conn, n));
                let trigger = Trigger::Frame {
                    conn,
                    n,
                    frame: frame.clone(),
                };
                actions(
                    &mut actual,
                    broker.handle(Event {
                        now: Timestamp(n),
                        kind: EventKind::Frame { client, frame },
                    }),
                    trigger,
                    name,
                )?;
            }
            Some("from_broker") => expected.entry(conn).or_default().push((n, frame, bytes)),
            _ => return Err(format!("{name} conn {conn} n {n}: invalid direction")),
        }
    }
    if record_count == 0 {
        return Err(format!("{name}: no records in range"));
    }
    let mut count = 0;
    for conn in actual
        .keys()
        .chain(expected.keys())
        .copied()
        .collect::<BTreeSet<_>>()
    {
        let a = actual.get(&conn).map(Vec::as_slice).unwrap_or(&[]);
        let e = expected.get(&conn).map(Vec::as_slice).unwrap_or(&[]);
        for index in 0..a.len().max(e.len()) {
            let av = a.get(index);
            let ev = e.get(index);
            let mut actual_frame = av.map(|(f, _)| f.clone());
            let mut expected_frame = ev.map(|(_, f, _)| f.clone());
            let sanity = if name.ends_with("_rt") {
                ev.map(|(_, f, bytes)| {
                    f.encode_unchecked()
                        .map(|b| b.as_ref() == bytes)
                        .unwrap_or(false)
                })
                .unwrap_or(true)
            } else {
                true
            };
            // rbus src/rtmessage/rtrouted.c:1363-1376 builds advisories independently.
            let advisory = |f: &RawFrame| {
                f.header.topic.as_ref() == b"_RTROUTED.ADVISORY"
                    && f.header.flags == Flags(0)
                    && f.header.seq == 0
                    && f.header.reply_topic.is_empty()
            };
            if name.ends_with("_rt")
                && !av.is_some_and(|(f, _)| advisory(f))
                && !ev.is_some_and(|(_, f, _)| advisory(f))
            {
                if let (
                    Some((
                        _,
                        Trigger::Frame {
                            frame: trigger_frame,
                            ..
                        },
                    )),
                    Some(af),
                    Some(ef),
                ) = (av, &mut actual_frame, &mut expected_frame)
                {
                    let flags = trigger_frame.header.flags;
                    let request = flags.contains(Flags::REQUEST);
                    let response = flags.contains(Flags::RESPONSE);
                    let dispatch = request && !af.header.flags.contains(Flags::UNDELIVERABLE);
                    for (mask, i, slot) in
                        [(request, 1, "T2"), (response, 4, "T5"), (dispatch, 2, "T3")]
                    {
                        if mask {
                            if let (Some(actual_ts), Some(trigger_ts)) =
                                (&af.header.roundtrip, &trigger_frame.header.roundtrip)
                            {
                                if actual_ts[i] != trigger_ts[i] {
                                    return Err(format!(
                                        "{name}: conn {conn}, index {index}, {slot} differs from trigger {:?}: actual {} trigger {}",
                                        av.map(|(_, trigger)| trigger),
                                        actual_ts[i],
                                        trigger_ts[i]
                                    ));
                                }
                            }
                            for frame in [&mut *af, &mut *ef] {
                                if let Some(ts) = &mut frame.header.roundtrip {
                                    ts[i] = 0;
                                }
                            }
                        }
                    }
                }
            }
            let encoded = actual_frame
                .as_ref()
                .map(|f| {
                    f.encode_unchecked()
                        .map(|b| b.to_vec())
                        .map_err(|e| e.to_string())
                })
                .transpose();
            let reference = if name.ends_with("_rt") {
                expected_frame
                    .as_ref()
                    .map(|f| {
                        f.encode_unchecked()
                            .map(|b| b.to_vec())
                            .map_err(|e| e.to_string())
                    })
                    .transpose()
            } else {
                Ok(ev.map(|(_, _, bytes)| bytes.clone()))
            };
            if !sanity
                || encoded.is_err()
                || reference.is_err()
                || encoded.as_ref().ok() != reference.as_ref().ok()
                || av.is_none()
                || ev.is_none()
            {
                let actual_bytes = av
                    .map(|(f, _)| {
                        f.encode_unchecked()
                            .map(|b| hex(&b))
                            .unwrap_or_else(|e| format!("encode error: {e}"))
                    })
                    .unwrap_or_else(|| "<missing>".into());
                let expected_bytes = ev
                    .map(|(_, _, b)| hex(b))
                    .unwrap_or_else(|| "<missing>".into());
                return Err(format!(
                    "{name}: conn {conn}, index {index}, expected n {}, trigger {}, counts actual {} expected {}, codec sanity {sanity}; actual hex {actual_bytes}, header {:?}; expected hex {expected_bytes}, header {:?}",
                    ev.map(|(n, _, _)| n.to_string())
                        .unwrap_or_else(|| "<missing>".into()),
                    av.map(|(_, trigger)| format!("{trigger:?}"))
                        .unwrap_or_else(|| "<missing>".into()),
                    a.len(),
                    e.len(),
                    av.map(|(f, _)| &f.header),
                    ev.map(|(_, f, _)| &f.header)
                ));
            }
            if let (Some((_, trigger)), Some((expected_n, _, _))) = (av, ev) {
                let valid = match trigger {
                    Trigger::Frame { conn, n, .. } => {
                        n < expected_n
                            && !input_numbers.iter().any(|(input_conn, input_n)| {
                                input_conn == conn && n < input_n && input_n < expected_n
                            })
                    }
                    Trigger::Closed { before_n } => before_n <= expected_n,
                    Trigger::Connected { conn, n } => {
                        return Err(format!(
                            "{name}: unexpected Connected trigger for conn {conn} n {n}"
                        ));
                    }
                };
                if !valid {
                    return Err(format!(
                        "{name}: conn {conn}, index {index}, expected n {expected_n}, invalid trigger {trigger:?}"
                    ));
                }
            }
            count += 1;
        }
    }
    if count == 0 {
        return Err(format!("{name}: compared zero frames"));
    }
    Ok(count)
}

#[test]
fn every_fixture_is_listed() {
    let dir = fixtures();
    let mut names = BTreeSet::new();
    for name in FULL
        .iter()
        .copied()
        .chain(PREFIX.iter().map(|(name, _)| *name))
    {
        assert!(names.insert(name), "duplicate fixture {name}.jsonl");
        assert!(
            dir.join(format!("{name}.jsonl")).is_file(),
            "missing fixture {name}.jsonl (RBUS_WIRE_FIXTURES)"
        );
    }
    for entry in
        fs::read_dir(&dir).unwrap_or_else(|e| panic!("RBUS_WIRE_FIXTURES {}: {e}", dir.display()))
    {
        let entry = entry.expect("fixture directory entry");
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "jsonl") {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .expect("fixture filename must be UTF-8");
            assert!(names.contains(name), "unlisted fixture {}", path.display());
        }
    }
}
macro_rules! replay_tests {
    ($( $test:ident: $name:literal, $limit:expr; )*) => { $(#[test] fn $test() { let count = replay($name, $limit).unwrap_or_else(|e| panic!("{e}")); println!("{}: {count} frames OK", $name); })* };
}
replay_tests! {
    replay_datetime_value: "datetime_value", None;
    replay_events_general: "events_general", None;
    replay_events_interval: "events_interval", None;
    replay_events_value_change: "events_value_change", None;
    replay_get_single: "get_single", None;
    replay_get_single_rt: "get_single_rt", None;
    replay_methods: "methods", None;
    replay_subscribe_filter_initial: "subscribe_filter_initial", None;
    replay_undeliverable: "undeliverable", None;
    replay_discovery_prefix: "discovery", Some(60);
    replay_get_all_types_prefix: "get_all_types", Some(60);
    replay_get_multi_prefix: "get_multi", Some(60);
    replay_get_names_prefix: "get_names", Some(60);
    replay_set_values_prefix: "set_values", Some(67);
    replay_tables_prefix: "tables", Some(31);
}
