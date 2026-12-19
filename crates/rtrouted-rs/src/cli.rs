//! Command-line parsing for `rtrouted-rs`.

use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};

use rbus_broker_core::api::Level;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Options {
    pub(crate) sockets: Vec<String>,
    pub(crate) config_file: Option<String>,
    pub(crate) log_level: Option<Level>,
    pub(crate) debug_route: bool,
    pub(crate) max_clients: Option<usize>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Parsed {
    Run {
        options: Options,
        warnings: Vec<String>,
    },
    Help {
        warnings: Vec<String>,
    },
    Refused {
        reason: String,
        warnings: Vec<String>,
    },
}

// Help topics follow rbus src/rtmessage/rtrouted.c:171; the descriptions
// reflect the Rust broker's supported behavior.
pub(crate) const HELP: &str = "rtrouted-rs [OPTIONS]...\n\
\t-f, --foreground          Run in foreground\n\
\t-d, --no-delay            Accepted with no effect\n\
\t-l, --log-level <level>   Change logging level\n\
\t-r, --debug-route         Enable traffic monitor (not implemented yet)\n\
\t-s, --socket <URI>        Listen on tcp://ip:port or unix:///path\n\
\t-c, --config <file>       Read configuration from file\n\
\t    --max-clients <n>     Limit the number of clients\n\
\t-h, --help                Print this help\n";

#[derive(Clone, Copy, PartialEq, Eq)]
enum OptionKind {
    Socket,
    Config,
    LogLevel,
    DebugRoute,
    Foreground,
    NoDelay,
    Help,
    MaxClients,
}

impl OptionKind {
    fn needs_value(self) -> bool {
        matches!(
            self,
            Self::Socket | Self::Config | Self::LogLevel | Self::MaxClients
        )
    }
}

const LONG_OPTIONS: &[(&str, OptionKind)] = &[
    ("socket", OptionKind::Socket),
    ("config", OptionKind::Config),
    ("log-level", OptionKind::LogLevel),
    ("debug-route", OptionKind::DebugRoute),
    ("foreground", OptionKind::Foreground),
    ("no-delay", OptionKind::NoDelay),
    ("help", OptionKind::Help),
    ("max-clients", OptionKind::MaxClients),
];

fn apply(
    kind: OptionKind,
    value: Option<String>,
    options: &mut Options,
    warnings: &mut Vec<String>,
) -> bool {
    match kind {
        OptionKind::Socket => options.sockets.push(value.expect("required value")),
        OptionKind::Config => options.config_file = value,
        OptionKind::LogLevel => {
            let value = value.expect("required value");
            let level = match value.to_ascii_lowercase().as_str() {
                "debug" => Some(Level::Debug),
                "info" => Some(Level::Info),
                "warn" => Some(Level::Warn),
                "error" => Some(Level::Error),
                "fatal" => Some(Level::Fatal),
                _ => None,
            };
            if let Some(level) = level {
                options.log_level = Some(level);
            } else {
                warnings.push(format!("invalid log level: {value}"));
            }
        }
        OptionKind::MaxClients => {
            let value = value.expect("required value");
            match value.parse::<usize>() {
                Ok(n) if n > 0 => options.max_clients = Some(n),
                _ => warnings.push(format!("invalid max-clients: {value}")),
            }
        }
        OptionKind::DebugRoute => options.debug_route = true,
        OptionKind::Foreground | OptionKind::NoDelay => {}
        OptionKind::Help => return true,
    }
    false
}

fn convert_value(
    kind: OptionKind,
    value: OsString,
    warned: bool,
    warnings: &mut Vec<String>,
) -> Result<String, ()> {
    match value.into_string() {
        Ok(value) => Ok(value),
        Err(_) if kind == OptionKind::Socket => Err(()),
        Err(value) => {
            if !warned {
                warnings.push("argument contains non-UTF-8 bytes".to_owned());
            }
            Ok(value.to_string_lossy().into_owned())
        }
    }
}

// Option meanings and socket ordering: rbus src/rtmessage/rtrouted.c:1985
// and rbus src/rtmessage/rtrouted.c:2046.
pub(crate) fn parse(args: impl IntoIterator<Item = OsString>, default_uri: &str) -> Parsed {
    let mut args = args.into_iter();
    let mut options = Options {
        sockets: Vec::new(),
        config_file: None,
        log_level: None,
        debug_route: false,
        max_clients: None,
    };
    let mut warnings = Vec::new();
    let mut ended = false;
    while let Some(raw_arg) = args.next() {
        let arg = raw_arg.to_string_lossy();
        if raw_arg.to_str().is_none() {
            warnings.push("argument contains non-UTF-8 bytes".to_owned());
        }
        if ended {
            warnings.push(format!("unexpected argument: {arg}"));
            continue;
        }
        if arg == "--" {
            ended = true;
            continue;
        }
        let raw = raw_arg.as_bytes();
        if let Some(long) = raw.strip_prefix(b"--") {
            let split = long.iter().position(|&byte| byte == b'=');
            let name_bytes = &long[..split.unwrap_or(long.len())];
            let name = String::from_utf8_lossy(name_bytes);
            let attached = split.map(|index| OsString::from_vec(long[index + 1..].to_vec()));
            let exact = LONG_OPTIONS
                .iter()
                .find(|(candidate, _)| candidate.as_bytes() == name_bytes);
            let mut matches = LONG_OPTIONS
                .iter()
                .filter(|(candidate, _)| candidate.as_bytes().starts_with(name_bytes));
            let kind = exact.map(|(_, kind)| *kind).or_else(|| {
                let first = matches.next()?;
                if matches.next().is_none() {
                    Some(first.1)
                } else {
                    None
                }
            });
            let Some(kind) = kind else {
                warnings.push(format!("unknown or ambiguous option: --{name}"));
                continue;
            };
            if !kind.needs_value() && attached.is_some() {
                warnings.push(format!("option does not take a value: --{name}"));
                continue;
            }
            let value = if kind.needs_value() {
                let warned = attached.is_some();
                let Some(value) = attached.or_else(|| args.next()) else {
                    warnings.push(format!("missing value for --{name}"));
                    continue;
                };
                match convert_value(kind, value, warned, &mut warnings) {
                    Ok(value) => Some(value),
                    Err(()) => {
                        return Parsed::Refused {
                            reason: "socket value is not UTF-8".to_owned(),
                            warnings,
                        };
                    }
                }
            } else {
                None
            };
            if apply(kind, value, &mut options, &mut warnings) {
                return Parsed::Help { warnings };
            }
        } else if let Some(short) = raw.strip_prefix(b"-").filter(|s| !s.is_empty()) {
            for (index, &byte) in short.iter().enumerate() {
                let kind = match byte {
                    b's' => OptionKind::Socket,
                    b'c' => OptionKind::Config,
                    b'l' => OptionKind::LogLevel,
                    b'r' => OptionKind::DebugRoute,
                    b'f' => OptionKind::Foreground,
                    b'd' => OptionKind::NoDelay,
                    b'h' => OptionKind::Help,
                    _ => {
                        warnings.push(format!(
                            "unknown option: -{}",
                            String::from_utf8_lossy(&[byte])
                        ));
                        continue;
                    }
                };
                let value = if kind.needs_value() {
                    let remainder = &short[index + 1..];
                    let warned = !remainder.is_empty();
                    let raw_value = if warned {
                        Some(OsString::from_vec(remainder.to_vec()))
                    } else {
                        args.next()
                    };
                    let Some(raw_value) = raw_value else {
                        warnings.push(format!("missing value for -{}", char::from(byte)));
                        break;
                    };
                    match convert_value(kind, raw_value, warned, &mut warnings) {
                        Ok(value) => Some(value),
                        Err(()) => {
                            return Parsed::Refused {
                                reason: "socket value is not UTF-8".to_owned(),
                                warnings,
                            };
                        }
                    }
                } else {
                    None
                };
                if apply(kind, value, &mut options, &mut warnings) {
                    return Parsed::Help { warnings };
                }
                if kind.needs_value() {
                    break;
                }
            }
        } else {
            warnings.push(format!("unexpected argument: {arg}"));
        }
    }
    if options.sockets.is_empty() {
        options.sockets.push(default_uri.to_owned());
    } else if let Some(index) = options
        .sockets
        .iter()
        .position(|socket| socket.starts_with("unix"))
    {
        options.sockets.swap(0, index);
    }
    Parsed::Run { options, warnings }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_strings(args: &[&str]) -> Parsed {
        parse(args.iter().map(OsString::from), "default")
    }

    fn run(args: &[&str]) -> (Options, Vec<String>) {
        match parse_strings(args) {
            Parsed::Run { options, warnings } => (options, warnings),
            other => panic!("expected run: {other:?}"),
        }
    }

    #[test]
    fn defaults_and_socket_order() {
        assert_eq!(run(&[]).0.sockets, ["default"]);
        assert_eq!(
            run(&[
                "-stcp://a",
                "--socket=tcp://b",
                "--sock",
                "unix:///c",
                "-s",
                "unix2"
            ])
            .0
            .sockets,
            ["unix:///c", "tcp://b", "tcp://a", "unix2"]
        );
    }

    #[test]
    fn options_values_and_clusters() {
        let (o, w) = run(&[
            "-fdr",
            "-cfirst",
            "--config",
            "-filename",
            "-lDEBUG",
            "--log-level=InFo",
            "--max-clients",
            "42",
        ]);
        assert!(w.is_empty());
        assert!(o.debug_route);
        assert_eq!(o.config_file.as_deref(), Some("-filename"));
        assert_eq!(o.log_level, Some(Level::Info));
        assert_eq!(o.max_clients, Some(42));
    }

    #[test]
    fn all_levels_and_invalid_values_preserve_previous() {
        for (s, level) in [
            ("debug", Level::Debug),
            ("INFO", Level::Info),
            ("Warn", Level::Warn),
            ("error", Level::Error),
            ("fatal", Level::Fatal),
        ] {
            assert_eq!(run(&["-l", s, "-l", "bad"]).0.log_level, Some(level));
        }
        let (o, w) = run(&[
            "--max-clients=5",
            "--max-clients=0",
            "--max-clients=no",
            "-lbad",
        ]);
        assert_eq!(o.max_clients, Some(5));
        assert_eq!(w.len(), 3);
    }

    #[test]
    fn warnings_and_help_stop() {
        let (o, w) = run(&["--=x", "--bogus", "--help=x", "-z", "word", "--", "-r"]);
        assert!(!o.debug_route);
        assert_eq!(w.len(), 6);
        assert_eq!(run(&["--socket"]).1.len(), 1);
        assert_eq!(run(&["-c"]).1.len(), 1);
        match parse_strings(&["bad", "-fh", "--unknown"]) {
            Parsed::Help { warnings } => assert_eq!(warnings.len(), 1),
            other => panic!("expected help: {other:?}"),
        }
        assert!(matches!(parse_strings(&["--help"]), Parsed::Help { .. }));
        assert!(matches!(parse_strings(&["--h"]), Parsed::Help { .. }));
    }

    #[test]
    fn non_utf8_short_cluster_warns() {
        let result = parse([OsString::from_vec(b"-f\xffd".to_vec())], "default");
        assert!(
            matches!(result, Parsed::Run { warnings, .. } if warnings.iter().any(|w| w.starts_with("unknown option: -")))
        );
    }

    #[test]
    fn non_utf8_socket_is_refused() {
        use std::os::unix::ffi::OsStringExt;
        for args in [
            vec![b"-sx\xff".to_vec()],
            vec![b"-s".to_vec(), b"x\xff".to_vec()],
            vec![b"--socket=x\xff".to_vec()],
            vec![b"--socket".to_vec(), b"x\xff".to_vec()],
            vec![b"-frsx\xff".to_vec()],
            vec![b"-frs".to_vec(), b"x\xff".to_vec()],
        ] {
            assert!(matches!(
                parse(args.into_iter().map(OsString::from_vec), "default"),
                Parsed::Refused { .. }
            ));
        }
    }

    #[test]
    fn non_utf8_non_socket_is_lossy() {
        use std::os::unix::ffi::OsStringExt;
        let result = parse(
            [OsString::from("-c"), OsString::from_vec(b"x\xff".to_vec())],
            "default",
        );
        match result {
            Parsed::Run { options, warnings } => {
                assert_eq!(options.config_file.as_deref(), Some("x\u{fffd}"));
                assert!(!warnings.is_empty());
            }
            other => panic!("expected run: {other:?}"),
        }
    }

    #[test]
    fn help_describes_compatibility_options() {
        for text in [
            "rtrouted-rs",
            "--foreground",
            "--no-delay",
            "no effect",
            "--log-level",
            "--debug-route",
            "traffic monitor",
            "not implemented yet",
            "--socket",
            "--config",
            "--max-clients",
            "--help",
        ] {
            assert!(HELP.contains(text), "missing {text}");
        }
    }
}
