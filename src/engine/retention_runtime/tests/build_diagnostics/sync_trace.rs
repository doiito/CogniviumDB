//! Opt-in private correlation only; never a deadline or resource decision.
use std::{
    io::{self, Write},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;

pub(super) fn enabled() -> bool {
    std::env::var_os("COGNIVIUM_RETENTION_BUILD_SYNC_TRACE").is_some_and(|value| value == "1")
}

pub(super) fn timestamp() -> Option<u128> {
    unix_ns(SystemTime::now())
}

fn unix_ns(time: SystemTime) -> Option<u128> {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .map(|value| value.as_nanos())
}

#[derive(Serialize)]
struct Identity<'a> {
    pid: u32,
    root: &'a str,
}

pub(in crate::engine::retention_runtime::tests) fn write_identity(root: &Path) {
    if enabled() {
        // A diagnostic write cannot change the original operation result.
        let _ = identity_to(&mut io::stderr().lock(), std::process::id(), root);
    }
}

fn identity_to(writer: &mut impl Write, pid: u32, root: &Path) -> io::Result<()> {
    let root = root
        .to_str()
        .filter(|value| !value.is_empty() && value.len() <= 4096 && Path::new(value).is_absolute())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid diagnostic root"))?;
    writer.write_all(b"RETENTION_BUILD_SYNC_ATTEMPT ")?;
    serde_json::to_writer(&mut *writer, &Identity { pid, root }).map_err(io::Error::other)?;
    writer.write_all(b"\n")
}

#[derive(Serialize)]
struct Phase<'a> {
    phase: &'a str,
    unix_ns: Option<String>,
    elapsed_ns: String,
    capture_ns: String,
}

pub(super) fn write_phase(
    writer: &mut impl Write,
    label: &str,
    wall_unix_ns: Option<u128>,
    elapsed: Duration,
    capture: Duration,
) -> io::Result<()> {
    if label.is_empty()
        || label.len() > 128
        || !label
            .bytes()
            .all(|value| value.is_ascii_lowercase() || value == b'-')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid diagnostic phase",
        ));
    }
    writer.write_all(b"RETENTION_BUILD_SYNC_PHASE ")?;
    serde_json::to_writer(
        &mut *writer,
        &Phase {
            phase: label,
            unix_ns: wall_unix_ns.map(|value| value.to_string()),
            elapsed_ns: elapsed.as_nanos().to_string(),
            capture_ns: capture.as_nanos().to_string(),
        },
    )
    .map_err(io::Error::other)?;
    writer.write_all(b"\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wall_before_epoch_is_unavailable_not_a_fabricated_origin() {
        assert_eq!(unix_ns(UNIX_EPOCH), Some(0));
        assert_eq!(unix_ns(UNIX_EPOCH - Duration::from_nanos(1)), None);
        assert_eq!(unix_ns(UNIX_EPOCH + Duration::from_nanos(1)), Some(1));
    }

    #[test]
    fn exact_maximum_and_unavailable_phase_are_closed_and_bounded() {
        for wall in [None, Some(u128::MAX)] {
            let mut body = Vec::new();
            write_phase(
                &mut body,
                &"a".repeat(128),
                wall,
                Duration::MAX,
                Duration::MAX,
            )
            .unwrap();
            assert!(body.len() <= 1024);
            let text = std::str::from_utf8(&body).unwrap();
            let value: serde_json::Value =
                serde_json::from_str(text.strip_prefix("RETENTION_BUILD_SYNC_PHASE ").unwrap())
                    .unwrap();
            let keys: Vec<_> = value
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(keys, ["capture_ns", "elapsed_ns", "phase", "unix_ns"]);
            assert_eq!(value["elapsed_ns"], Duration::MAX.as_nanos().to_string());
            assert_eq!(value["capture_ns"], Duration::MAX.as_nanos().to_string());
            assert_eq!(
                value["unix_ns"],
                serde_json::to_value(wall.map(|v| v.to_string())).unwrap()
            );
        }
        for label in ["", "a\nsecret", "arbitrary/payload", &"a".repeat(129)] {
            assert!(
                write_phase(
                    &mut Vec::new(),
                    label,
                    Some(0),
                    Duration::ZERO,
                    Duration::ZERO
                )
                .is_err()
            );
        }
    }

    #[test]
    fn identity_json_escapes_private_path_and_rejects_unbounded_or_relative_root() {
        let mut body = Vec::new();
        identity_to(&mut body, 1, Path::new("/test/root\nquote\"")).unwrap();
        assert_eq!(body.iter().filter(|&&v| v == b'\n').count(), 1);
        let text = std::str::from_utf8(&body).unwrap();
        let value: serde_json::Value =
            serde_json::from_str(text.strip_prefix("RETENTION_BUILD_SYNC_ATTEMPT ").unwrap())
                .unwrap();
        assert_eq!(value.as_object().unwrap().len(), 2);
        assert_eq!(value["root"], "/test/root\nquote\"");
        assert_eq!(value["pid"], 1);
        for path in ["", "relative", &format!("/{}", "a".repeat(4096))] {
            assert!(identity_to(&mut Vec::new(), 1, Path::new(path)).is_err());
        }
    }
}
