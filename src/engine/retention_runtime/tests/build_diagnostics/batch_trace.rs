//! One owned, instance-bound event under the caller's existing stderr lock.
use std::{
    io::{self, Write},
    path::Path,
};

use serde::{Serialize, Serializer, ser::SerializeSeq};

use super::BuildDiagnostics;

#[derive(Serialize)]
struct Snapshot<'a, 'root> {
    pid: u32,
    root: &'root str,
    capture_failed: bool,
    phases: Phases<'a, 'root>,
}

struct Phases<'a, 'root>(&'a BuildDiagnostics<'root>);

#[derive(Serialize)]
struct Phase<'a> {
    phase: &'a str,
    unix_ns: Option<String>,
    elapsed_ns: String,
    capture_ns: String,
    failed: bool,
    remaining_ns: String,
}

impl Serialize for Phases<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.timeline.marks().count()))?;
        for mark in self.0.timeline.marks() {
            sequence.serialize_element(&Phase {
                phase: mark.label,
                unix_ns: mark.snapshot.wall_unix_ns.map(|value| value.to_string()),
                elapsed_ns: mark.elapsed.as_nanos().to_string(),
                capture_ns: mark.capture_elapsed.as_nanos().to_string(),
                failed: mark.snapshot.failed,
                remaining_ns: mark.snapshot.deadline_remaining.as_nanos().to_string(),
            })?;
        }
        sequence.end()
    }
}

pub(super) fn write_snapshot(
    writer: &mut impl Write,
    root: &Path,
    diagnostics: &BuildDiagnostics<'_>,
) -> io::Result<()> {
    let root = root
        .to_str()
        .filter(|value| value.len() <= 4096 && value.starts_with('/') && !value.ends_with('/'))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid diagnostic root"))?;
    for mark in diagnostics.timeline.marks() {
        if mark.label.is_empty()
            || mark.label.len() > 128
            || !mark
                .label
                .bytes()
                .all(|value| value.is_ascii_lowercase() || value == b'-')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid diagnostic phase",
            ));
        }
    }
    // <=4096 root bytes (sixfold escaping), eight bounded phases, no payload.
    // No allocation proportional to the input or second copy of the timeline.
    writer.write_all(b"RETENTION_BUILD_SYNC_SNAPSHOT ")?;
    serde_json::to_writer(
        &mut *writer,
        &Snapshot {
            pid: std::process::id(),
            root,
            capture_failed: diagnostics.capture_failed,
            phases: Phases(diagnostics),
        },
    )
    .map_err(io::Error::other)?;
    writer.write_all(b"\n")
}
