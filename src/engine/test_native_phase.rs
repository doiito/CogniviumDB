//! Opt-in, fixed two-slot test identity; no resource admission or product clock.
use cognivium_testkit::phase::PhaseTimeline;
use serde::Serialize;
use std::{
    io::{self, Write},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const PREFIX: &[u8] = b"ROOT_NATIVE_PHASE ";
const MAXIMUM_FRAME_BYTES: usize = 4096;
static ENABLED: OnceLock<bool> = OnceLock::new();
static NEXT_SCOPE: AtomicU64 = AtomicU64::new(0);

pub(super) struct Scope(Option<Active>);
struct Active {
    label: &'static str,
    scope: u64,
    timeline: PhaseTimeline<Snapshot, 2>,
}
#[derive(Debug, Clone, Copy)]
struct Snapshot {
    pid: u32,
    os_tid: Option<u32>,
    utc_ns: u64,
    panicking: bool,
}
#[derive(Serialize)]
struct Record<'a> {
    version: u8,
    label: &'a str,
    phase: &'a str,
    scope: u64,
    pid: u32,
    os_tid: Option<u32>,
    utc_ns: u64,
    elapsed_ns: u64,
    capture_elapsed_ns: u64,
    panicking: bool,
}

pub(super) fn enter(label: &'static str) -> Scope {
    let enabled = *ENABLED.get_or_init(|| {
        std::env::var_os("COGNIVIUM_ROOT_NATIVE_PHASE_TRACE").as_deref()
            == Some(std::ffi::OsStr::new("1"))
    });
    Scope::when_enabled(enabled, || {
        let mut active = Active {
            label,
            scope: NEXT_SCOPE.fetch_add(1, Ordering::Relaxed),
            timeline: PhaseTimeline::new(),
        };
        active.capture("begin");
        active
    })
}
impl Scope {
    fn when_enabled(enabled: bool, capture: impl FnOnce() -> Active) -> Self {
        Self(if enabled { Some(capture()) } else { None })
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(active) = self.0.as_mut() {
            active.capture("end");
        }
    }
}
impl Active {
    fn capture(&mut self, phase: &'static str) {
        if self.timeline.capture(phase, snapshot).is_err() {
            return;
        }
        let Some(mark) = self.timeline.marks().last() else {
            return;
        };
        let record = Record {
            version: 1,
            label: self.label,
            phase: mark.label,
            scope: self.scope,
            pid: mark.snapshot.pid,
            os_tid: mark.snapshot.os_tid,
            utc_ns: mark.snapshot.utc_ns,
            elapsed_ns: nanos(mark.elapsed.as_nanos()),
            capture_elapsed_ns: nanos(mark.capture_elapsed.as_nanos()),
            panicking: mark.snapshot.panicking,
        };
        // A short/closed diagnostic stream must not alter test execution or
        // unwind twice. Missing complete frames invalidate qualification.
        let _ = write_record(&mut io::stderr().lock(), &record);
    }
}
fn nanos(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
fn snapshot() -> Snapshot {
    Snapshot {
        pid: std::process::id(),
        os_tid: os_tid(),
        utc_ns: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|value| nanos(value.as_nanos()))
            .unwrap_or(0),
        panicking: std::thread::panicking(),
    }
}
#[cfg(target_os = "linux")]
fn os_tid() -> Option<u32> {
    std::fs::read_link("/proc/thread-self")
        .ok()
        .and_then(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse().ok())
        })
}
#[cfg(not(target_os = "linux"))]
fn os_tid() -> Option<u32> {
    None
}

struct Frame {
    bytes: [u8; MAXIMUM_FRAME_BYTES],
    len: usize,
}
impl Frame {
    fn new() -> Self {
        Self {
            bytes: [0; MAXIMUM_FRAME_BYTES],
            len: 0,
        }
    }
}
impl Write for Frame {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.bytes.len() - self.len {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "Root diagnostic frame exceeds 4096 bytes",
            ));
        }
        self.bytes[self.len..self.len + bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn write_record(writer: &mut impl Write, record: &Record<'_>) -> io::Result<()> {
    write_frame(writer, PREFIX, record)
}

pub(super) fn write_frame(
    writer: &mut impl Write,
    prefix: &[u8],
    record: &impl Serialize,
) -> io::Result<()> {
    let mut frame = Frame::new();
    frame.write_all(prefix)?;
    serde_json::to_writer(&mut frame, record).map_err(io::Error::other)?;
    frame.write_all(b"\n")?;
    // One complete <= PIPE_BUF write. Do not stream JSON or retry a partial
    // frame among independent writers sharing the same stdout/stderr pipe.
    let written = writer.write(&frame.bytes[..frame.len])?;
    if written != frame.len {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "Root diagnostic frame was partially written",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
