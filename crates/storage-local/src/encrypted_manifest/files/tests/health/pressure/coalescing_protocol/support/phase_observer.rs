//! Opt-in test diagnostics; no product behavior or deadline substitution.
use super::Event;
use cognivium_common::Deadline;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoSnapshot, DeviceIoSnapshotObserver};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const MAXIMUM_FRAME_BYTES: usize = 4096;
#[cfg(all(test, target_os = "linux"))]
mod tests;

#[derive(Default)]
pub(super) struct PhaseObserver {
    enabled: AtomicBool,
    context: Mutex<Option<Arc<Context>>>,
}
struct Context {
    phase: usize,
    later_unbounded: bool,
    original: Deadline,
    started: Instant,
    root: String,
    root_truncated: bool,
    io: DeviceIoSnapshotObserver,
}
impl PhaseObserver {
    pub fn begin(
        &self,
        root: &Path,
        phase: usize,
        later_unbounded: bool,
        original: Deadline,
        io: &DeviceIoGovernor,
    ) {
        if std::env::var_os("COGNIVIUM_PRESSURE_PHASE_TRACE").as_deref()
            != Some(std::ffi::OsStr::new("1"))
        {
            return;
        }
        let path = root.to_string_lossy();
        let root = bounded_text(&path, 256);
        let context = Arc::new(Context {
            phase,
            later_unbounded,
            original,
            started: Instant::now(),
            root_truncated: root.len() != path.len(),
            root,
            io: io.snapshot_observer(),
        });
        *self.context.lock().unwrap() = Some(context.clone());
        self.enabled.store(true, Ordering::Release);
        context.emit("capture_before", None, None, None);
    }
    pub fn stage(&self, stage: &'static str) {
        self.emit(stage, None, None, None);
    }
    pub fn event(&self, stage: &'static str, event: Event, ordinal: usize, ok: Option<bool>) {
        self.emit(stage, Some(event), Some(ordinal), ok);
    }
    fn emit(
        &self,
        stage: &'static str,
        event: Option<Event>,
        ordinal: Option<usize>,
        ok: Option<bool>,
    ) {
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        // Clone a fixed-size handle; neither lock spans output or a provider pause.
        let context = self.context.lock().unwrap().clone();
        if let Some(context) = context {
            context.emit(stage, event, ordinal, ok);
        }
    }
    pub fn finish(&self) {
        if !self.enabled.swap(false, Ordering::AcqRel) {
            return;
        }
        let context = self.context.lock().unwrap().take();
        if let Some(context) = context {
            context.emit("trace_end", None, None, None);
        }
    }
}
impl Context {
    fn emit(
        &self,
        stage: &'static str,
        event: Option<Event>,
        ordinal: Option<usize>,
        ok: Option<bool>,
    ) {
        let (io, io_error) = match self.io.snapshot() {
            Ok(snapshot) => (Some(compact_io(snapshot)), None),
            Err(error) => (None, Some(bounded_text(&error.code, 64))),
        };
        let row = self.row(stage, event, ordinal, ok, io, io_error);
        write_record(&mut std::io::stderr().lock(), &row);
    }
    fn row(
        &self,
        stage: &'static str,
        event: Option<Event>,
        ordinal: Option<usize>,
        ok: Option<bool>,
        io: Option<serde_json::Value>,
        io_error: Option<String>,
    ) -> serde_json::Value {
        let remaining = self.original.remaining();
        let utc_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| bounded_nanos(duration.as_nanos()))
            .unwrap_or(0);
        serde_json::json!({
            "version": 2, "stage": stage, "phase": self.phase, "later_unbounded": self.later_unbounded,
            "remaining_ns": bounded_nanos(remaining.as_nanos()), "expired": remaining.is_zero(),
            "elapsed_ns": bounded_nanos(self.started.elapsed().as_nanos()), "utc_ns": utc_ns,
            "pid": std::process::id(), "os_tid": os_tid(),
            "thread": format!("{:?}", std::thread::current().id()), "root": self.root,
            "root_truncated": self.root_truncated, "generate": event.map(|event| event.0),
            "object_kind": event.map(|event| event.1), "ordinal": ordinal, "provider_ok": ok,
            "io": io, "io_error": io_error,
        })
    }
}
fn bounded_nanos(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
fn bounded_text(value: &str, bytes: usize) -> String {
    value
        .char_indices()
        .take_while(|(index, value)| index + value.len_utf8() <= bytes)
        .map(|(_, value)| value)
        .collect()
}
fn compact_io(snapshot: DeviceIoSnapshot) -> serde_json::Value {
    // Preserve actual class counters and explicit column names in a bounded frame.
    let classes = snapshot
        .classes
        .into_iter()
        .map(|(class, counters)| {
            (
                class,
                [
                    u64::try_from(counters.queued).unwrap_or(u64::MAX),
                    u64::try_from(counters.inflight_operations).unwrap_or(u64::MAX),
                    counters.admitted_total,
                    counters.completed_total,
                    counters.wait_micros_total,
                    counters.service_micros_total,
                    counters.timed_out_total,
                ],
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    serde_json::json!({
        "device_label": bounded_text(&snapshot.device_label, 32), "fenced": snapshot.fenced,
        "inflight_operations": snapshot.inflight_operations, "inflight_bytes": snapshot.inflight_bytes,
        "peak_inflight_operations": snapshot.peak_inflight_operations,
        "max_inflight_operations": snapshot.max_inflight_operations,
        "max_inflight_bytes": snapshot.max_inflight_bytes, "max_request_bytes": snapshot.max_request_bytes,
        "max_queued_operations": snapshot.max_queued_operations, "capacity": snapshot.capacity,
        "class_fields": ["queued", "inflight_operations", "admitted_total", "completed_total",
            "wait_micros_total", "service_micros_total", "timed_out_total"], "classes": classes,
    })
}
fn write_record(writer: &mut impl Write, row: &serde_json::Value) {
    // Display directly on stderr streams many writes. Format the entire line
    // first so the shared stdout/stderr pipe receives one bounded frame.
    let frame = format!("PRESSURE_PHASE_TRACE {row}\n");
    assert!(frame.len() <= MAXIMUM_FRAME_BYTES);
    writer.write_all(frame.as_bytes()).unwrap();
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
