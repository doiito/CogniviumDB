//! Qualified process-local admission for physical maintenance test workflows.
use cognivium_testkit::concurrency_gate::{
    ConcurrencyGate, ConcurrencyGateSnapshot, ConcurrencyPermit,
};
use std::{io::Write, sync::OnceLock, time::Duration};

// ADR-0817: both fixed two-way qualification groups passed before enabling this.
const PHYSICAL_MAINTENANCE_CAPACITY: usize = 2;
const MAXIMUM_WAITERS: usize = 64;
const MAXIMUM_WAIT: Duration = Duration::from_secs(600);
const MAXIMUM_FRAME_BYTES: usize = 4096;
static PHYSICAL_MAINTENANCE_GATE: OnceLock<ConcurrencyGate> = OnceLock::new();

pub(crate) struct PhysicalMaintenancePermit {
    permit: Option<ConcurrencyPermit<'static>>,
    test_name: String,
    ticket: u64,
}

pub(crate) fn physical_maintenance_permit() -> PhysicalMaintenancePermit {
    let test_name = std::thread::current()
        .name()
        .expect("physical maintenance admission requires a named outer test")
        .to_owned();
    assert!(test_name.len() <= 512);
    let permit = gate().acquire(MAXIMUM_WAIT).unwrap_or_else(|error| {
        panic!("physical storage maintenance admission failed for {test_name}: {error}")
    });
    let admission = permit.admission();
    emit(
        "admit",
        &test_name,
        admission.ticket,
        Some(admission.contended),
        admission.snapshot,
    )
    .expect("physical maintenance admission log must be writable");
    PhysicalMaintenancePermit {
        permit: Some(permit),
        test_name,
        ticket: admission.ticket,
    }
}

fn gate() -> &'static ConcurrencyGate {
    PHYSICAL_MAINTENANCE_GATE.get_or_init(|| {
        ConcurrencyGate::new(PHYSICAL_MAINTENANCE_CAPACITY, MAXIMUM_WAITERS)
            .expect("qualified physical maintenance gate bounds are valid")
    })
}

fn emit(
    phase: &str,
    test_name: &str,
    ticket: u64,
    contended: Option<bool>,
    snapshot: ConcurrencyGateSnapshot,
) -> std::io::Result<()> {
    let row = serde_json::json!({
        "version": 1, "phase": phase, "test": test_name, "ticket": ticket,
        "contended": contended, "capacity": snapshot.capacity,
        "maximum_waiters": snapshot.maximum_waiters, "active": snapshot.active,
        "waiting": snapshot.waiting, "peak_active": snapshot.peak_active,
        "peak_waiting": snapshot.peak_waiting, "admissions_total": snapshot.admissions_total,
        "contended_admissions_total": snapshot.contended_admissions_total,
    });
    // Keep the shared libtest stdout/stderr pipe frame atomic on Linux.
    let frame = format!("STORAGE_DURABILITY_TEST_ADMISSION {row}\n");
    assert!(frame.len() <= MAXIMUM_FRAME_BYTES);
    std::io::stderr().lock().write_all(frame.as_bytes())
}

impl Drop for PhysicalMaintenancePermit {
    fn drop(&mut self) {
        // The outer test declares this owner before its fixtures and workers.
        drop(self.permit.take());
        match gate().snapshot() {
            Ok(snapshot) => {
                let _ = emit("release", &self.test_name, self.ticket, None, snapshot);
            }
            Err(error) => eprintln!(
                "STORAGE_DURABILITY_TEST_RELEASE_ERROR test={:?} ticket={} error={error:?}",
                self.test_name, self.ticket,
            ),
        }
    }
}
