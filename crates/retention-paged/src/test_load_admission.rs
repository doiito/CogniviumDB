//! Process-local admission for tests that exercise physical retention build I/O.

use std::{sync::OnceLock, time::Duration};

use cognivium_testkit::concurrency_gate::{ConcurrencyGate, ConcurrencyPermit};

const PHYSICAL_BUILD_CAPACITY: usize = 1;
const MAXIMUM_WAITERS: usize = 64;
const MAXIMUM_WAIT: Duration = Duration::from_secs(600);

static PHYSICAL_BUILD_GATE: OnceLock<ConcurrencyGate> = OnceLock::new();

pub(crate) struct PhysicalBuildPermit {
    permit: Option<ConcurrencyPermit<'static>>,
    test_name: String,
    ticket: u64,
}

pub(crate) fn physical_build_permit() -> PhysicalBuildPermit {
    let test_name = std::thread::current()
        .name()
        .unwrap_or("unnamed-retention-test")
        .to_owned();
    let permit = gate().acquire(MAXIMUM_WAIT).unwrap_or_else(|error| {
        panic!("physical retention build admission failed for {test_name}: {error}")
    });
    let admission = permit.admission();
    eprintln!(
        "PAGED_RETENTION_TEST_ADMISSION phase=admit test={test_name:?} ticket={} \
         contended={} capacity={} active={} waiting={} peak_active={} peak_waiting={} \
         admissions_total={} contended_admissions_total={}",
        admission.ticket,
        admission.contended,
        admission.snapshot.capacity,
        admission.snapshot.active,
        admission.snapshot.waiting,
        admission.snapshot.peak_active,
        admission.snapshot.peak_waiting,
        admission.snapshot.admissions_total,
        admission.snapshot.contended_admissions_total,
    );
    PhysicalBuildPermit {
        permit: Some(permit),
        test_name,
        ticket: admission.ticket,
    }
}

fn gate() -> &'static ConcurrencyGate {
    PHYSICAL_BUILD_GATE.get_or_init(|| {
        ConcurrencyGate::new(PHYSICAL_BUILD_CAPACITY, MAXIMUM_WAITERS)
            .expect("physical retention build gate configuration is valid")
    })
}

impl Drop for PhysicalBuildPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        match gate().snapshot() {
            Ok(snapshot) => eprintln!(
                "PAGED_RETENTION_TEST_ADMISSION phase=release test={:?} ticket={} \
                 capacity={} active={} waiting={} peak_active={} peak_waiting={} \
                 admissions_total={} contended_admissions_total={}",
                self.test_name,
                self.ticket,
                snapshot.capacity,
                snapshot.active,
                snapshot.waiting,
                snapshot.peak_active,
                snapshot.peak_waiting,
                snapshot.admissions_total,
                snapshot.contended_admissions_total,
            ),
            Err(error) => eprintln!(
                "PAGED_RETENTION_TEST_ADMISSION phase=release_snapshot_error test={:?} \
                 ticket={} error={error:?}",
                self.test_name, self.ticket,
            ),
        }
    }
}
