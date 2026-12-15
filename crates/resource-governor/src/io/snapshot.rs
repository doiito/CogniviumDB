//! Global counter observation without retaining operation receipts or reservations.
use super::{DeviceIoGovernor, DeviceIoSnapshot, Inner};
use cognivium_common::Result;
use std::sync::Arc;

/// Read-only scheduling/capacity ledger. It owns no operation observer or permit.
#[derive(Debug, Clone)]
pub struct DeviceIoSnapshotObserver(Arc<Inner>);

impl DeviceIoSnapshotObserver {
    pub fn snapshot(&self) -> Result<DeviceIoSnapshot> {
        // Reuse the authoritative snapshot kernel without an operation-scoped owner.
        DeviceIoGovernor(self.0.clone(), None, None).snapshot()
    }
}

impl DeviceIoGovernor {
    pub fn snapshot_observer(&self) -> DeviceIoSnapshotObserver {
        DeviceIoSnapshotObserver(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DeviceIoOperationLimits, IoClass, IoRequest, WorkloadId};
    use cognivium_common::{Deadline, SharedMemoryBudget};
    use std::time::Duration;

    #[test]
    fn snapshot_observer_does_not_keep_operation_memory_reserved() {
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let memory = SharedMemoryBudget::new(4096);
        let (observed, operation) = governor
            .observe_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 4096,
                    maximum_metadata_operations: 16,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert!(memory.usage().used > 0);
        let monitor = observed.snapshot_observer();
        assert_eq!(monitor.snapshot().unwrap(), governor.snapshot().unwrap());
        drop(observed);
        drop(operation);
        assert_eq!(memory.usage().used, 0);
        drop(governor);
        assert_eq!(monitor.snapshot().unwrap().inflight_operations, 0);
    }

    #[test]
    fn snapshot_observer_tracks_outstanding_permits_until_last_owner_returns() {
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let monitor = governor.snapshot_observer();
        let clone = monitor.clone();
        let io = governor
            .acquire_default(IoRequest::metadata(IoClass::Bulk, WorkloadId(1)))
            .unwrap();
        let capacity = governor.reserve_capacity(10_000, 123, 1).unwrap();
        drop(governor);
        assert_eq!(monitor.snapshot().unwrap().inflight_operations, 1);
        assert_eq!(monitor.snapshot().unwrap().capacity.reserved_bytes, 123);
        drop(io);
        drop(capacity);
        drop(monitor);
        let last = clone.snapshot().unwrap();
        assert_eq!(last.inflight_operations, 0);
        assert_eq!(last.inflight_bytes, 0);
        assert_eq!(last.capacity.reserved_bytes, 0);
        assert!(last.classes.values().all(|class| class.queued == 0));
    }
}
