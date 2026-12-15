use std::{
    mem,
    sync::{Arc, Mutex},
};

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

use super::{IoDirection, IoOutcome, IoRequest, IoRequestKind};

/// Conservative fixed charge for one observer, its Arc header and reservation
/// ownership. There is no per-operation heap growth in this ledger.
pub const OPERATION_OBSERVER_MEMORY_BYTES: usize = 512;
const _: () = assert!(
    mem::size_of::<OperationState>() + 2 * mem::size_of::<usize>()
        <= OPERATION_OBSERVER_MEMORY_BYTES
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceIoOperationLimits {
    pub maximum_admitted_data_bytes: u64,
    pub maximum_metadata_operations: u64,
}

impl DeviceIoOperationLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_admitted_data_bytes == 0 || self.maximum_metadata_operations == 0 {
            return Err(StableError::new(
                "IO_OPERATION_CONFIG",
                "operation I/O byte and metadata limits must be nonzero",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct DeviceIoOperationReceipt {
    pub admitted_data_bytes: u64,
    pub data_operations: u64,
    pub completed_data_bytes: u64,
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_unclassified_bytes: u64,
    pub metadata_operations: u64,
    /// Metadata operations admitted before the device scheduling domain could
    /// be resolved. They are included in `metadata_operations`, but did not
    /// pass through the device queue.
    pub bootstrap_metadata_operations: u64,
    pub failed_operations: u64,
    pub cancelled_operations: u64,
}

#[derive(Debug, Default)]
struct OperationCounters {
    receipt: DeviceIoOperationReceipt,
    outstanding: u64,
    sealed: bool,
    invalid: bool,
}

#[derive(Debug)]
struct OperationState {
    limits: DeviceIoOperationLimits,
    deadline: Deadline,
    read_only: bool,
    counters: Mutex<OperationCounters>,
    _reservation: MemoryReservation,
}

#[derive(Debug, Clone)]
pub struct DeviceIoOperationObserver(Arc<OperationState>);

#[derive(Debug)]
pub(super) struct OperationTicket {
    observer: DeviceIoOperationObserver,
    request: IoRequest,
    committed: bool,
}

impl DeviceIoOperationObserver {
    pub(super) fn new(
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
        read_only: bool,
        bootstrap_metadata_operations: u64,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        deadline.check().map_err(|_| deadline_error())?;
        if bootstrap_metadata_operations > limits.maximum_metadata_operations {
            return Err(limit_error());
        }
        let reservation = parent_memory.reserve(OPERATION_OBSERVER_MEMORY_BYTES)?;
        let counters = OperationCounters {
            receipt: DeviceIoOperationReceipt {
                metadata_operations: bootstrap_metadata_operations,
                bootstrap_metadata_operations,
                ..DeviceIoOperationReceipt::default()
            },
            ..OperationCounters::default()
        };
        Ok(Self(Arc::new(OperationState {
            limits,
            deadline,
            read_only,
            counters: Mutex::new(counters),
            _reservation: reservation,
        })))
    }

    pub fn receipt(&self) -> Result<DeviceIoOperationReceipt> {
        let state = self.0.counters.lock().map_err(|_| state_error())?;
        if state.invalid {
            return Err(state_error());
        }
        Ok(state.receipt)
    }

    /// Atomically closes admission after all tickets and permits have settled.
    /// Unlike `receipt`, the returned counters can no longer change.
    pub fn seal(&self) -> Result<DeviceIoOperationReceipt> {
        let mut state = self.0.counters.lock().map_err(|_| state_error())?;
        if state.invalid {
            return Err(state_error());
        }
        if state.outstanding != 0 {
            return Err(StableError::new(
                "IO_OPERATION_BUSY",
                "operation I/O still has unsettled admissions or permits",
            ));
        }
        state.sealed = true;
        Ok(state.receipt)
    }

    pub(super) fn deadline(&self) -> Deadline {
        self.0.deadline
    }

    pub(super) fn shares_account(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(super) fn check_available(&self) -> Result<()> {
        self.0.deadline.check().map_err(|_| deadline_error())?;
        let state = self.0.counters.lock().map_err(|_| state_error())?;
        if state.invalid {
            return Err(state_error());
        }
        if state.sealed {
            return Err(sealed_error());
        }
        Ok(())
    }

    pub(super) fn try_check_available(&self) -> Result<()> {
        self.0.deadline.check().map_err(|_| deadline_error())?;
        let state = self.0.counters.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                StableError::new("IO_OPERATION_BUSY", "operation I/O account is busy")
            }
            std::sync::TryLockError::Poisoned(_) => state_error(),
        })?;
        if state.invalid {
            return Err(state_error());
        }
        if state.sealed {
            return Err(sealed_error());
        }
        self.0.deadline.check().map_err(|_| deadline_error())
    }

    pub(super) fn require_write_allowed(&self) -> Result<()> {
        self.0.deadline.check().map_err(|_| deadline_error())?;
        if self.0.read_only {
            return Err(read_only_error());
        }
        let state = self.0.counters.lock().map_err(|_| state_error())?;
        if state.invalid {
            return Err(state_error());
        }
        if state.sealed {
            return Err(sealed_error());
        }
        Ok(())
    }

    pub(super) fn reserve(&self, request: IoRequest) -> Result<OperationTicket> {
        self.0.deadline.check().map_err(|_| deadline_error())?;
        if self.0.read_only
            && request.kind == IoRequestKind::Data
            && request.direction != IoDirection::Read
        {
            return Err(read_only_error());
        }
        let mut state = self.0.counters.lock().map_err(|_| state_error())?;
        if state.invalid {
            return Err(state_error());
        }
        if state.sealed {
            return Err(sealed_error());
        }
        let next_outstanding = state.outstanding.checked_add(1).ok_or_else(limit_error)?;
        let receipt = &mut state.receipt;
        match request.kind {
            IoRequestKind::Data => {
                let next = receipt
                    .admitted_data_bytes
                    .checked_add(request.bytes)
                    .filter(|&value| value <= self.0.limits.maximum_admitted_data_bytes)
                    .ok_or_else(limit_error)?;
                receipt.admitted_data_bytes = next;
            }
            IoRequestKind::Metadata => {
                let next = receipt
                    .metadata_operations
                    .checked_add(1)
                    .filter(|&value| value <= self.0.limits.maximum_metadata_operations)
                    .ok_or_else(limit_error)?;
                receipt.metadata_operations = next;
            }
        }
        state.outstanding = next_outstanding;
        Ok(OperationTicket {
            observer: self.clone(),
            request,
            committed: false,
        })
    }

    pub(super) fn record_finish(
        &self,
        kind: IoRequestKind,
        direction: IoDirection,
        actual_bytes: u64,
        outcome: IoOutcome,
    ) -> Result<()> {
        let mut state = self.0.counters.lock().map_err(|_| state_error())?;
        state.outstanding = state.outstanding.checked_sub(1).ok_or_else(state_error)?;
        let receipt = &mut state.receipt;
        if kind == IoRequestKind::Data {
            receipt.data_operations = receipt.data_operations.saturating_add(1);
            receipt.completed_data_bytes =
                receipt.completed_data_bytes.saturating_add(actual_bytes);
            let directional = match direction {
                IoDirection::Read => &mut receipt.completed_read_bytes,
                IoDirection::Write => &mut receipt.completed_write_bytes,
                IoDirection::Unclassified => &mut receipt.completed_unclassified_bytes,
            };
            *directional = directional.saturating_add(actual_bytes);
        }
        if outcome == IoOutcome::Failed {
            receipt.failed_operations = receipt.failed_operations.saturating_add(1);
        }
        Ok(())
    }

    pub(super) fn record_cancelled(&self) -> Result<()> {
        let mut state = self.0.counters.lock().map_err(|_| state_error())?;
        state.outstanding = state.outstanding.checked_sub(1).ok_or_else(state_error)?;
        state.receipt.cancelled_operations = state.receipt.cancelled_operations.saturating_add(1);
        Ok(())
    }
}

impl OperationTicket {
    pub(super) fn commit(mut self) -> DeviceIoOperationObserver {
        self.committed = true;
        self.observer.clone()
    }
}

impl Drop for OperationTicket {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let Ok(mut state) = self.observer.0.counters.lock() else {
            return;
        };
        match state.outstanding.checked_sub(1) {
            Some(value) => state.outstanding = value,
            None => {
                state.invalid = true;
                return;
            }
        }
        let receipt = &mut state.receipt;
        match self.request.kind {
            IoRequestKind::Data => {
                match receipt.admitted_data_bytes.checked_sub(self.request.bytes) {
                    Some(value) => receipt.admitted_data_bytes = value,
                    None => state.invalid = true,
                }
            }
            IoRequestKind::Metadata => match receipt.metadata_operations.checked_sub(1) {
                Some(value) => receipt.metadata_operations = value,
                None => state.invalid = true,
            },
        }
    }
}

fn limit_error() -> StableError {
    StableError {
        code: "IO_OPERATION_LIMIT".into(),
        message: "operation I/O admission exceeds its hard limit".into(),
        retryable: true,
    }
}

fn deadline_error() -> StableError {
    StableError {
        code: "IO_OPERATION_DEADLINE".into(),
        message: "operation I/O deadline expired".into(),
        retryable: true,
    }
}

fn read_only_error() -> StableError {
    StableError::new(
        "IO_OPERATION_READ_ONLY",
        "read-only operation rejects writes and unclassified data I/O",
    )
}

fn sealed_error() -> StableError {
    StableError::new("IO_OPERATION_SEALED", "operation I/O admission is sealed")
}

fn state_error() -> StableError {
    StableError::new(
        "IO_OPERATION_STATE",
        "operation I/O receipt lock is poisoned",
    )
}

#[cfg(test)]
mod tests {
    use std::{
        hint::black_box,
        thread,
        time::{Duration, Instant},
    };

    use crate::{DeviceIoGovernor, IoClass, IoGovernorConfig, WorkloadId};
    use cognivium_testkit::benchmark::{
        distribution, paired_change_ci95, report_from_env, write_report,
    };
    use serde_json::json;

    use super::*;

    fn limits() -> DeviceIoOperationLimits {
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 10,
            maximum_metadata_operations: 3,
        }
    }

    fn request(bytes: u64) -> IoRequest {
        IoRequest::new(IoClass::Maintenance, WorkloadId(7), bytes)
    }

    #[test]
    fn nonblocking_health_deadline_refuses_busy_sealed_invalid_and_poisoned_accounts() {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let deadline = Deadline::after(Duration::from_secs(30));
        let (bound, observer) = governor
            .observe_read_operation(&memory, limits(), deadline)
            .unwrap();
        let locked = observer.0.counters.lock().unwrap();
        assert_eq!(
            bound.try_operation_deadline(deadline).unwrap_err().code,
            "IO_OPERATION_BUSY"
        );
        drop(locked);
        assert_eq!(bound.try_operation_deadline(deadline).unwrap(), deadline);
        observer.seal().unwrap();
        assert_eq!(
            bound.try_operation_deadline(deadline).unwrap_err().code,
            "IO_OPERATION_SEALED"
        );
        observer.0.counters.lock().unwrap().invalid = true;
        assert_eq!(
            bound.try_operation_deadline(deadline).unwrap_err().code,
            "IO_OPERATION_STATE"
        );
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _locked = observer.0.counters.lock().unwrap();
            panic!("actual poisoned observer counter lock");
        }));
        assert!(poisoned.is_err());
        assert_eq!(
            bound.try_operation_deadline(deadline).unwrap_err().code,
            "IO_OPERATION_STATE"
        );
        drop(bound);
        drop(observer);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn nonblocking_health_deadline_preserves_scoped_deadlines_and_budget_without_io() {
        let memory = SharedMemoryBudget::new(2 * OPERATION_OBSERVER_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let foreign = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let original = Deadline::after(Duration::from_secs(10));
        let scope = governor
            .observe_scoped_read_operation(&memory, limits(), original)
            .unwrap();
        let before = memory.usage();
        scope
            .run(|| {
                assert_eq!(
                    governor.try_operation_deadline(Deadline::after(Duration::from_secs(30)))?,
                    original
                );
                let earlier = Deadline::after(Duration::from_secs(1));
                assert_eq!(governor.try_operation_deadline(earlier)?, earlier);
                assert_eq!(
                    foreign.try_operation_deadline(original).unwrap_err().code,
                    "IO_OPERATION_DOMAIN"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(
            scope.receipt().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        assert_eq!(memory.usage(), before);
        let (bound, _) = governor
            .observe_read_operation(
                &memory,
                limits(),
                Deadline::after(Duration::from_millis(10)),
            )
            .unwrap();
        thread::sleep(Duration::from_millis(20));
        assert_eq!(
            bound.try_operation_deadline(original).unwrap_err().code,
            "IO_OPERATION_DEADLINE"
        );
        assert_eq!(
            governor
                .try_operation_deadline(Deadline::after(Duration::ZERO))
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
    }

    #[test]
    fn observed_clones_share_hard_limits_without_charging_other_handles() {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let original = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let (observed, receipt) = original
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        assert!(original.shares_domain(&observed));
        assert_eq!(memory.usage().used, OPERATION_OBSERVER_MEMORY_BYTES);
        let clone = observed.clone();
        assert_eq!(
            observed
                .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(1)))
                .unwrap_err()
                .code,
            "IO_OPERATION_CONFIG"
        );
        clone
            .acquire_default(request(6))
            .unwrap()
            .finish(5, IoOutcome::Success)
            .unwrap();
        original
            .acquire_default(request(10))
            .unwrap()
            .finish(10, IoOutcome::Success)
            .unwrap();
        observed
            .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(7)))
            .unwrap()
            .finish(0, IoOutcome::Success)
            .unwrap();
        assert_eq!(
            observed.acquire_default(request(5)).unwrap_err().code,
            "IO_OPERATION_LIMIT"
        );
        observed
            .acquire_default(request(4))
            .unwrap()
            .finish(2, IoOutcome::Failed)
            .unwrap();
        drop(
            observed
                .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(7)))
                .unwrap(),
        );
        let result = receipt.receipt().unwrap();
        assert_eq!(result.admitted_data_bytes, 10);
        assert_eq!(result.completed_data_bytes, 7);
        assert_eq!(result.data_operations, 2);
        assert_eq!(result.metadata_operations, 2);
        assert_eq!(result.failed_operations, 1);
        assert_eq!(result.cancelled_operations, 1);
        drop(observed);
        drop(clone);
        drop(receipt);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn failed_device_admission_refunds_operation_limit_and_deadline_fails_before_io() {
        let config = IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 4,
            max_request_bytes: 4,
            default_wait_millis: 1,
            ..IoGovernorConfig::default()
        };
        let original = DeviceIoGovernor::new(config).unwrap();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let (observed, receipt) = original
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let held = original.acquire_default(request(4)).unwrap();
        assert_eq!(
            observed.acquire_default(request(4)).unwrap_err().code,
            "IO_ADMISSION_TIMEOUT"
        );
        assert_eq!(receipt.receipt().unwrap().admitted_data_bytes, 0);
        drop(held);
        observed
            .acquire_default(request(4))
            .unwrap()
            .finish(4, IoOutcome::Success)
            .unwrap();
        assert_eq!(receipt.receipt().unwrap().admitted_data_bytes, 4);
        drop(observed);
        drop(receipt);

        let (expired, expired_receipt) = original
            .observe_operation(
                &memory,
                limits(),
                Deadline::after(Duration::from_millis(10)),
            )
            .unwrap();
        thread::sleep(Duration::from_millis(20));
        assert_eq!(
            expired.acquire_default(request(1)).unwrap_err().code,
            "IO_OPERATION_DEADLINE"
        );
        assert_eq!(expired_receipt.receipt().unwrap().admitted_data_bytes, 0);
    }

    #[test]
    fn parent_reservation_and_invalid_limits_fail_before_observer_creation() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let too_small = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES - 1);
        assert!(
            governor
                .observe_operation(
                    &too_small,
                    limits(),
                    Deadline::after(Duration::from_secs(1))
                )
                .is_err()
        );
        assert_eq!(too_small.usage().used, 0);
        let enough = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        assert_eq!(
            governor
                .observe_operation(
                    &enough,
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 0,
                        maximum_metadata_operations: 1,
                    },
                    Deadline::after(Duration::from_secs(1)),
                )
                .unwrap_err()
                .code,
            "IO_OPERATION_CONFIG"
        );
        assert_eq!(enough.usage().used, 0);
    }

    #[test]
    fn bootstrap_metadata_is_adopted_atomically_and_remains_distinguishable() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let (observed, observer) = governor
            .observe_read_operation_with_bootstrap_metadata(
                &memory,
                limits(),
                Deadline::after(Duration::from_secs(1)),
                2,
            )
            .unwrap();
        let initial = observer.receipt().unwrap();
        assert_eq!(initial.metadata_operations, 2);
        assert_eq!(initial.bootstrap_metadata_operations, 2);
        observed
            .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(8)))
            .unwrap()
            .finish(0, IoOutcome::Success)
            .unwrap();
        assert_eq!(
            observed
                .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(8)))
                .unwrap_err()
                .code,
            "IO_OPERATION_LIMIT"
        );
        let terminal = observer.seal().unwrap();
        assert_eq!(terminal.metadata_operations, 3);
        assert_eq!(terminal.bootstrap_metadata_operations, 2);
        drop(observed);
        drop(observer);
        assert_eq!(memory.usage().used, 0);

        assert_eq!(
            governor
                .observe_operation_with_bootstrap_metadata(
                    &memory,
                    limits(),
                    Deadline::after(Duration::from_secs(1)),
                    4,
                )
                .unwrap_err()
                .code,
            "IO_OPERATION_LIMIT"
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn simultaneous_observed_handles_are_isolated() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(2 * OPERATION_OBSERVER_MEMORY_BYTES);
        let first = governor
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let second = governor
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let left = thread::spawn(move || {
            for _ in 0..3 {
                first
                    .0
                    .acquire_default(IoRequest::metadata(IoClass::Bulk, WorkloadId(1)))
                    .unwrap()
                    .finish(0, IoOutcome::Success)
                    .unwrap();
            }
            first.1.receipt().unwrap()
        });
        let right = thread::spawn(move || {
            second
                .0
                .acquire_default(request(9))
                .unwrap()
                .finish(8, IoOutcome::Success)
                .unwrap();
            second.1.receipt().unwrap()
        });
        let left = left.join().unwrap();
        let right = right.join().unwrap();
        assert_eq!(left.metadata_operations, 3);
        assert_eq!(left.admitted_data_bytes, 0);
        assert_eq!(right.metadata_operations, 0);
        assert_eq!(right.completed_data_bytes, 8);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn terminal_receipt_refuses_unsettled_permits_and_seals_all_clones() {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let (observed, observer) = governor
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let clone = observed.clone();
        let permit = observed.acquire_default(request(3)).unwrap();
        assert_eq!(observer.seal().unwrap_err().code, "IO_OPERATION_BUSY");
        assert_eq!(observer.receipt().unwrap().admitted_data_bytes, 3);
        permit.finish(2, IoOutcome::Success).unwrap();
        let cancelled = observed.acquire_default(request(1)).unwrap();
        assert_eq!(observer.seal().unwrap_err().code, "IO_OPERATION_BUSY");
        drop(cancelled);
        let terminal = observer.seal().unwrap();
        assert_eq!(terminal.admitted_data_bytes, 4);
        assert_eq!(terminal.completed_data_bytes, 2);
        assert_eq!(terminal.cancelled_operations, 1);
        assert_eq!(observer.seal().unwrap(), terminal);
        assert_eq!(
            clone.acquire_default(request(1)).unwrap_err().code,
            "IO_OPERATION_SEALED"
        );
        assert_eq!(observer.receipt().unwrap(), terminal);
    }

    #[test]
    fn queued_admission_prevents_terminal_seal_until_it_settles() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 4,
            max_request_bytes: 4,
            default_wait_millis: 3_000,
            ..IoGovernorConfig::default()
        })
        .unwrap();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let (observed, observer) = governor
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(5)))
            .unwrap();
        let held = governor.acquire_default(request(4)).unwrap();
        let worker = thread::spawn(move || {
            observed
                .acquire_default(request(3))
                .unwrap()
                .finish(3, IoOutcome::Success)
                .unwrap();
        });
        let started = Instant::now();
        while governor.snapshot().unwrap().classes[&IoClass::Maintenance].queued == 0 {
            assert!(started.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(observer.seal().unwrap_err().code, "IO_OPERATION_BUSY");
        drop(held);
        worker.join().unwrap();
        assert_eq!(observer.seal().unwrap().completed_data_bytes, 3);
    }

    #[test]
    fn directional_receipt_is_exact_and_readonly_gate_rejects_unknown_or_write() {
        let memory = SharedMemoryBudget::new(2 * OPERATION_OBSERVER_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let context = (IoClass::Maintenance, WorkloadId(7));
        let (mixed, mixed_observer) = governor
            .observe_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        for request in [
            IoRequest::read(context.0, context.1, 3),
            IoRequest::write(context.0, context.1, 2),
            IoRequest::new(context.0, context.1, 1),
        ] {
            mixed
                .acquire_default(request)
                .unwrap()
                .finish(request.bytes, IoOutcome::Success)
                .unwrap();
        }
        let mixed = mixed_observer.seal().unwrap();
        assert_eq!(mixed.completed_data_bytes, 6);
        assert_eq!(mixed.completed_read_bytes, 3);
        assert_eq!(mixed.completed_write_bytes, 2);
        assert_eq!(mixed.completed_unclassified_bytes, 1);

        let (readonly, observer) = governor
            .observe_read_operation(&memory, limits(), Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let admitted_before = governor.snapshot().unwrap().classes[&context.0].admitted_total;
        for request in [
            IoRequest::write(context.0, context.1, 1),
            IoRequest::new(context.0, context.1, 1),
        ] {
            assert_eq!(
                readonly.acquire_default(request).unwrap_err().code,
                "IO_OPERATION_READ_ONLY"
            );
        }
        assert_eq!(
            governor.snapshot().unwrap().classes[&context.0].admitted_total,
            admitted_before
        );
        readonly
            .acquire_default(IoRequest::read(context.0, context.1, 4))
            .unwrap()
            .finish(3, IoOutcome::Success)
            .unwrap();
        readonly
            .acquire_default(IoRequest::metadata(context.0, context.1))
            .unwrap()
            .finish(0, IoOutcome::Success)
            .unwrap();
        let final_receipt = observer.seal().unwrap();
        assert_eq!(final_receipt.admitted_data_bytes, 4);
        assert_eq!(final_receipt.completed_read_bytes, 3);
        assert_eq!(final_receipt.completed_write_bytes, 0);
        assert_eq!(final_receipt.completed_unclassified_bytes, 0);
        assert_eq!(final_receipt.metadata_operations, 1);
    }

    #[test]
    #[ignore = "requires COGNIVIUM_OPERATION_IO_BENCH_REPORT on persistent storage"]
    fn operation_observer_admission_cpu_ab() {
        const SAMPLES: usize = 30;
        const ITERATIONS: u64 = 20_000;
        let (report, mut environment) =
            report_from_env("COGNIVIUM_OPERATION_IO_BENCH_REPORT").unwrap();
        environment["storage_scope"] = json!(
            "report and build artifacts on persistent storage; timed loop admits CPU-only requests"
        );
        let mut unobserved = Vec::with_capacity(SAMPLES);
        let mut observed = Vec::with_capacity(SAMPLES);
        for sample in 0..SAMPLES {
            for arm in if sample % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let elapsed = admission_sample(
                    if arm {
                        AdmissionSampleMode::Observed
                    } else {
                        AdmissionSampleMode::Unobserved
                    },
                    ITERATIONS,
                );
                if arm {
                    observed.push(elapsed);
                } else {
                    unobserved.push(elapsed);
                }
            }
        }
        write_report(
            report,
            &json!({
                "schema": 1,
                "kind": "operation-scoped-device-io-admission-cpu-ab",
                "environment": environment,
                "iterations_per_sample": ITERATIONS,
                "samples": SAMPLES,
                "unobserved": distribution(&unobserved),
                "observed": distribution(&observed),
                "observed_relative_to_unobserved_ci95": paired_change_ci95(&unobserved, &observed),
                "scope": "CPU-only admission overhead; not a file read, HDD latency or full Engine proof",
            }),
        )
        .unwrap();
    }

    #[test]
    #[ignore = "requires COGNIVIUM_READONLY_IO_BENCH_REPORT on persistent storage"]
    fn readonly_operation_admission_cpu_ab() {
        const SAMPLES: usize = 30;
        const ITERATIONS: u64 = 20_000;
        let (report, mut environment) =
            report_from_env("COGNIVIUM_READONLY_IO_BENCH_REPORT").unwrap();
        environment["storage_scope"] = json!(
            "report and build artifacts on persistent storage; timed loop admits CPU-only reads"
        );
        let mut observed = Vec::with_capacity(SAMPLES);
        let mut readonly = Vec::with_capacity(SAMPLES);
        for sample in 0..SAMPLES {
            for arm in if sample % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let elapsed = admission_sample(
                    if arm {
                        AdmissionSampleMode::ReadOnly
                    } else {
                        AdmissionSampleMode::Observed
                    },
                    ITERATIONS,
                );
                if arm {
                    readonly.push(elapsed);
                } else {
                    observed.push(elapsed);
                }
            }
        }
        write_report(
            report,
            &json!({
                "schema": 1,
                "kind": "readonly-operation-device-io-admission-cpu-ab",
                "environment": environment,
                "iterations_per_sample": ITERATIONS,
                "samples": SAMPLES,
                "observed": distribution(&observed),
                "readonly": distribution(&readonly),
                "readonly_relative_to_observed_ci95": paired_change_ci95(&observed, &readonly),
                "scope": "CPU-only read admission overhead; not a file read, HDD latency or full Engine proof",
            }),
        )
        .unwrap();
    }

    #[derive(Clone, Copy)]
    enum AdmissionSampleMode {
        Unobserved,
        Observed,
        ReadOnly,
    }

    fn admission_sample(mode: AdmissionSampleMode, iterations: u64) -> u64 {
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: iterations,
            maximum_metadata_operations: 1,
        };
        let deadline = Deadline::after(Duration::from_secs(60));
        let (device, receipt) = match mode {
            AdmissionSampleMode::Unobserved => (base, None),
            AdmissionSampleMode::Observed => {
                let (device, receipt) = base.observe_operation(&memory, limits, deadline).unwrap();
                (device, Some(receipt))
            }
            AdmissionSampleMode::ReadOnly => {
                let (device, receipt) = base
                    .observe_read_operation(&memory, limits, deadline)
                    .unwrap();
                (device, Some(receipt))
            }
        };
        let start = Instant::now();
        for _ in 0..iterations {
            device
                .acquire_default(IoRequest::read(IoClass::Maintenance, WorkloadId(7), 1))
                .unwrap()
                .finish(1, IoOutcome::Success)
                .unwrap();
        }
        let elapsed = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if let Some(receipt) = receipt {
            assert_eq!(receipt.receipt().unwrap().completed_data_bytes, iterations);
        }
        black_box(device);
        elapsed
    }
}
