use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Result, SharedMemoryBudget, StableError};
use serde::{Deserialize, Serialize};

use crate::IoGovernorConfig;
use crate::capacity::DeviceCapacityGovernor;
use crate::{DeviceCapacityPermit, DeviceCapacitySnapshot};

mod counters;
use counters::AtomicIoCounters;
mod operation;
use operation::OperationTicket;
pub use operation::{
    DeviceIoOperationLimits, DeviceIoOperationObserver, DeviceIoOperationReceipt,
    OPERATION_OBSERVER_MEMORY_BYTES,
};
mod scheduler;
use scheduler::{Scheduler, select_waiter};

const CLASS_COUNT: usize = 4;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum IoClass {
    CommitRecovery,
    Interactive,
    Maintenance,
    Bulk,
}

impl IoClass {
    const ALL: [Self; CLASS_COUNT] = [
        Self::CommitRecovery,
        Self::Interactive,
        Self::Maintenance,
        Self::Bulk,
    ];

    const fn index(self) -> usize {
        match self {
            Self::CommitRecovery => 0,
            Self::Interactive => 1,
            Self::Maintenance => 2,
            Self::Bulk => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct WorkloadId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoRequestKind {
    Data,
    Metadata,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoDirection {
    Unclassified,
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoRequest {
    pub class: IoClass,
    pub workload: WorkloadId,
    pub bytes: u64,
    pub kind: IoRequestKind,
    pub direction: IoDirection,
}

impl IoRequest {
    pub const fn new(class: IoClass, workload: WorkloadId, bytes: u64) -> Self {
        Self {
            class,
            workload,
            bytes,
            kind: IoRequestKind::Data,
            direction: IoDirection::Unclassified,
        }
    }

    pub const fn read(class: IoClass, workload: WorkloadId, bytes: u64) -> Self {
        Self {
            class,
            workload,
            bytes,
            kind: IoRequestKind::Data,
            direction: IoDirection::Read,
        }
    }

    pub const fn write(class: IoClass, workload: WorkloadId, bytes: u64) -> Self {
        Self {
            class,
            workload,
            bytes,
            kind: IoRequestKind::Data,
            direction: IoDirection::Write,
        }
    }

    pub const fn metadata(class: IoClass, workload: WorkloadId) -> Self {
        Self {
            class,
            workload,
            bytes: 0,
            kind: IoRequestKind::Metadata,
            direction: IoDirection::Unclassified,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoOutcome {
    Success,
    Failed,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct IoClassSnapshot {
    pub queued: usize,
    pub inflight_operations: usize,
    pub inflight_bytes: u64,
    pub admitted_total: u64,
    pub data_admitted_total: u64,
    pub metadata_admitted_total: u64,
    pub completed_total: u64,
    pub failed_total: u64,
    pub cancelled_total: u64,
    pub timed_out_total: u64,
    pub queue_rejected_total: u64,
    pub oversized_rejected_total: u64,
    pub admitted_bytes_total: u64,
    pub completed_bytes_total: u64,
    pub wait_micros_total: u64,
    pub service_micros_total: u64,
    pub deadline_promoted_total: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct DeviceIoSnapshot {
    pub device_label: String,
    pub fenced: bool,
    pub inflight_operations: usize,
    pub inflight_bytes: u64,
    pub peak_inflight_operations: usize,
    pub peak_inflight_bytes: u64,
    pub max_inflight_operations: usize,
    pub max_inflight_bytes: u64,
    pub max_request_bytes: u64,
    pub max_queued_operations: usize,
    pub deadline_slack_millis: u64,
    pub capacity: DeviceCapacitySnapshot,
    pub classes: BTreeMap<IoClass, IoClassSnapshot>,
}

#[derive(Debug, Clone)]
pub struct DeviceIoGovernor(Arc<Inner>, Option<DeviceIoOperationObserver>);

#[derive(Debug)]
struct Inner {
    config: IoGovernorConfig,
    state: Mutex<State>,
    changed: Condvar,
    counters: AtomicIoCounters,
    capacity: DeviceCapacityGovernor,
}

#[derive(Debug)]
struct Waiter {
    request: IoRequest,
    queued_at: Instant,
    deadline: Deadline,
    admitted: bool,
}

#[derive(Debug, Default)]
struct State {
    next_ticket: u64,
    waiters: BTreeMap<u64, Waiter>,
    scheduler: Scheduler,
}

#[derive(Debug)]
pub struct IoPermit {
    governor: DeviceIoGovernor,
    class: IoClass,
    kind: IoRequestKind,
    direction: IoDirection,
    reserved_bytes: u64,
    admitted_at: Instant,
    active: bool,
}

impl DeviceIoGovernor {
    pub fn new(config: IoGovernorConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self(
            Arc::new(Inner {
                config,
                state: Mutex::new(State::default()),
                changed: Condvar::new(),
                counters: AtomicIoCounters::default(),
                capacity: DeviceCapacityGovernor::default(),
            }),
            None,
        ))
    }

    /// Shares this device's scheduling domain, but isolates one operation's
    /// cumulative I/O admission and completion counters under parent memory.
    pub fn observe_operation(
        &self,
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<(Self, DeviceIoOperationObserver)> {
        if self.1.is_some() {
            return Err(StableError::new(
                "IO_OPERATION_CONFIG",
                "an observed device handle cannot replace its active operation observer",
            ));
        }
        let observer = DeviceIoOperationObserver::new(parent_memory, limits, deadline, false, 0)?;
        Ok((Self(self.0.clone(), Some(observer.clone())), observer))
    }

    /// Starts an operation after bounded metadata work was required to resolve
    /// this device domain. Bootstrap work is included in the cumulative hard
    /// limit and receipt, while remaining explicitly distinguishable from
    /// requests that traversed the device scheduler.
    pub fn observe_operation_with_bootstrap_metadata(
        &self,
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
        bootstrap_metadata_operations: u64,
    ) -> Result<(Self, DeviceIoOperationObserver)> {
        if self.1.is_some() {
            return Err(StableError::new(
                "IO_OPERATION_CONFIG",
                "an observed device handle cannot replace its active operation observer",
            ));
        }
        let observer = DeviceIoOperationObserver::new(
            parent_memory,
            limits,
            deadline,
            false,
            bootstrap_metadata_operations,
        )?;
        Ok((Self(self.0.clone(), Some(observer.clone())), observer))
    }

    /// Fails before device admission if a data request is not explicitly a read.
    pub fn observe_read_operation(
        &self,
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<(Self, DeviceIoOperationObserver)> {
        if self.1.is_some() {
            return Err(StableError::new(
                "IO_OPERATION_CONFIG",
                "an observed device handle cannot replace its active operation observer",
            ));
        }
        let observer = DeviceIoOperationObserver::new(parent_memory, limits, deadline, true, 0)?;
        Ok((Self(self.0.clone(), Some(observer.clone())), observer))
    }

    /// Read-only counterpart of `observe_operation_with_bootstrap_metadata`.
    pub fn observe_read_operation_with_bootstrap_metadata(
        &self,
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
        bootstrap_metadata_operations: u64,
    ) -> Result<(Self, DeviceIoOperationObserver)> {
        if self.1.is_some() {
            return Err(StableError::new(
                "IO_OPERATION_CONFIG",
                "an observed device handle cannot replace its active operation observer",
            ));
        }
        let observer = DeviceIoOperationObserver::new(
            parent_memory,
            limits,
            deadline,
            true,
            bootstrap_metadata_operations,
        )?;
        Ok((Self(self.0.clone(), Some(observer.clone())), observer))
    }

    pub fn config(&self) -> &IoGovernorConfig {
        &self.0.config
    }

    pub(crate) fn require_write_allowed(&self) -> Result<()> {
        self.1
            .as_ref()
            .map(DeviceIoOperationObserver::require_write_allowed)
            .transpose()?;
        Ok(())
    }

    /// Returns whether both handles charge the exact same scheduling and
    /// capacity domain rather than merely carrying equivalent configuration.
    pub fn shares_domain(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn acquire_default(&self, request: IoRequest) -> Result<IoPermit> {
        self.acquire(
            request,
            Deadline::after(Duration::from_millis(self.0.config.default_wait_millis)),
        )
    }

    pub fn reserve_capacity(
        &self,
        available_bytes: u64,
        requested_bytes: u64,
        emergency_reserve_bytes: u64,
    ) -> Result<DeviceCapacityPermit> {
        self.0
            .capacity
            .reserve(available_bytes, requested_bytes, emergency_reserve_bytes)
    }

    pub fn acquire(&self, request: IoRequest, deadline: Deadline) -> Result<IoPermit> {
        if self.0.counters.is_fenced() {
            return Err(lock_error());
        }
        if (request.kind == IoRequestKind::Data && request.bytes == 0)
            || (request.kind == IoRequestKind::Metadata
                && (request.bytes != 0 || request.direction != IoDirection::Unclassified))
            || request.bytes > self.0.config.max_request_bytes
        {
            self.0.counters.record_oversized(request.class);
            return Err(retryable(
                "IO_REQUEST_LIMIT",
                "I/O request is empty or exceeds the configured device request limit",
            ));
        }
        let mut operation_ticket = self
            .1
            .as_ref()
            .map(|observer| observer.reserve(request))
            .transpose()?;
        let deadline = self
            .1
            .as_ref()
            .map_or(deadline, |observer| deadline.min(observer.deadline()));
        deadline.check().map_err(|_| {
            retryable(
                "IO_ADMISSION_TIMEOUT",
                "device I/O admission deadline expired",
            )
        })?;
        if self.0.counters.queued() == 0
            && self.0.counters.try_reserve(&self.0.config, request.bytes)
        {
            if self.0.counters.is_fenced() {
                self.0.counters.rollback_reservation(request.bytes);
                return Err(lock_error());
            }
            if self.0.counters.queued() == 0 {
                self.0
                    .counters
                    .record_admission(request.class, request.kind, request.bytes, 0);
                if deadline.check().is_err() {
                    self.release(request.class, request.bytes, None);
                    return Err(admission_timeout());
                }
                return Ok(self.permit(request, operation_ticket.take()));
            }
            self.0.counters.rollback_reservation(request.bytes);
        }
        if !self
            .0
            .counters
            .begin_queue(request.class, self.0.config.max_queued_operations)
        {
            return Err(retryable(
                "IO_QUEUE_FULL",
                "device I/O admission queue is full",
            ));
        }
        if self.0.counters.is_fenced() {
            self.0.counters.leave_queue(request.class);
            return Err(lock_error());
        }
        let mut state = match self.lock() {
            Ok(state) => state,
            Err(error) => {
                self.0.counters.leave_queue(request.class);
                return Err(error);
            }
        };
        if state.next_ticket == u64::MAX {
            if state.waiters.is_empty() && self.0.counters.inflight_operations() == 0 {
                state.next_ticket = 0;
                state.scheduler.clear();
            } else {
                self.0.counters.leave_queue(request.class);
                return Err(StableError::new(
                    "IO_TICKET_EXHAUSTED",
                    "device I/O admission ticket space is exhausted",
                ));
            }
        }
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        state.waiters.insert(
            ticket,
            Waiter {
                request,
                queued_at: Instant::now(),
                deadline,
                admitted: false,
            },
        );
        state
            .scheduler
            .enqueue(request.class, request.workload, ticket, deadline);
        self.schedule(&mut state);
        loop {
            if !state.waiters.contains_key(&ticket) {
                return Err(retryable(
                    "IO_ADMISSION_TIMEOUT",
                    "device I/O admission deadline expired",
                ));
            }
            if state
                .waiters
                .get(&ticket)
                .is_some_and(|waiter| waiter.admitted)
            {
                let waiter = state.waiters.remove(&ticket).ok_or_else(|| {
                    StableError::new("IO_GOVERNOR_STATE", "admitted I/O waiter disappeared")
                })?;
                drop(state);
                if deadline.check().is_err() {
                    self.release(waiter.request.class, waiter.request.bytes, None);
                    return Err(admission_timeout());
                }
                return Ok(self.permit(waiter.request, operation_ticket.take()));
            }
            let remaining = deadline.remaining();
            if remaining.is_zero() {
                self.remove_timeout(&mut state, ticket);
                self.schedule(&mut state);
                self.0.changed.notify_all();
                return Err(retryable(
                    "IO_ADMISSION_TIMEOUT",
                    "device I/O admission deadline expired",
                ));
            }
            let timed = match self.0.changed.wait_timeout(state, remaining) {
                Ok((next, timed)) => {
                    state = next;
                    timed
                }
                Err(poisoned) => {
                    self.0.counters.fence();
                    let (mut poisoned_state, _) = poisoned.into_inner();
                    self.abort_waiter(&mut poisoned_state, ticket);
                    return Err(lock_error());
                }
            };
            if timed.timed_out()
                && !state
                    .waiters
                    .get(&ticket)
                    .is_some_and(|waiter| waiter.admitted)
            {
                self.remove_timeout(&mut state, ticket);
                self.schedule(&mut state);
                self.0.changed.notify_all();
                return Err(retryable(
                    "IO_ADMISSION_TIMEOUT",
                    "device I/O admission deadline expired",
                ));
            }
        }
    }

    pub fn snapshot(&self) -> Result<DeviceIoSnapshot> {
        if self.0.state.is_poisoned() {
            self.0.counters.fence();
        }
        let global = self.0.counters.global_snapshot();
        let classes = IoClass::ALL
            .into_iter()
            .map(|class| (class, self.0.counters.class_snapshot(class)))
            .collect();
        Ok(DeviceIoSnapshot {
            device_label: self.0.config.device_label.clone(),
            fenced: global.fenced,
            inflight_operations: global.inflight_operations,
            inflight_bytes: global.inflight_bytes,
            peak_inflight_operations: global.peak_inflight_operations,
            peak_inflight_bytes: global.peak_inflight_bytes,
            max_inflight_operations: self.0.config.max_inflight_operations,
            max_inflight_bytes: self.0.config.max_inflight_bytes,
            max_request_bytes: self.0.config.max_request_bytes,
            max_queued_operations: self.0.config.max_queued_operations,
            deadline_slack_millis: self.0.config.deadline_slack_millis,
            capacity: self.0.capacity.snapshot()?,
            classes,
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.0.state.lock().map_err(|_| {
            self.0.counters.fence();
            lock_error()
        })
    }

    fn remove_timeout(&self, state: &mut State, ticket: u64) {
        if let Some(waiter) = state.waiters.remove(&ticket) {
            state.scheduler.remove(
                waiter.request.class,
                waiter.request.workload,
                ticket,
                &state.waiters,
            );
            self.0.counters.record_timeout(waiter.request.class);
        }
    }

    fn schedule(&self, state: &mut State) {
        let mut changed = false;
        while self
            .0
            .counters
            .has_operation_capacity(self.0.config.max_inflight_operations)
        {
            let Some(selection) = select_waiter(state, &self.0.config, &self.0.counters) else {
                break;
            };
            let ticket = selection.ticket;
            let (class, kind, bytes, waited) = {
                let waiter = state
                    .waiters
                    .get_mut(&ticket)
                    .expect("selected waiter remains registered");
                waiter.admitted = true;
                (
                    waiter.request.class,
                    waiter.request.kind,
                    waiter.request.bytes,
                    elapsed_micros(waiter.queued_at.elapsed()),
                )
            };
            if !self.0.counters.try_reserve(&self.0.config, bytes) {
                state
                    .waiters
                    .get_mut(&ticket)
                    .expect("selected waiter remains registered")
                    .admitted = false;
                break;
            }
            state
                .scheduler
                .complete_admission(selection, &state.waiters);
            self.0.counters.leave_queue(class);
            self.0.counters.record_admission(class, kind, bytes, waited);
            if selection.deadline_promoted {
                self.0.counters.record_deadline_promotion(class);
            }
            changed = true;
        }
        if changed {
            self.0.changed.notify_all();
        }
    }

    fn release(&self, class: IoClass, bytes: u64, completion: Option<(u64, IoOutcome, u64)>) {
        self.0.counters.complete(class, bytes, completion);
        if self.0.counters.queued() > 0
            && let Ok(mut state) = self.lock()
        {
            self.schedule(&mut state);
            self.0.changed.notify_all();
        }
    }

    fn permit(&self, request: IoRequest, ticket: Option<OperationTicket>) -> IoPermit {
        if let Some(ticket) = ticket {
            ticket.commit();
        }
        IoPermit {
            governor: self.clone(),
            class: request.class,
            kind: request.kind,
            direction: request.direction,
            reserved_bytes: request.bytes,
            admitted_at: Instant::now(),
            active: true,
        }
    }

    fn abort_waiter(&self, state: &mut State, ticket: u64) {
        let Some(waiter) = state.waiters.remove(&ticket) else {
            return;
        };
        state.scheduler.remove(
            waiter.request.class,
            waiter.request.workload,
            ticket,
            &state.waiters,
        );
        if waiter.admitted {
            self.0
                .counters
                .complete(waiter.request.class, waiter.request.bytes, None);
        } else {
            self.0.counters.record_cancelled_queue(waiter.request.class);
        }
    }
}

impl IoPermit {
    pub const fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes
    }

    pub fn finish(mut self, actual_bytes: u64, outcome: IoOutcome) -> Result<()> {
        if actual_bytes > self.reserved_bytes {
            return Err(StableError::new(
                "IO_ACCOUNTING_INVALID",
                "completed I/O bytes exceed the admitted reservation",
            ));
        }
        let service_micros = elapsed_micros(self.admitted_at.elapsed());
        self.governor.release(
            self.class,
            self.reserved_bytes,
            Some((actual_bytes, outcome, service_micros)),
        );
        self.active = false;
        if let Some(observer) = &self.governor.1 {
            observer.record_finish(self.kind, self.direction, actual_bytes, outcome)?;
        }
        Ok(())
    }
}

impl Drop for IoPermit {
    fn drop(&mut self) {
        if self.active {
            self.governor.release(self.class, self.reserved_bytes, None);
            self.active = false;
            if let Some(observer) = &self.governor.1 {
                let _ = observer.record_cancelled();
            }
        }
    }
}

fn elapsed_micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn retryable(code: &'static str, message: &'static str) -> StableError {
    StableError {
        code: code.into(),
        message: message.into(),
        retryable: true,
    }
}

fn admission_timeout() -> StableError {
    retryable(
        "IO_ADMISSION_TIMEOUT",
        "device I/O admission deadline expired",
    )
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "device I/O governor lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Barrier, mpsc};
    use std::thread;

    use super::*;

    fn config(operations: usize, bytes: u64) -> IoGovernorConfig {
        IoGovernorConfig {
            max_inflight_operations: operations,
            max_inflight_bytes: bytes,
            max_request_bytes: bytes / operations as u64,
            max_queued_operations: 64,
            default_wait_millis: 1_000,
            weights: crate::IoWeights {
                commit_recovery: 1,
                interactive: 1,
                maintenance: 1,
                bulk: 1,
            },
            ..IoGovernorConfig::default()
        }
    }

    fn request(class: IoClass, workload: u64, bytes: u64) -> IoRequest {
        IoRequest::new(class, WorkloadId(workload), bytes)
    }

    #[test]
    fn scheduling_domain_identity_distinguishes_clone_from_equal_config() {
        let first = DeviceIoGovernor::new(config(1, 100)).unwrap();
        let clone = first.clone();
        let independent = DeviceIoGovernor::new(config(1, 100)).unwrap();
        assert!(first.shares_domain(&clone));
        assert!(!first.shares_domain(&independent));
    }

    #[test]
    fn oversize_timeout_finish_and_cancel_are_accounted_without_leaks() {
        let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
        assert_eq!(
            governor
                .acquire_default(request(IoClass::Interactive, 1, 101))
                .unwrap_err()
                .code,
            "IO_REQUEST_LIMIT"
        );
        let held = governor
            .acquire_default(request(IoClass::Interactive, 1, 100))
            .unwrap();
        assert_eq!(
            governor
                .acquire(
                    request(IoClass::Maintenance, 2, 1),
                    Deadline::after(Duration::from_millis(1)),
                )
                .unwrap_err()
                .code,
            "IO_ADMISSION_TIMEOUT"
        );
        drop(held);
        let completed = governor
            .acquire_default(request(IoClass::Bulk, 3, 40))
            .unwrap();
        completed.finish(32, IoOutcome::Success).unwrap();
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert_eq!(snapshot.classes[&IoClass::Interactive].cancelled_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Maintenance].timed_out_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Bulk].completed_bytes_total, 32);
        assert_eq!(
            snapshot.classes[&IoClass::Interactive].oversized_rejected_total,
            1
        );
    }

    #[test]
    fn uncontended_admission_uses_no_ticket_and_queued_work_keeps_fifo() {
        let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
        let first = governor
            .acquire_default(request(IoClass::Interactive, 1, 100))
            .unwrap();
        {
            let state = governor.lock().unwrap();
            assert_eq!(state.next_ticket, 0);
            assert!(state.waiters.is_empty());
        }

        let (sender, receiver) = mpsc::channel();
        let queued = governor.clone();
        let thread = thread::spawn(move || {
            let permit = queued
                .acquire_default(request(IoClass::Maintenance, 2, 100))
                .unwrap();
            sender.send(()).unwrap();
            permit.finish(100, IoOutcome::Success).unwrap();
        });
        while governor.snapshot().unwrap().classes[&IoClass::Maintenance].queued == 0 {
            thread::yield_now();
        }
        {
            let state = governor.lock().unwrap();
            assert_eq!(state.next_ticket, 1);
            assert_eq!(state.waiters.len(), 1);
        }
        first.finish(100, IoOutcome::Success).unwrap();
        receiver.recv().unwrap();
        thread.join().unwrap();

        let final_permit = governor
            .acquire_default(request(IoClass::Bulk, 3, 20))
            .unwrap();
        {
            let state = governor.lock().unwrap();
            assert_eq!(state.next_ticket, 1);
            assert!(state.waiters.is_empty());
        }
        final_permit.finish(20, IoOutcome::Success).unwrap();
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.peak_inflight_operations, 1);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.classes[&IoClass::Interactive].completed_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Maintenance].completed_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Bulk].completed_total, 1);
    }

    #[test]
    fn queue_limit_rejects_and_poison_sticky_fences_the_fast_path() {
        let mut limits = config(1, 100);
        limits.max_queued_operations = 1;
        let governor = DeviceIoGovernor::new(limits).unwrap();
        let held = governor
            .acquire_default(request(IoClass::Interactive, 1, 100))
            .unwrap();
        let queued = governor.clone();
        let thread = thread::spawn(move || {
            queued
                .acquire_default(request(IoClass::Maintenance, 2, 100))
                .unwrap()
        });
        while governor.snapshot().unwrap().classes[&IoClass::Maintenance].queued == 0 {
            thread::yield_now();
        }
        assert_eq!(
            governor
                .acquire_default(request(IoClass::Bulk, 3, 10))
                .unwrap_err()
                .code,
            "IO_QUEUE_FULL"
        );
        held.finish(100, IoOutcome::Success).unwrap();
        thread
            .join()
            .unwrap()
            .finish(100, IoOutcome::Success)
            .unwrap();
        assert_eq!(
            governor.snapshot().unwrap().classes[&IoClass::Bulk].queue_rejected_total,
            1
        );

        let poisoned = governor.clone();
        let _ = catch_unwind(AssertUnwindSafe(move || {
            let _guard = poisoned.0.state.lock().unwrap();
            panic!("injected queue-state poison");
        }));
        let snapshot = governor.snapshot().unwrap();
        assert!(snapshot.fenced);
        assert_eq!(
            governor
                .acquire_default(request(IoClass::Interactive, 4, 10))
                .unwrap_err()
                .code,
            "LOCK_POISONED"
        );
    }

    #[test]
    fn scheduler_rotates_classes_and_workloads_without_overtaking_a_workload_head() {
        let cfg = config(1, 100);
        let mut state = State::default();
        let now = Instant::now();
        for (ticket, item) in [
            request(IoClass::Interactive, 1, 100),
            request(IoClass::Interactive, 1, 1),
            request(IoClass::Interactive, 2, 1),
            request(IoClass::Maintenance, 9, 1),
            request(IoClass::Bulk, 9, 1),
            request(IoClass::CommitRecovery, 9, 1),
        ]
        .into_iter()
        .enumerate()
        {
            let ticket = ticket as u64;
            let deadline = Deadline::after(Duration::from_secs(1));
            state
                .scheduler
                .enqueue(item.class, item.workload, ticket, deadline);
            state.waiters.insert(
                ticket,
                Waiter {
                    request: item,
                    queued_at: now,
                    deadline,
                    admitted: false,
                },
            );
        }
        for expected in [5, 0, 3, 4, 2] {
            let selected = select_waiter(&mut state, &cfg, &AtomicIoCounters::default()).unwrap();
            assert_eq!(selected.ticket, expected);
            state.waiters.get_mut(&expected).unwrap().admitted = true;
            state.scheduler.complete_admission(selected, &state.waiters);
        }
        assert_eq!(
            select_waiter(&mut state, &cfg, &AtomicIoCounters::default())
                .unwrap()
                .ticket,
            1
        );
    }

    #[test]
    fn queued_admission_promotes_an_urgent_workload_and_reports_it() {
        let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
        let held = governor
            .acquire_default(request(IoClass::Interactive, 99, 100))
            .unwrap();
        let (sender, receiver) = mpsc::channel();

        let ordinary_governor = governor.clone();
        let ordinary_sender = sender.clone();
        let ordinary = thread::spawn(move || {
            let permit = ordinary_governor
                .acquire(
                    request(IoClass::Interactive, 1, 100),
                    Deadline::after(Duration::from_secs(10)),
                )
                .unwrap();
            ordinary_sender.send(1).unwrap();
            permit.finish(100, IoOutcome::Success).unwrap();
        });
        while governor.snapshot().unwrap().classes[&IoClass::Interactive].queued != 1 {
            thread::yield_now();
        }

        let urgent_governor = governor.clone();
        let urgent_sender = sender.clone();
        let urgent = thread::spawn(move || {
            let permit = urgent_governor
                .acquire(
                    request(IoClass::Interactive, 2, 100),
                    Deadline::after(Duration::from_secs(2)),
                )
                .unwrap();
            urgent_sender.send(2).unwrap();
            permit.finish(100, IoOutcome::Success).unwrap();
        });
        while governor.snapshot().unwrap().classes[&IoClass::Interactive].queued != 2 {
            thread::yield_now();
        }

        held.finish(100, IoOutcome::Success).unwrap();
        assert_eq!(receiver.recv().unwrap(), 2);
        assert_eq!(receiver.recv().unwrap(), 1);
        ordinary.join().unwrap();
        urgent.join().unwrap();
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(
            snapshot.classes[&IoClass::Interactive].deadline_promoted_total,
            1
        );
        assert_eq!(snapshot.classes[&IoClass::Interactive].queued, 0);
        assert_eq!(snapshot.inflight_operations, 0);
    }

    #[test]
    fn concurrent_pressure_never_crosses_operation_or_byte_caps() {
        let governor = DeviceIoGovernor::new(config(3, 300)).unwrap();
        let barrier = Arc::new(Barrier::new(17));
        let (sender, receiver) = mpsc::channel();
        let mut threads = Vec::new();
        for index in 0..16u64 {
            let governor = governor.clone();
            let barrier = barrier.clone();
            let sender = sender.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                let class = IoClass::ALL[(index as usize) % CLASS_COUNT];
                let permit = governor
                    .acquire_default(request(class, index % 4, 100))
                    .unwrap();
                let snapshot = governor.snapshot().unwrap();
                assert!(snapshot.inflight_operations <= 3);
                assert!(snapshot.inflight_bytes <= 300);
                sender.send(class).unwrap();
                permit.finish(100, IoOutcome::Success).unwrap();
            }));
        }
        barrier.wait();
        drop(sender);
        let admitted = receiver.into_iter().collect::<BTreeSet<_>>();
        for handle in threads {
            handle.join().unwrap();
        }
        assert_eq!(admitted, IoClass::ALL.into_iter().collect());
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert!((1..=3).contains(&snapshot.peak_inflight_operations));
        assert!((100..=300).contains(&snapshot.peak_inflight_bytes));
        for class in IoClass::ALL {
            assert_eq!(snapshot.classes[&class].completed_total, 4);
        }
    }
}
