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
mod scoped_operation;
mod source_operation;
use operation::OperationTicket;
pub use operation::{
    DeviceIoOperationLimits, DeviceIoOperationObserver, DeviceIoOperationReceipt,
    OPERATION_OBSERVER_MEMORY_BYTES,
};
pub use scoped_operation::DeviceIoScopedOperation;
mod scheduler;
use scheduler::{Scheduler, select_waiter};
mod snapshot;
pub use snapshot::DeviceIoSnapshotObserver;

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
    /// Device admission expiry, including requests that never queued and
    /// reservations cancelled before permit delivery. The latter also count
    /// as cancellations; these totals are not disjoint request populations.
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
pub struct DeviceIoGovernor(
    Arc<Inner>,
    Option<DeviceIoOperationObserver>,
    Option<Deadline>,
);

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
        Ok((
            Self(self.0.clone(), Some(observer.clone()), self.2),
            observer,
        ))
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
        Ok((
            Self(self.0.clone(), Some(observer.clone()), self.2),
            observer,
        ))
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
        Ok((
            Self(self.0.clone(), Some(observer.clone()), self.2),
            observer,
        ))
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
        Ok((
            Self(self.0.clone(), Some(observer.clone()), self.2),
            observer,
        ))
    }

    pub fn config(&self) -> &IoGovernorConfig {
        &self.0.config
    }

    /// Retains the exact current write-capable operation account when an
    /// acquired owner escapes its synchronous scope or moves to another thread.
    /// This creates no scope, scheduler, capacity domain or fresh budget.
    pub fn capture_write_operation(&self) -> Result<Self> {
        self.check_operation_available()?;
        let observer = scoped_operation::resolve(self)?;
        if let Some(observer) = &observer {
            observer.require_write_allowed()?;
        }
        Ok(Self(
            self.0.clone(),
            observer,
            scoped_operation::deadline(self)?,
        ))
    }

    /// Strict capture for bounded work that must debit an original account.
    /// Unlike maintenance capture, an unobserved handle is insufficient.
    pub fn capture_required_write_operation(&self) -> Result<Self> {
        let captured = self.capture_write_operation()?;
        if captured.1.is_none() {
            return Err(StableError::new(
                "IO_OPERATION_REQUIRED",
                "an original I/O account is required",
            ));
        }
        Ok(captured)
    }

    /// Retains the exact current read or write operation account.
    ///
    /// This is for read-capable owners that escape a synchronous scope. It
    /// never creates a scope or upgrades a read-only account to write access.
    pub fn capture_required_operation(&self) -> Result<Self> {
        self.check_operation_available()?;
        let observer = scoped_operation::resolve(self)?;
        let Some(observer) = observer else {
            return Err(StableError::new(
                "IO_OPERATION_REQUIRED",
                "an original I/O account is required",
            ));
        };
        observer.check_available()?;
        Ok(Self(
            self.0.clone(),
            Some(observer),
            scoped_operation::deadline(self)?,
        ))
    }

    /// Intersects a caller's single absolute deadline with the actual current
    /// read or write operation, without creating or renewing any account.
    pub fn operation_deadline(&self, requested: Deadline) -> Result<Deadline> {
        let requested =
            scoped_operation::deadline(self)?.map_or(requested, |deadline| deadline.min(requested));
        let observer = scoped_operation::resolve(self)?;
        let deadline = if let Some(observer) = observer {
            observer.check_available()?;
            requested.min(observer.deadline())
        } else {
            requested
        };
        deadline.check()?;
        Ok(deadline)
    }

    /// For immediate memory-only health checks: refuses a busy original
    /// operation account instead of waiting for its counter lock. It neither
    /// admits I/O nor creates/refills an observer or extends the original TTL.
    pub fn try_operation_deadline(&self, requested: Deadline) -> Result<Deadline> {
        let requested =
            scoped_operation::deadline(self)?.map_or(requested, |deadline| deadline.min(requested));
        let observer = scoped_operation::resolve(self)?;
        let deadline = if let Some(observer) = observer {
            observer.try_check_available()?;
            requested.min(observer.deadline())
        } else {
            requested
        };
        deadline.check()?;
        Ok(deadline)
    }

    /// Intersects a caller's single absolute deadline with the actual current
    /// write operation. Does not create an observer or refill its allowances.
    pub fn write_operation_deadline(&self, requested: Deadline) -> Result<Deadline> {
        let requested =
            scoped_operation::deadline(self)?.map_or(requested, |deadline| deadline.min(requested));
        let observer = scoped_operation::resolve(self)?;
        let deadline = if let Some(observer) = observer {
            observer.require_write_allowed()?;
            requested.min(observer.deadline())
        } else {
            requested
        };
        deadline.check()?;
        Ok(deadline)
    }

    /// Check the current operation domain, account state and earliest deadline.
    /// An unobserved operation is valid. Scheduling and capacity admission stay
    /// in `acquire`; this check preserves the original account and allowance.
    pub fn check_operation_available(&self) -> Result<()> {
        if let Some(deadline) = scoped_operation::deadline(self)? {
            deadline.check().map_err(|_| admission_timeout())?;
        }
        scoped_operation::resolve(self)?
            .as_ref()
            .map(DeviceIoOperationObserver::check_available)
            .transpose()?;
        Ok(())
    }

    pub(crate) fn require_write_allowed(&self) -> Result<()> {
        self.check_operation_available()?;
        scoped_operation::resolve(self)?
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

    /// Lifetime owners must not replace an explicitly captured account. Base
    /// handles continue to resolve the caller's valid synchronous TLS window.
    pub(crate) fn shares_operation_binding(&self, other: &Self) -> bool {
        match (&self.1, &other.1) {
            (None, None) => true,
            (Some(left), Some(right)) => left.shares_account(right),
            _ => false,
        }
    }

    /// Applies the configured absolute admission deadline from this call,
    /// including uncontended admission. This is not an I/O service-time SLA.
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
        let observer = scoped_operation::resolve(self)?;
        let mut operation_ticket = observer
            .as_ref()
            .map(|observer| observer.reserve(request))
            .transpose()?;
        let deadline =
            scoped_operation::deadline(self)?.map_or(deadline, |bound| deadline.min(bound));
        let deadline = observer
            .as_ref()
            .map_or(deadline, |observer| deadline.min(observer.deadline()));
        deadline.check().map_err(|_| {
            self.0.counters.record_admission_timeout(request.class);
            admission_timeout()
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
                return self.finish_admission(request, deadline, operation_ticket.take());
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
                return self.finish_admission(waiter.request, deadline, operation_ticket.take());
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

    // Both paths have already admitted the request and own no queue slot.
    // Preserve the final deadline check and the original cancellation/RAII
    // protocol; a late reservation never becomes an executable I/O permit.
    #[inline]
    fn finish_admission(
        &self,
        request: IoRequest,
        deadline: Deadline,
        operation_ticket: Option<OperationTicket>,
    ) -> Result<IoPermit> {
        if deadline.check().is_err() {
            self.0.counters.record_admission_timeout(request.class);
            self.release(request.class, request.bytes, None);
            return Err(admission_timeout());
        }
        Ok(self.permit(request, operation_ticket))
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
        let mut governor = self.clone();
        if let Some(ticket) = ticket {
            governor.1 = Some(ticket.commit());
        }
        IoPermit {
            governor,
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
mod tests;
#[cfg(test)]
mod timeout_tests;
