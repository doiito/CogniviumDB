use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Result, StableError};
use serde::{Deserialize, Serialize};

use crate::IoGovernorConfig;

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
pub struct IoRequest {
    pub class: IoClass,
    pub workload: WorkloadId,
    pub bytes: u64,
}

impl IoRequest {
    pub const fn new(class: IoClass, workload: WorkloadId, bytes: u64) -> Self {
        Self {
            class,
            workload,
            bytes,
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
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct DeviceIoSnapshot {
    pub device_label: String,
    pub inflight_operations: usize,
    pub inflight_bytes: u64,
    pub peak_inflight_operations: usize,
    pub peak_inflight_bytes: u64,
    pub max_inflight_operations: usize,
    pub max_inflight_bytes: u64,
    pub max_request_bytes: u64,
    pub max_queued_operations: usize,
    pub classes: BTreeMap<IoClass, IoClassSnapshot>,
}

#[derive(Debug, Clone)]
pub struct DeviceIoGovernor(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    config: IoGovernorConfig,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Debug)]
struct Waiter {
    request: IoRequest,
    queued_at: Instant,
    deadline: Deadline,
    admitted: bool,
}

#[derive(Debug, Default)]
struct ClassState {
    snapshot: IoClassSnapshot,
    last_workload: Option<WorkloadId>,
}

#[derive(Debug)]
struct State {
    next_ticket: u64,
    schedule_slot: usize,
    waiters: BTreeMap<u64, Waiter>,
    inflight_operations: usize,
    inflight_bytes: u64,
    peak_inflight_operations: usize,
    peak_inflight_bytes: u64,
    classes: [ClassState; CLASS_COUNT],
}

impl Default for State {
    fn default() -> Self {
        Self {
            next_ticket: 0,
            schedule_slot: 0,
            waiters: BTreeMap::new(),
            inflight_operations: 0,
            inflight_bytes: 0,
            peak_inflight_operations: 0,
            peak_inflight_bytes: 0,
            classes: std::array::from_fn(|_| ClassState::default()),
        }
    }
}

#[derive(Debug)]
pub struct IoPermit {
    governor: DeviceIoGovernor,
    class: IoClass,
    reserved_bytes: u64,
    admitted_at: Instant,
    active: bool,
}

impl DeviceIoGovernor {
    pub fn new(config: IoGovernorConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self(Arc::new(Inner {
            config,
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
        })))
    }

    pub fn config(&self) -> &IoGovernorConfig {
        &self.0.config
    }

    pub fn acquire_default(&self, request: IoRequest) -> Result<IoPermit> {
        self.acquire(
            request,
            Deadline::after(Duration::from_millis(self.0.config.default_wait_millis)),
        )
    }

    pub fn acquire(&self, request: IoRequest, deadline: Deadline) -> Result<IoPermit> {
        let mut state = self.lock()?;
        if request.bytes == 0 || request.bytes > self.0.config.max_request_bytes {
            state.classes[request.class.index()]
                .snapshot
                .oversized_rejected_total = state.classes[request.class.index()]
                .snapshot
                .oversized_rejected_total
                .saturating_add(1);
            return Err(retryable(
                "IO_REQUEST_LIMIT",
                "I/O request is empty or exceeds the configured device request limit",
            ));
        }
        deadline.check().map_err(|_| {
            retryable(
                "IO_ADMISSION_TIMEOUT",
                "device I/O admission deadline expired",
            )
        })?;
        if state.waiters.is_empty() && has_capacity(&state, &self.0.config, request.bytes) {
            admit(&mut state, request.class, request.bytes, 0);
            return Ok(IoPermit {
                governor: self.clone(),
                class: request.class,
                reserved_bytes: request.bytes,
                admitted_at: Instant::now(),
                active: true,
            });
        }
        if state.waiters.len() >= self.0.config.max_queued_operations {
            state.classes[request.class.index()]
                .snapshot
                .queue_rejected_total = state.classes[request.class.index()]
                .snapshot
                .queue_rejected_total
                .saturating_add(1);
            return Err(retryable(
                "IO_QUEUE_FULL",
                "device I/O admission queue is full",
            ));
        }
        if state.next_ticket == u64::MAX {
            if state.waiters.is_empty() && state.inflight_operations == 0 {
                state.next_ticket = 0;
            } else {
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
        state.classes[request.class.index()].snapshot.queued += 1;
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
                return Ok(IoPermit {
                    governor: self.clone(),
                    class: waiter.request.class,
                    reserved_bytes: waiter.request.bytes,
                    admitted_at: Instant::now(),
                    active: true,
                });
            }
            let remaining = deadline.remaining();
            if remaining.is_zero() {
                self.remove_timeout(&mut state, ticket, request.class);
                self.schedule(&mut state);
                self.0.changed.notify_all();
                return Err(retryable(
                    "IO_ADMISSION_TIMEOUT",
                    "device I/O admission deadline expired",
                ));
            }
            let (next, timed) = self
                .0
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| lock_error())?;
            state = next;
            if timed.timed_out()
                && !state
                    .waiters
                    .get(&ticket)
                    .is_some_and(|waiter| waiter.admitted)
            {
                self.remove_timeout(&mut state, ticket, request.class);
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
        let state = self.lock()?;
        let classes = IoClass::ALL
            .into_iter()
            .map(|class| (class, state.classes[class.index()].snapshot.clone()))
            .collect();
        Ok(DeviceIoSnapshot {
            device_label: self.0.config.device_label.clone(),
            inflight_operations: state.inflight_operations,
            inflight_bytes: state.inflight_bytes,
            peak_inflight_operations: state.peak_inflight_operations,
            peak_inflight_bytes: state.peak_inflight_bytes,
            max_inflight_operations: self.0.config.max_inflight_operations,
            max_inflight_bytes: self.0.config.max_inflight_bytes,
            max_request_bytes: self.0.config.max_request_bytes,
            max_queued_operations: self.0.config.max_queued_operations,
            classes,
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.0.state.lock().map_err(|_| lock_error())
    }

    fn remove_timeout(&self, state: &mut State, ticket: u64, class: IoClass) {
        if state.waiters.remove(&ticket).is_some() {
            let snapshot = &mut state.classes[class.index()].snapshot;
            snapshot.queued = snapshot.queued.saturating_sub(1);
            snapshot.timed_out_total = snapshot.timed_out_total.saturating_add(1);
        }
    }

    fn schedule(&self, state: &mut State) {
        expire_waiters(state);
        let mut changed = false;
        while state.inflight_operations < self.0.config.max_inflight_operations {
            let available_bytes = self
                .0
                .config
                .max_inflight_bytes
                .saturating_sub(state.inflight_bytes);
            let Some(ticket) = select_waiter(state, &self.0.config, available_bytes) else {
                break;
            };
            let (class, bytes, waited) = {
                let waiter = state
                    .waiters
                    .get_mut(&ticket)
                    .expect("selected waiter remains registered");
                waiter.admitted = true;
                (
                    waiter.request.class,
                    waiter.request.bytes,
                    elapsed_micros(waiter.queued_at.elapsed()),
                )
            };
            admit(state, class, bytes, waited);
            changed = true;
        }
        if changed {
            self.0.changed.notify_all();
        }
    }

    fn release(&self, class: IoClass, bytes: u64, completion: Option<(u64, IoOutcome, u64)>) {
        let Ok(mut state) = self.0.state.lock() else {
            return;
        };
        state.inflight_operations = state.inflight_operations.saturating_sub(1);
        state.inflight_bytes = state.inflight_bytes.saturating_sub(bytes);
        let snapshot = &mut state.classes[class.index()].snapshot;
        snapshot.inflight_operations = snapshot.inflight_operations.saturating_sub(1);
        snapshot.inflight_bytes = snapshot.inflight_bytes.saturating_sub(bytes);
        match completion {
            Some((actual_bytes, outcome, service_micros)) => {
                snapshot.completed_total = snapshot.completed_total.saturating_add(1);
                snapshot.completed_bytes_total = snapshot
                    .completed_bytes_total
                    .saturating_add(actual_bytes.min(bytes));
                snapshot.service_micros_total =
                    snapshot.service_micros_total.saturating_add(service_micros);
                if outcome == IoOutcome::Failed {
                    snapshot.failed_total = snapshot.failed_total.saturating_add(1);
                }
            }
            None => {
                snapshot.cancelled_total = snapshot.cancelled_total.saturating_add(1);
            }
        }
        self.schedule(&mut state);
        self.0.changed.notify_all();
    }
}

fn has_capacity(state: &State, config: &IoGovernorConfig, bytes: u64) -> bool {
    state.inflight_operations < config.max_inflight_operations
        && state
            .inflight_bytes
            .checked_add(bytes)
            .is_some_and(|total| total <= config.max_inflight_bytes)
}

fn admit(state: &mut State, class: IoClass, bytes: u64, waited_micros: u64) {
    state.inflight_operations += 1;
    state.inflight_bytes += bytes;
    state.peak_inflight_operations = state
        .peak_inflight_operations
        .max(state.inflight_operations);
    state.peak_inflight_bytes = state.peak_inflight_bytes.max(state.inflight_bytes);
    let snapshot = &mut state.classes[class.index()].snapshot;
    snapshot.queued = snapshot.queued.saturating_sub(1);
    snapshot.inflight_operations += 1;
    snapshot.inflight_bytes += bytes;
    snapshot.admitted_total = snapshot.admitted_total.saturating_add(1);
    snapshot.admitted_bytes_total = snapshot.admitted_bytes_total.saturating_add(bytes);
    snapshot.wait_micros_total = snapshot.wait_micros_total.saturating_add(waited_micros);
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
        Ok(())
    }
}

impl Drop for IoPermit {
    fn drop(&mut self) {
        if self.active {
            self.governor.release(self.class, self.reserved_bytes, None);
            self.active = false;
        }
    }
}

fn select_waiter(state: &mut State, config: &IoGovernorConfig, available: u64) -> Option<u64> {
    let weights = config.weights.values();
    let total = config.weights.total();
    for distance in 0..total {
        let slot = (state.schedule_slot + distance) % total;
        let class = class_for_slot(slot, weights);
        if let Some((ticket, workload)) = select_class_waiter(state, class, available) {
            state.schedule_slot = (slot + 1) % total;
            state.classes[class.index()].last_workload = Some(workload);
            return Some(ticket);
        }
    }
    None
}

fn expire_waiters(state: &mut State) {
    let expired = state
        .waiters
        .iter()
        .filter(|(_, waiter)| !waiter.admitted && waiter.deadline.remaining().is_zero())
        .map(|(&ticket, _)| ticket)
        .collect::<Vec<_>>();
    for ticket in expired {
        let Some(waiter) = state.waiters.remove(&ticket) else {
            continue;
        };
        let snapshot = &mut state.classes[waiter.request.class.index()].snapshot;
        snapshot.queued = snapshot.queued.saturating_sub(1);
        snapshot.timed_out_total = snapshot.timed_out_total.saturating_add(1);
    }
}

fn class_for_slot(mut slot: usize, weights: [u16; CLASS_COUNT]) -> IoClass {
    for class in IoClass::ALL {
        let width = usize::from(weights[class.index()]);
        if slot < width {
            return class;
        }
        slot -= width;
    }
    IoClass::Bulk
}

fn select_class_waiter(state: &State, class: IoClass, available: u64) -> Option<(u64, WorkloadId)> {
    let mut heads = BTreeMap::<WorkloadId, u64>::new();
    for (&ticket, waiter) in &state.waiters {
        if !waiter.admitted && waiter.request.class == class {
            heads.entry(waiter.request.workload).or_insert(ticket);
        }
    }
    let eligible = heads
        .into_iter()
        .filter(|(_, ticket)| {
            state
                .waiters
                .get(ticket)
                .is_some_and(|waiter| waiter.request.bytes <= available)
        })
        .collect::<BTreeMap<_, _>>();
    let last = state.classes[class.index()].last_workload;
    let selected = last
        .and_then(|last| {
            eligible
                .range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded))
                .next()
        })
        .or_else(|| eligible.first_key_value())?;
    Some((*selected.1, *selected.0))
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

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "device I/O governor lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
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
            state.waiters.insert(
                ticket as u64,
                Waiter {
                    request: item,
                    queued_at: now,
                    deadline: Deadline::after(Duration::from_secs(1)),
                    admitted: false,
                },
            );
        }
        assert_eq!(select_waiter(&mut state, &cfg, 1), Some(5));
        assert_eq!(select_waiter(&mut state, &cfg, 1), Some(2));
        state.waiters.get_mut(&2).unwrap().admitted = true;
        assert_eq!(select_waiter(&mut state, &cfg, 1), Some(3));
        state.waiters.get_mut(&3).unwrap().admitted = true;
        assert_eq!(select_waiter(&mut state, &cfg, 1), Some(4));
        assert_ne!(select_waiter(&mut state, &cfg, 1), Some(1));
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
