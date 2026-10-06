use std::array;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::Duration;

use cognivium_common::Deadline;

use super::counters::AtomicIoCounters;
use super::{CLASS_COUNT, IoClass, State, Waiter, WorkloadId};
use crate::IoGovernorConfig;

#[derive(Debug)]
pub(super) struct Scheduler {
    schedule_slot: usize,
    workloads: [BTreeMap<WorkloadId, WorkloadQueue>; CLASS_COUNT],
    last_workloads: [Option<WorkloadId>; CLASS_COUNT],
}

#[derive(Debug)]
struct WorkloadQueue {
    tickets: BTreeSet<u64>,
    head_deadline: Deadline,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self {
            schedule_slot: 0,
            workloads: array::from_fn(|_| BTreeMap::new()),
            last_workloads: [None; CLASS_COUNT],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Selection {
    pub ticket: u64,
    pub class: IoClass,
    pub workload: WorkloadId,
    pub deadline_promoted: bool,
}

impl Scheduler {
    pub fn enqueue(
        &mut self,
        class: IoClass,
        workload: WorkloadId,
        ticket: u64,
        deadline: Deadline,
    ) {
        match self.workloads[class.index()].entry(workload) {
            Entry::Occupied(mut occupied) => {
                occupied.get_mut().tickets.insert(ticket);
            }
            Entry::Vacant(vacant) => {
                vacant.insert(WorkloadQueue {
                    tickets: BTreeSet::from([ticket]),
                    head_deadline: deadline,
                });
            }
        }
    }

    pub fn remove(
        &mut self,
        class: IoClass,
        workload: WorkloadId,
        ticket: u64,
        waiters: &BTreeMap<u64, Waiter>,
    ) {
        let queues = &mut self.workloads[class.index()];
        let empty = queues.get_mut(&workload).is_some_and(|queue| {
            let was_head = queue.tickets.first() == Some(&ticket);
            queue.tickets.remove(&ticket);
            if was_head {
                refresh_head_deadline(queue, waiters);
            }
            queue.tickets.is_empty()
        });
        if empty {
            queues.remove(&workload);
        }
    }

    pub fn select(
        &mut self,
        waiters: &mut BTreeMap<u64, Waiter>,
        config: &IoGovernorConfig,
        counters: &AtomicIoCounters,
    ) -> Option<Selection> {
        let weights = config.weights.values();
        let total = config.weights.total();
        for distance in 0..total {
            let slot = (self.schedule_slot + distance) % total;
            let class = class_for_slot(slot, weights);
            if let Some((ticket, workload, deadline_promoted)) = self.select_class(
                waiters,
                class,
                Duration::from_millis(config.deadline_slack_millis),
                counters,
            ) {
                self.schedule_slot = (slot + 1) % total;
                self.last_workloads[class.index()] = Some(workload);
                return Some(Selection {
                    ticket,
                    class,
                    workload,
                    deadline_promoted,
                });
            }
        }
        None
    }

    pub fn complete_admission(&mut self, selection: Selection, waiters: &BTreeMap<u64, Waiter>) {
        let queues = &mut self.workloads[selection.class.index()];
        let empty = {
            let queue = queues
                .get_mut(&selection.workload)
                .expect("selected workload remains indexed");
            assert_eq!(
                queue.tickets.first(),
                Some(&selection.ticket),
                "selected ticket remains the workload head"
            );
            assert_eq!(
                queue.tickets.take(&selection.ticket),
                Some(selection.ticket),
                "selected ticket remains the workload head"
            );
            refresh_head_deadline(queue, waiters);
            queue.tickets.is_empty()
        };
        if empty {
            queues.remove(&selection.workload);
        }
    }

    pub fn clear(&mut self) {
        for workloads in &mut self.workloads {
            workloads.clear();
        }
        self.schedule_slot = 0;
        self.last_workloads = [None; CLASS_COUNT];
    }

    fn select_class(
        &mut self,
        waiters: &mut BTreeMap<u64, Waiter>,
        class: IoClass,
        slack: Duration,
        counters: &AtomicIoCounters,
    ) -> Option<(u64, WorkloadId, bool)> {
        let class_index = class.index();
        let earliest = loop {
            let earliest = self.workloads[class_index]
                .values()
                .map(|queue| queue.head_deadline)
                .min()?;
            if !earliest.remaining().is_zero() {
                break earliest;
            }
            prune_expired_heads(&mut self.workloads[class_index], waiters, counters);
        };
        let queues = &self.workloads[class_index];
        let last = self.last_workloads[class_index];
        let fair = rotated_candidate(queues, last, |_| true).expect("a valid workload head exists");
        let selected = rotated_candidate(queues, last, |deadline| {
            deadline.expires_within(earliest, slack)
        })
        .expect("the earliest workload head is eligible");
        Some((selected.0, selected.1, selected != fair))
    }

    #[cfg(test)]
    pub fn workload_count(&self, class: IoClass) -> usize {
        self.workloads[class.index()].len()
    }
}

fn prune_expired_heads(
    queues: &mut BTreeMap<WorkloadId, WorkloadQueue>,
    waiters: &mut BTreeMap<u64, Waiter>,
    counters: &AtomicIoCounters,
) {
    queues.retain(|_, queue| {
        while let Some(ticket) = queue.tickets.first().copied() {
            let expired_class = match waiters.get(&ticket) {
                None => {
                    queue.tickets.pop_first();
                    continue;
                }
                Some(waiter) if waiter.admitted => {
                    queue.tickets.pop_first();
                    continue;
                }
                Some(waiter) if waiter.deadline.remaining().is_zero() => Some(waiter.request.class),
                Some(_) => None,
            };
            let Some(expired_class) = expired_class else {
                break;
            };
            waiters.remove(&ticket);
            queue.tickets.pop_first();
            counters.record_timeout(expired_class);
        }
        refresh_head_deadline(queue, waiters);
        !queue.tickets.is_empty()
    });
}

fn refresh_head_deadline(queue: &mut WorkloadQueue, waiters: &BTreeMap<u64, Waiter>) {
    if let Some(waiter) = queue.tickets.first().and_then(|ticket| waiters.get(ticket)) {
        queue.head_deadline = waiter.deadline;
    }
}

fn rotated_candidate<F>(
    queues: &BTreeMap<WorkloadId, WorkloadQueue>,
    last: Option<WorkloadId>,
    eligible: F,
) -> Option<(u64, WorkloadId)>
where
    F: Fn(Deadline) -> bool,
{
    let candidate = |(&workload, queue): (&WorkloadId, &WorkloadQueue)| {
        let ticket = *queue.tickets.first()?;
        eligible(queue.head_deadline).then_some((ticket, workload))
    };
    match last {
        Some(last) => queues
            .range((Excluded(last), Unbounded))
            .find_map(&candidate)
            .or_else(|| {
                queues
                    .range((Unbounded, Included(last)))
                    .find_map(candidate)
            }),
        None => queues.iter().find_map(candidate),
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

pub(super) fn select_waiter(
    state: &mut State,
    config: &IoGovernorConfig,
    counters: &AtomicIoCounters,
) -> Option<Selection> {
    state.scheduler.select(&mut state.waiters, config, counters)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::IoRequest;

    fn waiter(class: IoClass, workload: u64, deadline: Deadline) -> Waiter {
        Waiter {
            request: IoRequest::new(class, WorkloadId(workload), 1),
            queued_at: Instant::now(),
            deadline,
            admitted: false,
        }
    }

    fn enqueue(
        scheduler: &mut Scheduler,
        waiters: &mut BTreeMap<u64, Waiter>,
        ticket: u64,
        class: IoClass,
        workload: u64,
        deadline: Deadline,
    ) {
        waiters.insert(ticket, waiter(class, workload, deadline));
        scheduler.enqueue(class, WorkloadId(workload), ticket, deadline);
    }

    #[test]
    fn deep_single_workload_has_one_indexed_head_domain() {
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        let deadline = Deadline::after(Duration::from_secs(10));
        for ticket in 0..100_000 {
            enqueue(
                &mut scheduler,
                &mut waiters,
                ticket,
                IoClass::Interactive,
                7,
                deadline,
            );
        }
        assert_eq!(scheduler.workload_count(IoClass::Interactive), 1);
        let selection = scheduler
            .select(
                &mut waiters,
                &IoGovernorConfig::default(),
                &AtomicIoCounters::default(),
            )
            .unwrap();
        assert_eq!(selection.ticket, 0);
    }

    #[test]
    fn urgent_head_is_promoted_but_slack_preserves_workload_rotation() {
        let counters = AtomicIoCounters::default();
        let mut strict = IoGovernorConfig {
            deadline_slack_millis: 0,
            ..IoGovernorConfig::default()
        };
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        enqueue(
            &mut scheduler,
            &mut waiters,
            0,
            IoClass::Interactive,
            1,
            Deadline::after(Duration::from_secs(10)),
        );
        enqueue(
            &mut scheduler,
            &mut waiters,
            1,
            IoClass::Interactive,
            2,
            Deadline::after(Duration::from_secs(1)),
        );
        let promoted = scheduler.select(&mut waiters, &strict, &counters).unwrap();
        assert_eq!(promoted.ticket, 1);
        assert!(promoted.deadline_promoted);

        strict.deadline_slack_millis = 60_000;
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        enqueue(
            &mut scheduler,
            &mut waiters,
            0,
            IoClass::Interactive,
            1,
            Deadline::after(Duration::from_secs(10)),
        );
        enqueue(
            &mut scheduler,
            &mut waiters,
            1,
            IoClass::Interactive,
            2,
            Deadline::after(Duration::from_secs(1)),
        );
        let fair = scheduler.select(&mut waiters, &strict, &counters).unwrap();
        assert_eq!(fair.ticket, 0);
        assert!(!fair.deadline_promoted);
    }

    #[test]
    fn shorter_deadline_cannot_overtake_its_workload_head() {
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        enqueue(
            &mut scheduler,
            &mut waiters,
            0,
            IoClass::Interactive,
            9,
            Deadline::after(Duration::from_secs(10)),
        );
        enqueue(
            &mut scheduler,
            &mut waiters,
            1,
            IoClass::Interactive,
            9,
            Deadline::after(Duration::from_secs(1)),
        );
        let selected = scheduler
            .select(
                &mut waiters,
                &IoGovernorConfig {
                    deadline_slack_millis: 0,
                    ..IoGovernorConfig::default()
                },
                &AtomicIoCounters::default(),
            )
            .unwrap();
        assert_eq!(selected.ticket, 0);
    }

    #[test]
    fn middle_ticket_removal_preserves_the_workload_head() {
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        let deadline = Deadline::after(Duration::from_secs(10));
        for ticket in 0..3 {
            enqueue(
                &mut scheduler,
                &mut waiters,
                ticket,
                IoClass::Interactive,
                4,
                deadline,
            );
        }
        waiters.remove(&1);
        scheduler.remove(IoClass::Interactive, WorkloadId(4), 1, &waiters);
        let config = IoGovernorConfig::default();
        let counters = AtomicIoCounters::default();
        let first = scheduler.select(&mut waiters, &config, &counters).unwrap();
        assert_eq!(first.ticket, 0);
        scheduler.complete_admission(first, &waiters);
        waiters.get_mut(&0).unwrap().admitted = true;
        let next = scheduler.select(&mut waiters, &config, &counters).unwrap();
        assert_eq!(next.ticket, 2);
    }

    #[test]
    fn unbounded_heads_rotate_fifo_after_any_finite_head() {
        for include_finite in [false, true] {
            let mut scheduler = Scheduler::default();
            let mut waiters = BTreeMap::new();
            let counters = AtomicIoCounters::default();
            let config = IoGovernorConfig::default();
            for (ticket, workload) in [(0, 1), (1, 1), (2, 2)] {
                enqueue(
                    &mut scheduler,
                    &mut waiters,
                    ticket,
                    IoClass::Interactive,
                    workload,
                    Deadline::unbounded(),
                );
            }
            if include_finite {
                enqueue(
                    &mut scheduler,
                    &mut waiters,
                    3,
                    IoClass::Interactive,
                    3,
                    Deadline::after(Duration::from_secs(1)),
                );
                let selected = scheduler.select(&mut waiters, &config, &counters).unwrap();
                assert_eq!(selected.ticket, 3);
                assert!(selected.deadline_promoted);
                waiters.get_mut(&3).unwrap().admitted = true;
                scheduler.complete_admission(selected, &waiters);
            }
            for ticket in [0, 2, 1] {
                let selected = scheduler.select(&mut waiters, &config, &counters).unwrap();
                assert_eq!(selected.ticket, ticket);
                assert!(!selected.deadline_promoted);
                waiters.get_mut(&ticket).unwrap().admitted = true;
                scheduler.complete_admission(selected, &waiters);
            }
            assert!(scheduler.select(&mut waiters, &config, &counters).is_none());
            assert_eq!(scheduler.workload_count(IoClass::Interactive), 0);
        }
    }

    #[test]
    fn expired_heads_are_removed_and_counted_once() {
        let mut scheduler = Scheduler::default();
        let mut waiters = BTreeMap::new();
        let counters = AtomicIoCounters::default();
        assert!(counters.begin_queue(IoClass::Interactive, 2));
        assert!(counters.begin_queue(IoClass::Interactive, 2));
        enqueue(
            &mut scheduler,
            &mut waiters,
            0,
            IoClass::Interactive,
            1,
            Deadline::after(Duration::ZERO),
        );
        enqueue(
            &mut scheduler,
            &mut waiters,
            1,
            IoClass::Interactive,
            2,
            Deadline::after(Duration::from_secs(1)),
        );
        let selected = scheduler
            .select(&mut waiters, &IoGovernorConfig::default(), &counters)
            .unwrap();
        assert_eq!(selected.ticket, 1);
        let snapshot = counters.class_snapshot(IoClass::Interactive);
        assert_eq!(snapshot.timed_out_total, 1);
        assert_eq!(snapshot.queued, 1);
    }
}

#[cfg(test)]
mod bench;
