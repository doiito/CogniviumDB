//! Per-database commit gate contention. The uncontended path never reads a clock.
use super::*;
use std::sync::{MutexGuard, TryLockError};

/// Independent cumulative measurements since opening this database. A snapshot
/// during contention can observe counters at slightly different instants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CommitActivity {
    /// Bounded writes including observation batches.
    pub deadline_writes: CommitWait,
    /// Blocking commit users including publication and fixed-lease acquisition.
    pub commit: CommitWait,
    /// Consistency fences including bounded receipt readers.
    pub consistent_reads: CommitWait,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CommitWait {
    /// Contended lock attempts that finished waiting, including expired ones.
    pub waits: u64,
    pub wait_ns: u64,
    pub longest_ns: u64,
    pub timeouts: u64,
    /// Busy responses from callers that never queue.
    pub rejected: u64,
}

#[derive(Debug, Default)]
pub(in crate::engine) struct Activity {
    pub(super) deadline_writes: Counter,
    pub(super) commit: Counter,
    pub(in crate::engine) consistent_reads: Counter,
}

#[derive(Debug, Default)]
pub(in crate::engine) struct Counter {
    waits: AtomicU64,
    wait_ns: AtomicU64,
    longest_ns: AtomicU64,
    timeouts: AtomicU64,
    rejected: AtomicU64,
}

fn add(value: &AtomicU64, delta: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(delta))
    });
}

impl Counter {
    fn finished(&self, start: Instant, expired: bool) {
        let ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        add(&self.waits, 1);
        add(&self.wait_ns, ns);
        self.longest_ns.fetch_max(ns, Ordering::Relaxed);
        if expired {
            add(&self.timeouts, 1);
        }
    }

    pub(super) fn rejected(&self) {
        add(&self.rejected, 1);
    }

    pub(super) fn blocking<'a>(&self, lock: &'a Mutex<()>) -> Result<MutexGuard<'a, ()>> {
        match lock.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::Poisoned(error)) => Err(lock_error(error)),
            Err(TryLockError::WouldBlock) => {
                let start = Instant::now();
                let result = lock.lock().map_err(lock_error);
                self.finished(start, false);
                result
            }
        }
    }

    pub(in crate::engine) fn before<'a>(
        &self,
        lock: &'a Mutex<()>,
        deadline: Deadline,
    ) -> Result<MutexGuard<'a, ()>> {
        let mut start = None;
        let result = ingest_receipts::mutex_before_observed(lock, deadline, || {
            start.get_or_insert_with(Instant::now);
        });
        if let Some(start) = start {
            self.finished(start, matches!(result, Err(Error::DeadlineExceeded)));
        }
        result
    }

    fn read(&self) -> CommitWait {
        CommitWait {
            waits: self.waits.load(Ordering::Relaxed),
            wait_ns: self.wait_ns.load(Ordering::Relaxed),
            longest_ns: self.longest_ns.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
        }
    }
}

impl Database {
    /// Reads commit admission counters without acquiring the commit mutex.
    pub fn commit_activity(&self) -> CommitActivity {
        CommitActivity {
            deadline_writes: self.commit_activity.deadline_writes.read(),
            commit: self.commit_activity.commit.read(),
            consistent_reads: self.commit_activity.consistent_reads.read(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_and_busy_admissions_are_separate_and_scoped_to_one_database() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(first.path())).unwrap();
        let other = Database::open(DatabaseConfig::new(second.path())).unwrap();
        let baseline = db.commit_activity();
        drop(db.lock_commit().unwrap());
        drop(
            db.lock_commit_before(Deadline::after(Duration::from_secs(1)))
                .unwrap(),
        );
        drop(db.lock_consistent_read().unwrap());
        assert_eq!(db.commit_activity(), baseline);
        let holding = db.commit_lock.lock().unwrap();
        assert!(
            matches!(db.try_lock_commit(),Err(Error::Backpressure{code,..}) if code=="RETENTION_WRITE_BUSY")
        );
        assert!(
            matches!(db.try_lock_consistent_read(),Err(Error::Backpressure{code,..}) if code=="QUERY_AUDIT_READ_BUSY")
        );
        assert!(matches!(
            db.lock_commit_before(Deadline::after(Duration::from_millis(25))),
            Err(Error::DeadlineExceeded)
        ));
        let now = db.commit_activity();
        assert_eq!(now.commit.rejected, baseline.commit.rejected + 1);
        assert_eq!(
            now.consistent_reads.rejected,
            baseline.consistent_reads.rejected + 1
        );
        assert_eq!(
            now.deadline_writes.waits,
            baseline.deadline_writes.waits + 1
        );
        assert_eq!(
            now.deadline_writes.timeouts,
            baseline.deadline_writes.timeouts + 1
        );
        assert!(now.deadline_writes.longest_ns > 0);
        assert!(now.deadline_writes.wait_ns >= now.deadline_writes.longest_ns);
        assert_eq!(other.commit_activity(), CommitActivity::default());
        drop(holding);
        drop(
            db.lock_commit_before(Deadline::after(Duration::from_secs(1)))
                .unwrap(),
        );
        assert_eq!(db.commit_activity(), now);
    }

    #[test]
    fn polling_continues_after_observation_and_does_not_reset_deadline() {
        let lock = Mutex::new(());
        let mut guard = Some(lock.lock().unwrap());
        let mut count = 0;
        let result = ingest_receipts::mutex_before_observed(
            &lock,
            Deadline::after(Duration::from_secs(1)),
            || {
                count += 1;
                drop(guard.take());
            },
        );
        drop(result.unwrap());
        assert_eq!(count, 1);
        let value = AtomicU64::new(u64::MAX - 2);
        add(&value, 5);
        assert_eq!(value.load(Ordering::Relaxed), u64::MAX);
    }
}
