//! One non-queuing expensive-operation owner per database, not per algorithm.
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Error, Result};

#[derive(Debug, Default)]
pub(in crate::engine) struct RetentionOperationAdmission {
    occupied: AtomicBool,
}

/// Borrowed, unique ownership; dropping on error/unwind releases admission.
#[must_use = "retain admission until all expensive work and final revalidation finish"]
#[derive(Debug)]
pub(in crate::engine) struct RetentionOperationPermit<'a> {
    admission: &'a RetentionOperationAdmission,
}

impl RetentionOperationAdmission {
    pub(in crate::engine) fn try_acquire(&self) -> Result<RetentionOperationPermit<'_>> {
        self.try_acquire_with_message("a retention build or open operation is already in progress")
    }

    pub(in crate::engine) fn try_acquire_with_message(
        &self,
        message: &'static str,
    ) -> Result<RetentionOperationPermit<'_>> {
        self.occupied
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|_| Error::Backpressure {
                code: "RETENTION_OPERATION_BUSY".into(),
                message: message.into(),
            })?;
        Ok(RetentionOperationPermit { admission: self })
    }
}

impl Drop for RetentionOperationPermit<'_> {
    fn drop(&mut self) {
        self.admission.occupied.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;

    fn busy(admission: &RetentionOperationAdmission) {
        assert!(matches!(
            admission.try_acquire(),
            Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_OPERATION_BUSY"
        ));
    }

    #[test]
    fn owner_is_exclusive_and_released_on_drop_and_error() {
        let admission = RetentionOperationAdmission::default();
        let owner = admission.try_acquire().unwrap();
        busy(&admission);
        drop(owner);
        let failed: Result<()> = (|| {
            let _owner = admission.try_acquire()?;
            busy(&admission);
            Err(Error::NotFound)
        })();
        assert!(matches!(failed, Err(Error::NotFound)));
        drop(admission.try_acquire().unwrap());
    }

    #[test]
    fn unwind_releases_owner_without_poisoning_admission() {
        let admission = RetentionOperationAdmission::default();
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _owner = admission.try_acquire().unwrap();
                panic!("injected owner unwind");
            }))
            .is_err()
        );
        drop(admission.try_acquire().unwrap());
    }

    #[test]
    fn databases_have_independent_admission() {
        let first = RetentionOperationAdmission::default();
        let second = RetentionOperationAdmission::default();
        let _first_owner = first.try_acquire().unwrap();
        let _second_owner = second.try_acquire().unwrap();
        busy(&first);
        busy(&second);
    }

    #[test]
    fn concurrent_contenders_have_exactly_one_owner_without_waiting() {
        const CONTENDERS: usize = 8;
        let admission = RetentionOperationAdmission::default();
        let start = Barrier::new(CONTENDERS);
        let finish = Barrier::new(CONTENDERS);
        let successes = AtomicUsize::new(0);
        let failures = AtomicUsize::new(0);
        std::thread::scope(|threads| {
            for _ in 0..CONTENDERS {
                threads.spawn(|| {
                    start.wait();
                    let owner = match admission.try_acquire() {
                        Ok(owner) => {
                            successes.fetch_add(1, Ordering::Relaxed);
                            Some(owner)
                        }
                        Err(Error::Backpressure { code, .. })
                            if code == "RETENTION_OPERATION_BUSY" =>
                        {
                            failures.fetch_add(1, Ordering::Relaxed);
                            None
                        }
                        other => panic!("unexpected admission result: {other:?}"),
                    };
                    finish.wait();
                    drop(owner);
                });
            }
        });
        assert_eq!(successes.load(Ordering::Relaxed), 1);
        assert_eq!(failures.load(Ordering::Relaxed), CONTENDERS - 1);
        drop(admission.try_acquire().unwrap());
    }

    #[test]
    fn unique_owner_can_move_to_another_thread_and_release() {
        let admission = RetentionOperationAdmission::default();
        let owner = admission.try_acquire().unwrap();
        std::thread::scope(|threads| {
            threads.spawn(move || drop(owner)).join().unwrap();
        });
        drop(admission.try_acquire().unwrap());
    }
}
