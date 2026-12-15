//! Test-only wall time; no host-clock mutation or monotonic deadline override.
use std::cell::RefCell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::SystemTime;

thread_local! {
    static CURRENT: RefCell<Option<VecDeque<SystemTime>>> = const { RefCell::new(None) };
}

pub(in crate::encrypted_manifest::files) struct ClockGuard(PhantomData<Rc<()>>);

pub(super) fn now() -> Option<SystemTime> {
    CURRENT.with(|current| {
        current.borrow_mut().as_mut().map(|times| {
            times
                .pop_front()
                .expect("retirement test clock sequence exhausted")
        })
    })
}

impl ClockGuard {
    pub(in crate::encrypted_manifest::files) fn install(
        times: impl IntoIterator<Item = SystemTime>,
    ) -> Self {
        CURRENT.with(|current| {
            let mut current = current.borrow_mut();
            assert!(
                current.is_none(),
                "retirement test clock is already installed"
            );
            *current = Some(times.into_iter().collect());
        });
        Self(PhantomData)
    }

    pub(in crate::encrypted_manifest::files) fn remaining(&self) -> usize {
        CURRENT.with(|current| current.borrow().as_ref().expect("installed clock").len())
    }
}

impl Drop for ClockGuard {
    fn drop(&mut self) {
        CURRENT.with(|current| *current.borrow_mut() = None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn wall_clock_conversion_rejects_pre_epoch_zero_and_overflow_and_keeps_u64_edges() {
        let overflow = UNIX_EPOCH
            .checked_add(Duration::from_secs(u64::MAX / 1000 + 1))
            .unwrap();
        let clock = ClockGuard::install([
            UNIX_EPOCH - Duration::from_millis(1),
            UNIX_EPOCH,
            overflow,
            UNIX_EPOCH + Duration::from_millis(1),
            UNIX_EPOCH + Duration::from_millis(u64::MAX),
        ]);
        for _ in 0..3 {
            assert_eq!(
                super::super::unix_millis().unwrap_err().code,
                "STORAGE_CLOCK"
            );
        }
        assert_eq!(super::super::unix_millis().unwrap(), 1);
        assert_eq!(super::super::unix_millis().unwrap(), u64::MAX);
        assert_eq!(clock.remaining(), 0);
    }

    #[test]
    fn expiry_boundary_rollbacks_and_extreme_grace_never_overflow() {
        let started = 10_000;
        for grace in [0, 1, 3600, u64::MAX] {
            assert!(!super::super::expired(started, started - 1, grace));
        }
        assert!(super::super::expired(started, started, 0));
        assert!(!super::super::expired(started, started, 1));
        assert!(!super::super::expired(
            started,
            started + 3_600_000 - 1,
            3600
        ));
        assert!(super::super::expired(started, started + 3_600_000, 3600));
        assert!(!super::super::expired(1, u64::MAX, u64::MAX));
        assert!(super::super::expired(1, u64::MAX, u64::MAX / 1000));
        assert!(!super::super::expired(1, u64::MAX, u64::MAX / 1000 + 1));
        assert!(super::super::expired(u64::MAX, u64::MAX, 0));
    }

    #[test]
    fn scripted_wall_clock_is_thread_affine_strict_and_restores_after_unwind() {
        assert!(now().is_none());
        let clock = ClockGuard::install([
            UNIX_EPOCH + Duration::from_millis(1),
            UNIX_EPOCH + Duration::from_millis(2),
        ]);
        assert_eq!(super::super::unix_millis().unwrap(), 1);
        assert!(std::panic::catch_unwind(|| ClockGuard::install([])).is_err());
        let worker = std::thread::spawn(|| {
            assert!(now().is_none());
            assert!(super::super::unix_millis().unwrap() > 3);
            let clock = ClockGuard::install([UNIX_EPOCH + Duration::from_millis(3)]);
            assert_eq!(super::super::unix_millis().unwrap(), 3);
            assert_eq!(clock.remaining(), 0);
        });
        worker.join().unwrap();
        assert_eq!(super::super::unix_millis().unwrap(), 2);
        assert_eq!(clock.remaining(), 0);
        assert!(std::panic::catch_unwind(super::super::unix_millis).is_err());
        drop(clock);
        assert!(now().is_none());
        assert!(
            std::panic::catch_unwind(|| {
                let _clock = ClockGuard::install([UNIX_EPOCH]);
                panic!("retirement clock cleanup fixture");
            })
            .is_err()
        );
        assert!(now().is_none());
        assert!(super::super::unix_millis().unwrap() > 3);
    }
}
