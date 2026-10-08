//! Test-only pressure on an actual artifact account, after durable publication.
use std::cell::RefCell;
use std::rc::Rc;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

thread_local! {
    static ARMED: RefCell<Option<Rc<RefCell<State>>>> = const { RefCell::new(None) };
}

struct State {
    budget: SharedMemoryBudget,
    parent: SharedMemoryBudget,
    reservation: Option<MemoryReservation>,
    triggers: usize,
    preexisting_bytes: usize,
}

// Rc makes the owner !Send: its thread-local arm must be disarmed on this thread.
pub(super) struct PublicationPressure(Rc<RefCell<State>>);

impl PublicationPressure {
    pub(super) fn arm(budget: SharedMemoryBudget, parent: SharedMemoryBudget) -> Self {
        assert!(budget.charges_to(&parent));
        let state = Rc::new(RefCell::new(State {
            budget,
            parent,
            reservation: None,
            triggers: 0,
            preexisting_bytes: 0,
        }));
        ARMED.with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none(), "publication pressure is already armed");
            *slot = Some(state.clone());
        });
        Self(state)
    }

    pub(super) fn triggers(&self) -> usize {
        self.0.borrow().triggers
    }

    pub(super) fn bytes(&self) -> usize {
        self.0
            .borrow()
            .reservation
            .as_ref()
            .map_or(0, MemoryReservation::bytes)
    }

    pub(super) fn preexisting_bytes(&self) -> usize {
        self.0.borrow().preexisting_bytes
    }
}

impl Drop for PublicationPressure {
    fn drop(&mut self) {
        ARMED.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot
                .as_ref()
                .is_some_and(|state| Rc::ptr_eq(state, &self.0))
            {
                slot.take();
            }
        });
        self.0.borrow_mut().reservation.take();
    }
}

pub(in crate::engine) fn after_publication(actual: &SharedMemoryBudget) {
    ARMED.with(|slot| {
        let slot = slot.borrow();
        let Some(state) = slot.as_ref() else {
            return;
        };
        let mut state = state.borrow_mut();
        if !state.budget.shares_account(actual) || state.triggers != 0 {
            return;
        }
        let usage = actual.usage();
        state.preexisting_bytes = usage.used;
        let bytes = usage
            .limit
            .checked_sub(usage.used)
            .unwrap()
            .checked_sub(1)
            .unwrap();
        let parent_before = state.parent.usage().used;
        let reservation = actual
            .reserve(bytes)
            .expect("real artifact pressure admission");
        assert_eq!(state.parent.usage().used, parent_before + bytes);
        assert_eq!(actual.usage().limit - actual.usage().used, 1);
        state.reservation = Some(reservation);
        state.triggers += 1;
    });
}

#[test]
fn pressure_is_identity_bound_single_shot_and_does_not_escape_thread() {
    let parent = SharedMemoryBudget::new(2048);
    let actual = parent.child(1024);
    let unrelated = parent.child(1024);
    let guard = PublicationPressure::arm(actual.clone(), parent.clone());
    after_publication(&unrelated);
    assert_eq!(guard.triggers(), 0);
    assert_eq!(parent.usage().used, 0);
    std::thread::scope(|scope| {
        scope.spawn(|| after_publication(&actual)).join().unwrap();
    });
    assert_eq!(guard.triggers(), 0);
    after_publication(&actual);
    after_publication(&actual);
    assert_eq!(guard.triggers(), 1);
    assert_eq!(guard.bytes(), 1023);
    assert_eq!(parent.usage().used, 1023);
    drop(guard);
    assert_eq!(actual.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
    after_publication(&actual);
    assert_eq!(actual.usage().used, 0);
}

#[test]
fn unwind_disarms_and_releases_pressure_before_same_thread_retry() {
    let parent = SharedMemoryBudget::new(2048);
    let actual = parent.child(1024);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = PublicationPressure::arm(actual.clone(), parent.clone());
        after_publication(&actual);
        panic!("test pressure unwind");
    }));
    assert!(failed.is_err());
    assert_eq!(parent.usage().used, 0);
    assert_eq!(actual.usage().used, 0);
    let retry = PublicationPressure::arm(actual.clone(), parent.clone());
    after_publication(&actual);
    assert_eq!(retry.triggers(), 1);
    drop(retry);
    assert_eq!(parent.usage().used, 0);
}
