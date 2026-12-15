//! Test-only observation of the actual original reclamation work endpoint.
use std::{cell::RefCell, sync::Arc};

use cognivium_common::Deadline;

type Observer = dyn Fn(bool, Deadline) + Send + Sync;
thread_local! {
    static OBSERVER: RefCell<Option<Arc<Observer>>> = const { RefCell::new(None) };
}
pub(super) struct Scope(Option<Arc<Observer>>);
impl Scope {
    pub(super) fn install(observer: Arc<Observer>) -> Self {
        Self(OBSERVER.with(|slot| slot.replace(Some(observer))))
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        OBSERVER.with(|slot| {
            slot.replace(self.0.take());
        });
    }
}
pub(super) fn observe(replay: bool, deadline: Deadline) {
    let observer = OBSERVER.with(|slot| slot.borrow().clone());
    if let Some(observer) = observer {
        observer(replay, deadline);
    }
}
