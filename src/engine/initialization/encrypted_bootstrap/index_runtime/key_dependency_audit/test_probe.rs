//! Scoped observation after the real scan, outside Engine and Catalog locks.
use super::*;
use std::cell::RefCell;

type Hook = dyn FnMut(&Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>, usize);
thread_local! { static HOOK: RefCell<Option<Box<Hook>>> = RefCell::new(None); }

pub(super) fn scanned(
    store: &Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    bytes: usize,
) {
    HOOK.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(store, bytes);
        }
    });
}

pub(super) fn with<T>(hook: Box<Hook>, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            HOOK.set(None);
        }
    }
    HOOK.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(hook);
    });
    let _reset = Reset;
    run()
}
