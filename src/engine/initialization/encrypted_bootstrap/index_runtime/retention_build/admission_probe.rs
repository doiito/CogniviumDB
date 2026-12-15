//! Scoped read-only observation of the original actual physical admission.
use super::*;
use cognivium_retention_runtime::RetentionPublicationResourceAdmission;
use std::cell::RefCell;

type Hook = dyn FnMut(&context::Context, &RetentionPublicationResourceAdmission);
thread_local! { static HOOK: RefCell<Option<Box<Hook>>> = RefCell::new(None); }

pub(super) fn admitted(context: &context::Context, quote: &RetentionPublicationResourceAdmission) {
    HOOK.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(context, quote);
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
