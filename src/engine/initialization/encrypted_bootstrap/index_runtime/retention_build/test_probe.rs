//! Scoped fixture observation after the real guarded publication has returned.
use super::*;
use cognivium_index_artifact_local::EncryptedArtifactPublicationReceipt;
use std::cell::RefCell;
type Hook =
    dyn FnMut(&context::Context, &EncryptedArtifactPublicationReceipt, &SharedResourceBudget);
thread_local! { static HOOK: RefCell<Option<Box<Hook>>> = RefCell::new(None); }
pub(super) fn published(
    context: &context::Context,
    receipt: &EncryptedArtifactPublicationReceipt,
    work: &SharedResourceBudget,
) {
    HOOK.with_borrow_mut(|hook| {
        if let Some(hook) = hook {
            hook(context, receipt, work);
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
    HOOK.with_borrow_mut(|value| {
        assert!(value.is_none());
        *value = Some(hook);
    });
    let _reset = Reset;
    run()
}
