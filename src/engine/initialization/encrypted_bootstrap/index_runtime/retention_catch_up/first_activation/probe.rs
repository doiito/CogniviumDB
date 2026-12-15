//! Observe the two real boundaries; never replace WAL or certification.
use super::*;
use cognivium_resource_governor::DeviceIoOperationReceipt;
use std::cell::RefCell;
type Hook = Box<dyn FnOnce(DeviceIoOperationReceipt, DeviceIoOperationReceipt)>;
thread_local! {static HOOK: RefCell<Option<Hook>> = RefCell::new(None);}

pub(super) fn observe(before: DeviceIoOperationReceipt, after: DeviceIoOperationReceipt) {
    if let Some(hook) = HOOK.take() {
        hook(before, after);
    }
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_first_activation_tail<T>(
        &self,
        hook: Hook,
        run: impl FnOnce() -> T,
    ) -> T {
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
}
