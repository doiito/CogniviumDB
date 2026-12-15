//! Observe the actual original durable boundary; never substitute a WAL task.
use super::*;
use std::cell::RefCell;
pub(in crate::engine) type DurableHook = Arc<dyn Fn(Deadline) + Send + Sync>;
pub(in crate::engine) type DurableSlot = Arc<std::sync::Mutex<Option<DurableHook>>>;
pub(in crate::engine) struct DurableScope(DurableSlot);
impl Drop for DurableScope {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}
type Hook = dyn FnOnce(Deadline);
thread_local! { static HOOK: RefCell<Option<Box<Hook>>> = RefCell::new(None); }
pub(super) fn durable(deadline: Deadline) {
    let hook = HOOK.take();
    if let Some(hook) = hook {
        hook(deadline);
    }
}
pub(in crate::engine) fn with_durable<T>(hook: Box<Hook>, run: impl FnOnce() -> T) -> T {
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
impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_retention_original_runtime(
        &self,
    ) -> Result<Option<Arc<crate::engine::retention_runtime::ActiveRetentionRuntime>>> {
        Ok(self.lock()?._retention.clone())
    }
    #[cfg(feature = "fault-injection")]
    pub(in crate::engine) fn test_retention_wal_faults(
        &self,
    ) -> Result<cognivium_wal::FaultController> {
        Ok(self.lock()?.replayed.wal.access()?.fault_controller())
    }

    pub(in crate::engine) fn test_retention_durable_scope(
        &self,
        hook: DurableHook,
    ) -> DurableScope {
        let mut slot = self.retention_durable_probe.lock().unwrap();
        assert!(slot.is_none());
        *slot = Some(hook);
        DurableScope(self.retention_durable_probe.clone())
    }
    pub(in crate::engine) fn test_retention_after_durable(&self, deadline: Deadline) {
        let hook = self.retention_durable_probe.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(deadline);
        }
    }
    pub(in crate::engine) fn test_retention_artifact_store(
        &self,
    ) -> Result<Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>> {
        Ok(self.lock()?.replayed.artifact_store.clone())
    }
    pub(in crate::engine) fn test_retention_transaction_memory(
        &self,
    ) -> Result<SharedMemoryBudget> {
        Ok(self.lock()?.transaction_memory.clone())
    }
    pub(in crate::engine) fn test_retention_catalog_memory(&self) -> Result<SharedMemoryBudget> {
        Ok(self.lock()?.replayed.backup_catalog_memory.clone())
    }
    pub(in crate::engine) fn test_replace_retention_transaction_memory(
        &self,
        memory: SharedMemoryBudget,
    ) -> Result<SharedMemoryBudget> {
        Ok(std::mem::replace(
            &mut self.lock()?.transaction_memory,
            memory,
        ))
    }
}
