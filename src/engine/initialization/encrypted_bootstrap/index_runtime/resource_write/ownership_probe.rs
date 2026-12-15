//! Test-only access to the real typed admission and final durable boundary.
use super::*;
use std::sync::atomic::AtomicUsize;

impl EncryptedDatabaseRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_resource_planning_drop(
        &self,
        record: IntegrationRecord,
        planning: &SharedMemoryBudget,
        memory: &SharedMemoryBudget,
        observed: Arc<AtomicUsize>,
        identity: &dyn QueryIdentityVerifier,
        source: &EncryptedResourceWriteContext<'_>,
        deadline: Deadline,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        assert!(planning.charges_to(memory));
        let mut inner = self.lock_resource_write()?;
        common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        let Inner {
            active,
            coordinator,
            replayed,
            ..
        } = &mut *inner;
        let prepared = coordinator
            .prepare_authenticated_resource(
                &*replayed.wal.access()?,
                &replayed.storage,
                &replayed.state,
                memory,
                record,
                object_labels::reserve_write_planning(planning)?,
                deadline,
            )?
            .test_observe_storage_drop(planning.clone(), observed);
        coordinator.commit_prepared_authenticated_resource(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            prepared,
            identity,
            source,
            deadline,
        )
    }
}
