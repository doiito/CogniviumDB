use super::*;
use crate::engine::encrypted_index_commit::CommitFault;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_commit_hook_trust_transition(
        &self,
        record: IntegrationRecord,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let inner = self.lock()?;
        require_commit_owners(&inner)?;
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                transaction_memory,
                replayed,
                ..
            } = inner;
            coordinator.commit_hook_trust_transition(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                transaction_memory,
                record,
                fault,
            )
        })
    }
}
