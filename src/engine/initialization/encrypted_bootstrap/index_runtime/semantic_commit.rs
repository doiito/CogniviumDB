//! The semantic final contracts remain distinct after the common handoff.
use super::*;
use crate::engine::encrypted_index_commit::{
    CommitFault, PreparedSemanticDocumentCommit, PreparedSemanticManagementCommit,
};

impl EncryptedDatabaseRuntime {
    pub(super) fn commit_semantic_document_plan<'a, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: PreparedSemanticDocumentCommit<O>,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        #[cfg(test)]
        let prepared = prepared.test_drop_if_armed(&original_memory)?;
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &original_memory)?;
        let (inner, prepared, mut task) =
            self.persist_owned_wal(inner, prepared, &original_memory, |prepared, wal| {
                prepared.persist_original_wal(wal)
            })?;
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_prepared_semantic_document(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    fault,
                )
            });
            drop(task);
            result
        })
    }

    pub(super) fn commit_semantic_management_plan<'a, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: PreparedSemanticManagementCommit<O>,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        #[cfg(test)]
        let prepared = prepared.test_drop_if_armed(&original_memory)?;
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &original_memory)?;
        let (inner, prepared, mut task) =
            self.persist_owned_wal(inner, prepared, &original_memory, |prepared, wal| {
                prepared.persist_original_wal(wal)
            })?;
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_prepared_semantic_management(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    fault,
                )
            });
            drop(task);
            result
        })
    }
}
