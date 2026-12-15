//! Bind real Some15 bytes outside Engine, reserve the original WAL under its
//! guard, and retain root authority through the existing durable final apply.
use super::super::root_upgrade::{
    DurableRootFence,
    retention::{DurableRetentionWal, ReservedRetentionWal, RetentionRootCommit, require_some},
};
use super::*;
use crate::engine::State;
use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use cognivium_storage_local::LocalStorage;
use cognivium_wal::EncryptedWalRuntime;

#[cfg(test)]
pub(super) mod tests;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn bind_retention_root(
        &self,
        root: Option<DurableRootFence>,
        record: &DurableRecord,
        deadline: Deadline,
    ) -> Result<RetentionRootCommit> {
        require_some(record)?;
        let root = root.ok_or_else(|| Error::CodedConflict {
            code: "ENCRYPTED_RETENTION_ROOT_REQUIRED".into(),
            message: "Some Retention requires its original durable root fence".into(),
        })?;
        let transaction = {
            let inner = self.root_upgrade_guard()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            root.require_current(&inner.replayed)?;
            inner.transaction_memory.clone()
        };
        // Neither record serialization nor hashing extends the Engine guard.
        let bound = RetentionRootCommit::admit(root, transaction, record, deadline)?;
        let inner = self.root_upgrade_guard()?;
        inner.coordinator.require_healthy()?;
        require_commit_owners(&inner)?;
        bound.require_initial(&inner.replayed, &inner.transaction_memory)?;
        Ok(bound)
    }

    pub(in crate::engine) fn reserve_retention_root_wal(
        &self,
        original: RetentionRootCommit,
        payload: &[u8],
    ) -> Result<ReservedRetentionWal> {
        original.require_payload(payload)?;
        let task = {
            let inner = self.root_upgrade_guard()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            original.reserve(&inner.replayed, &inner.transaction_memory)
        }?;
        original.into_reserved(task)
    }

    /// A C4a2 typed Retention PreparedCommit supplies this final consumer. Root
    /// custody alone does not replace its Storage/Catalog/artifact admissions.
    pub(in crate::engine) fn complete_retention_root_wal<T>(
        &self,
        mut durable: DurableRetentionWal,
        apply: impl FnOnce(
            &mut EncryptedCommitCoordinator,
            &mut EncryptedWalRuntime,
            &LocalStorage,
            &mut State,
            &EncryptedActiveIndexSet,
        ) -> Result<T>,
    ) -> Result<T> {
        let mut apply = Some(apply);
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        // Root-bound Catalog-only records also advance the installed Active
        // lineage. Keep the original final consumer, then run its paid tail off
        // Engine/physical WAL; the existing caller owns storage maintenance.
        self.finish_storage_commit_using(
            inner,
            |inner| {
                let Inner {
                    replayed,
                    transaction_memory,
                    coordinator,
                    active,
                    ..
                } = inner;
                durable.complete(replayed, transaction_memory, |wal, storage, state| {
                    apply.take().expect("original final consumer invoked once")(
                        coordinator,
                        wal,
                        storage,
                        state,
                        active,
                    )
                })
            },
            |_| false,
        )
    }
}
