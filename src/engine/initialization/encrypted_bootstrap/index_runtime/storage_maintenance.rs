//! Keep each original typed final contract, then leave Engine before maintenance.
use super::*;

pub(super) trait StorageCommitResponse {
    fn committed(&self) -> bool;
}

impl StorageCommitResponse for ManagedWriteResponse {
    fn committed(&self) -> bool {
        !self.idempotent_replay
    }
}
impl StorageCommitResponse for crate::model::ManagementResponse {
    fn committed(&self) -> bool {
        !self.idempotent_replay
    }
}
impl StorageCommitResponse for crate::model::IngestResponse {
    fn committed(&self) -> bool {
        !self.idempotent_replay
    }
}
impl StorageCommitResponse for cognivium_resource_api::MemoryTtlReapResponse {
    fn committed(&self) -> bool {
        !self.idempotent_replay
    }
}

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_storage_pressure_account(&self) -> Result<SharedMemoryBudget> {
        Ok(self
            .lock()?
            .replayed
            .backup_storage_resources
            .retained_memory()
            .clone())
    }
    #[cfg(test)]
    pub(in crate::engine) fn test_recovered_ingest_commit(
        &self,
        tenant: &str,
        key: &str,
    ) -> Result<Option<u64>> {
        let inner = self.lock()?;
        Ok(inner
            .replayed
            .state
            .knowledge
            .idempotency
            .iter()
            .find(|((t, k), _)| t.as_str() == tenant && k.as_str() == key)
            .map(|(_, response)| response.commit_seq))
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_storage_owner(
        &self,
    ) -> Result<Arc<cognivium_storage_local::LocalStorage>> {
        Ok(self.lock()?.replayed.storage.clone())
    }
    pub(super) fn finish_storage_commit<T: StorageCommitResponse>(
        &self,
        inner: MutexGuard<'_, Inner>,
        finish: impl FnOnce(&mut Inner) -> Result<T>,
    ) -> Result<T> {
        self.finish_storage_commit_using(inner, finish, StorageCommitResponse::committed)
    }

    pub(super) fn finish_storage_commit_using<T>(
        &self,
        mut inner: MutexGuard<'_, Inner>,
        finish: impl FnOnce(&mut Inner) -> Result<T>,
        committed: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        let result = finish(&mut inner);
        let maintain = result.as_ref().is_ok_and(committed);
        let storage = inner.replayed.storage.clone();
        let tail = inner.coordinator.take_retention_tail();
        // Borrowing this runtime retains the original database root lock. The
        // same Storage Arc and accounts continue; no State/record is replanned.
        drop(inner);
        if let Some(tail) = tail? {
            if result.is_err() {
                drop(tail);
                return result;
            }
            // The actual source is bound inside this original tail. Pending
            // remains installed throughout all point/KMS and SPI callbacks.
            let verified = tail.finish()?;
            let mut inner = self.lock()?;
            let Inner {
                coordinator,
                replayed,
                ..
            } = &mut *inner;
            coordinator.finish_retention_tail(
                verified,
                &replayed.storage,
                &replayed.state,
                replayed.wal.head(),
            )?;
            drop(inner);
        }
        if maintain {
            storage
                .finish_encrypted_commit_maintenance()
                .map_err(storage_error)?;
        }
        result
    }
}
