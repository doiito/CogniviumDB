//! Preserve each tagged final contract while the original batch leaves Engine.
use super::*;
use crate::engine::encrypted_index_commit::PreparedCommit;

type PressureResult<'a, C, D, O> = (
    MutexGuard<'a, Inner>,
    PreparedCommit<C, D, O>,
    Option<Error>,
);

impl EncryptedDatabaseRuntime {
    pub(super) fn continue_storage_pressure<'a, C, D, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        mut prepared: PreparedCommit<C, D, O>,
        reacquire: impl FnOnce() -> Result<MutexGuard<'a, Inner>>,
    ) -> Result<PressureResult<'a, C, D, O>>
    where
        D: Copy + Into<Option<Deadline>>,
    {
        if !prepared.needs_storage_pressure() && !prepared.needs_retention_prepare() {
            return Ok((inner, prepared, None));
        }
        let storage = inner.replayed.storage.clone();
        let original_memory = inner.transaction_memory.clone();
        drop(inner);
        let result = (|| {
            if prepared.needs_storage_pressure() {
                prepared.resume_storage_pressure(&storage)?;
            }
            prepared.prepare_retention_delta(&storage)
        })();
        let inner = reacquire()?;
        let owner_changed = !Arc::ptr_eq(&storage, &inner.replayed.storage)
            || !original_memory.shares_account(&inner.transaction_memory);
        // A refused Index ticket must still reach its original replay/artifact
        // resolution contract. Every fresh commit refuses it before WAL.
        if owner_changed {
            let error = Error::Backpressure {
                code: "ENCRYPTED_STORAGE_PLAN_OWNER".into(),
                message: "original encrypted Storage instance or transaction account changed"
                    .into(),
            };
            // The old instance may be the last Arc; release it outside Engine.
            drop(inner);
            drop(storage);
            drop(prepared);
            return Err(error);
        }
        Ok((inner, prepared, result.err()))
    }
}
