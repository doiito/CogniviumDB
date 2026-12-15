//! Preserve the original typed ticket while its physical WAL runs off Engine.
use super::super::wal_owner::WalIoTask;
use super::*;
use crate::engine::encrypted_index_commit::PreparedCommit;
use cognivium_wal::EncryptedWalRuntime;

type WalRejoin<'a, C, D, O> = (MutexGuard<'a, Inner>, PreparedCommit<C, D, O>, WalIoTask);

impl EncryptedDatabaseRuntime {
    pub(super) fn persist_owned_wal<'a, C, D: Copy + Into<Option<Deadline>>, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: PreparedCommit<C, D, O>,
        original_memory: &SharedMemoryBudget,
        persist: impl FnOnce(&mut PreparedCommit<C, D, O>, &mut EncryptedWalRuntime) -> Result<()>,
    ) -> Result<WalRejoin<'a, C, D, O>> {
        self.persist_owned_wal_checked(inner, prepared, original_memory, || Ok(()), persist)
    }

    pub(super) fn persist_owned_wal_checked<'a, C, D: Copy + Into<Option<Deadline>>, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        mut prepared: PreparedCommit<C, D, O>,
        original_memory: &SharedMemoryBudget,
        before_append: impl FnOnce() -> Result<()>,
        persist: impl FnOnce(&mut PreparedCommit<C, D, O>, &mut EncryptedWalRuntime) -> Result<()>,
    ) -> Result<WalRejoin<'a, C, D, O>> {
        // Callers have already checked the exact original parent/account and
        // admitted Storage. Reserve the existing physical owner before unlock.
        inner.coordinator.validate_retention_before_wal(
            &prepared,
            &inner.replayed.storage,
            &inner.replayed.state,
        )?;
        let task = inner
            .replayed
            .wal
            .reserve(prepared.original_head(), original_memory);
        let mut task = match task {
            Ok(task) => task,
            Err(error) => {
                drop(inner);
                drop(prepared);
                return Err(error);
            }
        };
        drop(inner);
        // The original reservation excludes alternate appends; authorization
        // runs before taking the physical WAL mutex, so rejection/unwind has
        // no WAL uncertainty and cannot poison the encrypted writer.
        before_append()?;
        if let Err(error) = task.run(|wal| persist(&mut prepared, wal)) {
            let result = self
                .lock()?
                .coordinator
                .record_external_wal_error(Err(error));
            drop(prepared);
            return result;
        }
        // Never reject an already durable result solely due to endpoint
        // expiry or try_lock contention. The caller keeps its typed final apply
        // and completes this same task before original Storage maintenance.
        let inner = self.lock()?;
        Ok((inner, prepared, task))
    }
}
