//! One native ingest plan across external WAL preparation and exact-parent CAS.
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;
use std::sync::TryLockError;

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn waiting_knowledge_writers_for_test(&self) -> Result<usize> {
        Ok(self.lock_knowledge_write()?.replayed.wal.waiting_for_test())
    }
    #[cfg(test)]
    pub(in crate::engine) fn test_knowledge_planning_drop(
        &self,
        input: ObservationInput,
        planning: &SharedMemoryBudget,
        observed: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Result<IngestResponse> {
        let inner = self.lock_knowledge_write()?;
        let owned = knowledge::prepare_owned_knowledge_ingest(
            &inner.replayed.config,
            &inner.replayed.storage,
            &inner.replayed.state,
            planning,
            "tenant-a",
            "drop-probe",
            input,
        )?;
        let prepared = inner
            .coordinator
            .prepare_knowledge_commit(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                owned,
            )?
            .test_observe_storage_drop(planning.clone(), observed);
        // Intentionally omit the rotation authority. A full WAL must refuse
        // before publication, while the real original candidate is still owned.
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            coordinator.commit_prepared_knowledge(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                prepared,
                CommitFault::None,
            )
        })
    }

    pub(in crate::engine) fn ingest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
    ) -> Result<IngestResponse> {
        self.ingest_using(tenant, idempotency_key, input, CommitFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn ingest_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        self.ingest_using(tenant, idempotency_key, input, fault)
    }

    fn ingest_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        knowledge::validate_ingest_identity(tenant, idempotency_key)?;
        // Preserve the original no-caller-deadline initial admission semantics.
        let inner = loop {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            match inner.replayed.wal.waiter()? {
                None => break inner,
                Some(waiter) => {
                    drop(inner);
                    waiter.wait()?;
                }
            }
        };
        inner.coordinator.require_healthy()?;
        if let Some(response) =
            knowledge::replay_knowledge_ingest(&inner.replayed.state, tenant, idempotency_key)?
        {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let original_memory = inner.transaction_memory.clone();
        let owned = knowledge::prepare_owned_knowledge_ingest(
            &inner.replayed.config,
            inner.replayed.storage.as_ref(),
            &inner.replayed.state,
            &original_memory,
            tenant,
            idempotency_key,
            input,
        )?;
        self.commit_knowledge_plan(inner, owned, original_memory, fault)
    }

    pub(super) fn commit_knowledge_plan<'a, D: Copy + Into<Option<Deadline>>>(
        &'a self,
        mut inner: MutexGuard<'a, Inner>,
        owned: knowledge::OwnedKnowledgeRecord<D>,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        let deadline: Option<Deadline> = owned.deadline().into();
        let mut prepared = inner.coordinator.prepare_knowledge_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )?;
        let (resumed, ticket, pressure_error) =
            self.continue_storage_pressure(inner, prepared, || self.lock_knowledge_write())?;
        inner = resumed;
        prepared = ticket;
        if let Some(error) = pressure_error {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        let expected_head = prepared.original_head();
        let request = inner
            .replayed
            .wal
            .access()?
            .capture_append_rotation(prepared.payload_bytes())
            .map_err(crate::wal::map_error)?;
        let mut ready = None;
        if let Some(request) = request {
            prepared = prepared.detach_storage(&inner.replayed.storage)?;
            drop(inner);
            // Preserve either the original promotion endpoint or ingest's
            // original per-I/O semantics, never a replacement operation clock.
            ready = Some(
                match deadline {
                    Some(deadline) => request.prepare_until(deadline),
                    None => request.prepare(),
                }
                .and_then(|p| match deadline {
                    Some(deadline) => p.authenticate_parent_until(deadline),
                    None => p.authenticate_parent(),
                })
                .map_err(|error| {
                    if matches!(
                        error.code.as_str(),
                        "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED"
                    ) && deadline.is_some_and(|deadline| deadline.check().is_err())
                    {
                        Error::DeadlineExceeded
                    } else {
                        crate::wal::map_error(error)
                    }
                })?,
            );
            inner = self.lock_knowledge_write()?;
        }
        if let Some(deadline) = deadline {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        }
        let head = common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        if head != expected_head || !inner.transaction_memory.shares_account(&original_memory) {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_KNOWLEDGE_PLAN_STALE".into(),
                message: "encrypted knowledge original commit parent or account changed".into(),
            });
        }
        if let Some(ready) = ready {
            prepared = prepared.reattach_storage(&inner.replayed.storage, ready)?;
        }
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
                coordinator.commit_prepared_knowledge(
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

    fn lock_knowledge_write(&self) -> Result<MutexGuard<'_, Inner>> {
        self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_KNOWLEDGE_WRITE_BUSY".into(),
                message: "encrypted knowledge transaction is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted database runtime requires authenticated reopen".into(),
            },
        })
    }
}
