//! Preserve the exact tagged Index ticket across external WAL preparation.
use super::*;
use crate::engine::encrypted_index_commit::{IndexCommitOwner, PreparedCommit};
use std::ops::ControlFlow;

type IndexTicket<C, O> = PreparedCommit<C, Option<Deadline>, IndexCommitOwner<O>>;

type IndexContinuation<'a, C, O> = (MutexGuard<'a, Inner>, IndexTicket<C, O>);
type ResumedIndex<'a, C, O> = ControlFlow<ManagedWriteResponse, IndexContinuation<'a, C, O>>;

impl EncryptedDatabaseRuntime {
    pub(super) fn resume_index_plan<'a, C, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: IndexTicket<C, O>,
    ) -> Result<ResumedIndex<'a, C, O>> {
        self.resume_index_plan_with_replay(inner, prepared, |_| Ok(()))
    }

    /// Publication must resolve the ownership of its external artifact while
    /// the replayed Catalog is still protected by this very Engine guard.
    pub(super) fn resume_index_plan_with_replay<'a, C, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: IndexTicket<C, O>,
        on_replay: impl FnOnce(&mut Inner) -> Result<()>,
    ) -> Result<ResumedIndex<'a, C, O>> {
        self.resume_index_plan_using(inner, prepared, on_replay, |_, _| Ok(()))
    }

    #[cfg(test)]
    pub(super) fn resume_index_plan_with_external_probe<'a, C, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: IndexTicket<C, O>,
        after_external: impl FnOnce(&IndexTicket<C, O>, bool) -> Result<()>,
    ) -> Result<ResumedIndex<'a, C, O>> {
        self.resume_index_plan_using(inner, prepared, |_| Ok(()), after_external)
    }

    fn resume_index_plan_using<'a, C, O>(
        &'a self,
        mut inner: MutexGuard<'a, Inner>,
        mut prepared: IndexTicket<C, O>,
        on_replay: impl FnOnce(&mut Inner) -> Result<()>,
        after_external: impl FnOnce(&IndexTicket<C, O>, bool) -> Result<()>,
    ) -> Result<ResumedIndex<'a, C, O>> {
        let expected = prepared.original_head();
        let deadline = prepared.original_deadline();
        let (resumed, ticket, pressure_error) =
            self.continue_storage_pressure(inner, prepared, || self.lock())?;
        inner = resumed;
        prepared = ticket;
        let request = if pressure_error.is_none() {
            inner
                .replayed
                .wal
                .access()?
                .capture_append_rotation(prepared.payload_bytes())
                .map_err(crate::wal::map_error)?
        } else {
            None
        };
        let mut ready = None;
        let mut preparation_error = None;
        if let Some(request) = request {
            prepared = prepared.detach_storage(&inner.replayed.storage)?;
            drop(inner);
            let preparation = match deadline {
                Some(deadline) => request
                    .prepare_until(deadline)
                    .and_then(|p| p.authenticate_parent_until(deadline)),
                None => request.prepare().and_then(|p| p.authenticate_parent()),
            };
            match preparation {
                Ok(prepared) => ready = Some(prepared),
                Err(error) => preparation_error = Some(error),
            }
            // The original ticket is still detached and its actual external
            // preparation has finished. Production specializes this to a no-op.
            after_external(&prepared, ready.is_some())?;
            inner = self.lock()?;
        }
        let validation = (|| {
            let (tenant, key, digest) = prepared.index_request_identity()?;
            if let Some(response) =
                inner
                    .coordinator
                    .replay_for_request(&inner.replayed.state, tenant, key, digest)?
            {
                return Ok(ControlFlow::Break(response));
            }
            if let Some(deadline) = deadline {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            }
            require_commit_owners(&inner)?;
            if common_ready_head_locked(&inner)? != expected
                || !inner
                    .transaction_memory
                    .shares_account(prepared.original_index_account())
            {
                return Err(Error::Backpressure {code:"ENCRYPTED_INDEX_COMMIT_STALE".into(),message:"Index original commit parent or transaction account changed during WAL authentication".into()});
            }
            // A concurrent identical commit may have made authentication
            // stale, so replay and original-parent checks precede this error.
            if let Some(error) = pressure_error {
                return Err(error);
            }
            if let Some(error) = preparation_error {
                return Err(crate::wal::map_error(error));
            }
            Ok(ControlFlow::Continue(()))
        })();
        match validation {
            Ok(ControlFlow::Break(response)) => {
                let resolved = on_replay(&mut inner);
                drop(inner);
                drop(prepared);
                // Prepared WAL proofs also leave Engine before compensation.
                resolved?;
                return Ok(ControlFlow::Break(response));
            }
            Err(error) => {
                drop(inner);
                drop(prepared);
                return Err(error);
            }
            Ok(ControlFlow::Continue(())) => {}
        }
        if let Some(ready) = ready {
            prepared = prepared.reattach_storage(&inner.replayed.storage, ready)?;
        }
        Ok(ControlFlow::Continue((inner, prepared)))
    }
}
