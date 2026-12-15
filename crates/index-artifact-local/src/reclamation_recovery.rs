//! Borrows the original budget; no per-member refill or unbounded history scan.
use crate::{
    LocalArtifactStore, error,
    io::{self, OperationIo},
    memory::ArtifactLoadReservation,
    quarantine_namespace::QuarantineNamespace,
    reclamation_claim::BoundReclamationClaim,
};
use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_index_api::{ArtifactKey, ArtifactReclamationOutcome, ArtifactReclamationRecovery};
use std::{fs, mem::size_of};

#[derive(Debug)]
pub(crate) struct RecoverySession<'a> {
    namespace: QuarantineNamespace,
    store: &'a LocalArtifactStore,
    budget: &'a mut ResourceBudget,
    // Namespace fields/FDs/Box ownership are released before their original fee.
    memory: ArtifactLoadReservation,
}

impl<'a> RecoverySession<'a> {
    pub(crate) fn begin(
        store: &'a LocalArtifactStore,
        budget: &'a mut ResourceBudget,
    ) -> Result<Self> {
        store.require_writable()?;
        budget.check_deadline()?;
        if budget.remaining_candidates() == 0 {
            return Err(error(
                "BUDGET_EXCEEDED",
                "recovery requires a candidate allowance",
            ));
        }
        let device_io = store.device_io.capture_write_operation()?;
        let deadline = device_io.write_operation_deadline(budget.deadline())?;
        let charge = QuarantineNamespace::charge(store)?
            .checked_add(size_of::<Self>() + 4096)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "recovery session charge overflows"))?;
        let memory = store.load_memory.reserve_reconcile(charge)?;
        let namespace = QuarantineNamespace::acquire(
            store,
            OperationIo {
                governor: &device_io,
                context: store.io_context(),
                deadline: Some(deadline),
            },
            memory.bytes(),
        )?;
        namespace.sync_both(store)?;
        Ok(Self {
            namespace,
            store,
            budget,
            memory,
        })
    }
}

impl ArtifactReclamationRecovery for RecoverySession<'_> {
    fn reserved_memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    fn reconcile(
        &mut self,
        key: &ArtifactKey,
        digest: &Digest,
        reason: &str,
    ) -> Result<ArtifactReclamationOutcome> {
        crate::validate_key(key)?;
        crate::validate_digest(digest)?;
        if reason.trim().is_empty() || reason.len() > 1024 {
            return Err(error("INVALID_QUARANTINE", "bounded reason is required"));
        }
        let operation = self.namespace.operation();
        operation
            .governor
            .write_operation_deadline(operation.deadline.expect("recovery window"))?;
        self.budget.consume_candidates(1)?;
        let source = self.store.generation_path(key)?;
        let present = io::metadata_with_deadline(
            operation.governor,
            operation.context,
            operation.deadline,
            || match fs::symlink_metadata(&source) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            },
        )?;
        self.namespace.revalidate()?;
        let Some(metadata) = present else {
            return Ok(ArtifactReclamationOutcome::AbsentAfterBarrier);
        };
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "recovery source is not a real directory",
            ));
        }
        let claim = BoundReclamationClaim::acquire_admitted(
            self.store,
            key,
            digest,
            self.budget,
            operation,
        )?;
        crate::quarantine::move_generation_in_namespace(
            self.store,
            key,
            reason,
            &source,
            &claim.guard,
            &self.namespace,
        )
        .map(ArtifactReclamationOutcome::Quarantined)
    }
}

#[cfg(test)]
mod tests;
