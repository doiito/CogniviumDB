//! Original-account, single-use preparation after a real failed Delta admission.
use std::{fmt, mem, sync::Arc};

use cognivium_common::{Deadline, ExclusiveGate, MemoryReservation, SharedMemoryBudget};
use cognivium_resource_governor::DeviceIoGovernor;

use super::*;

#[derive(Debug)]
pub enum EncryptedPrepare {
    Admitted(Box<dyn PreparedWrite>),
    Pressure(Box<EncryptedPreparePressure>),
}

impl EncryptedPrepare {
    pub fn commit_seq(&self) -> CommitSeq {
        match self {
            Self::Admitted(write) => write.commit_seq(),
            Self::Pressure(ticket) => CommitSeq(ticket.head.0 + 1),
        }
    }
}

/// Pins only immutable physical metadata, never a Delta snapshot or rows.
/// Original batch ownership belongs to the caller until resumption settles.
pub struct EncryptedPreparePressure {
    head: CommitSeq,
    parent: Arc<FileReadView>,
    fingerprint: [u8; 32],
    origin: ExclusiveGate,
    account: SharedMemoryBudget,
    io: DeviceIoGovernor,
    error: StableError,
    // Charge the original owner through its last data/handle destruction.
    _owner: MemoryReservation,
}

impl fmt::Debug for EncryptedPreparePressure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedPreparePressure")
            .field("original_head", &self.head)
            .finish_non_exhaustive()
    }
}

pub(super) fn capture(
    storage: &LocalStorage,
    batch: &MutationBatch,
    head: CommitSeq,
    error: StableError,
) -> Result<EncryptedPreparePressure> {
    let bytes = mem::size_of::<EncryptedPreparePressure>()
        .checked_add(4 * mem::size_of::<usize>())
        .and_then(|n| n.checked_add(error.code.capacity()))
        .and_then(|n| n.checked_add(error.message.capacity()))
        .ok_or_else(|| limit("pressure continuation ownership overflow"))?;
    let owner = storage.metadata_memory.reserve(bytes)?;
    let state = storage.read_state()?;
    if state.head != head {
        return Err(stale());
    }
    Ok(EncryptedPreparePressure {
        head,
        parent: state.file_view.clone(),
        fingerprint: fingerprint(batch),
        origin: storage.prepared_gate.clone(),
        account: storage.delta_budget.clone(),
        io: storage.device_io.capture_write_operation()?,
        error,
        _owner: owner,
    })
}

impl LocalStorage {
    /// One real candidate attempt; pressure returns ownership instead of
    /// performing provider work under the caller's transaction lock.
    pub fn prepare_encrypted_commit(
        &self,
        batch: &MutationBatch,
        deadline: Option<Deadline>,
    ) -> Result<EncryptedPrepare> {
        self.require_writable()?;
        if !self.encrypted {
            return Err(invalid());
        }
        self.device_io.run_with_write_deadline(deadline, || {
            self.prepare_candidate_attempt(batch, CandidateMode::PressureContinuation, None)
        })
    }

    /// One eligible original-parent merge and at most one freeze outside
    /// Engine, then admit the exact batch without refreshing budget or clock.
    pub fn resume_encrypted_prepare(
        &self,
        ticket: EncryptedPreparePressure,
        batch: &MutationBatch,
        deadline: Option<Deadline>,
    ) -> Result<Box<dyn PreparedWrite>> {
        if !self.encrypted
            || !ticket.origin.same_gate(&self.prepared_gate)
            || !ticket.account.shares_account(&self.delta_budget)
            || ticket.fingerprint != fingerprint(batch)
            || !ticket.io.shares_domain(&self.device_io)
        {
            return Err(invalid());
        }
        self.require_writable()?;
        self.ensure_write_healthy()?;
        let prepared = ticket.io.run_with_write_deadline(deadline, || {
            let mut parent = ticket.parent.clone();
            if self.encrypted_freeze_requires_compaction(ticket.head, &parent)?
                && let Some(compacted) =
                    self.compact_encrypted_captured(Some((ticket.head, &parent)))?
            {
                // Only this original-parent authenticated output can move the
                // ticket's physical anchor; a concurrent head/view stays stale.
                parent = compacted;
            }
            let Some(view) = self.freeze_encrypted_captured(Some((ticket.head, &parent)))? else {
                return Ok(None);
            };
            // This check and admission share the original maintenance/permit
            // gate. Concurrent logical or physical advance cannot slip in.
            match self.prepare_candidate_attempt(
                batch,
                CandidateMode::DeferredMaintenance,
                Some((ticket.head, &view)),
            )? {
                EncryptedPrepare::Admitted(write) => Ok(Some(write)),
                EncryptedPrepare::Pressure(_) => Err(invalid()),
            }
        })?;
        prepared.ok_or(ticket.error)
    }
}

fn fingerprint(batch: &MutationBatch) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.encrypted-prepare-batch.v1");
    hash.update(&(batch.mutations.len() as u64).to_le_bytes());
    for row in &batch.mutations {
        for bytes in [row.resource_id.as_str().as_bytes(), row.type_url.as_bytes()] {
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        hash.update(&row.schema_version.to_le_bytes());
        hash.update(&[match row.operation {
            MutationOperation::Put => 0,
            MutationOperation::Delete => 1,
        }]);
        hash.update(&(row.payload.len() as u64).to_le_bytes());
        hash.update(&row.payload);
    }
    *hash.finalize().as_bytes()
}

pub(super) fn invalid() -> StableError {
    StableError::new(
        "INVALID_PREPARED_WRITE",
        "encrypted pressure continuation owner or batch differs",
    )
}

pub(crate) fn stale() -> StableError {
    StableError {
        code: "STORAGE_PREPARED_STALE".into(),
        message: "encrypted pressure continuation no longer matches its original parent".into(),
        retryable: true,
    }
}
