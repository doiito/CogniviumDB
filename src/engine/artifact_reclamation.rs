//! One acquired all-or-error physical batch before any durable terminal write.
use std::mem::size_of;

use cognivium_common::{MemoryReservation, StableError};
use cognivium_index_api::ArtifactReclamationClaim;
use cognivium_index_artifact_local::MAX_MANIFEST_BYTES;
use cognivium_resource_governor::DeviceIoGovernor;

use super::*;

const MAX_BATCH: usize = 256;

#[derive(Debug)]
struct BoundIdentity {
    key: ArtifactKey,
    digest: Digest,
}

#[derive(Debug)]
pub(super) struct ReclamationBatch<'a> {
    // Owners and heap collections are dropped before their original parent fee.
    claims: Vec<Box<dyn ArtifactReclamationClaim + 'a>>,
    identities: Vec<BoundIdentity>,
    deadline: Deadline,
    device_io: DeviceIoGovernor,
    _memory: MemoryReservation,
}

enum Selection<'a> {
    Index(&'a IndexId, &'a [Generation]),
    Retention(&'a [Generation]),
}

impl<'a> Selection<'a> {
    fn for_operation(operation: &'a IntegrationOperation) -> Option<Self> {
        match operation {
            IntegrationOperation::ReclaimIndexGenerations { reclamation } => {
                Some(Self::Index(&reclamation.index_id, &reclamation.generations))
            }
            IntegrationOperation::ReclaimRetentionGenerations { reclamation } => {
                Some(Self::Retention(&reclamation.generations))
            }
            IntegrationOperation::DiscardFailedRetentionGenerations { discard } => {
                Some(Self::Retention(&discard.generations))
            }
            _ => None,
        }
    }

    fn generations(&self) -> &'a [Generation] {
        match self {
            Self::Index(_, generations) | Self::Retention(generations) => generations,
        }
    }

    fn index_name(&self) -> &str {
        match self {
            Self::Index(id, _) => id.as_str(),
            Self::Retention(_) => retention_runtime::RETENTION_ARTIFACT_INDEX_ID,
        }
    }
}

impl<'a> ReclamationBatch<'a> {
    pub(super) fn prepare_default(
        db: &'a Database,
        operation: &IntegrationOperation,
        seq: u64,
    ) -> Result<Option<Self>> {
        let Some(selection) = Selection::for_operation(operation) else {
            return Ok(None);
        };
        let count = selection.generations().len();
        if count > MAX_BATCH {
            return Err(Error::InvalidInput(
                "artifact reclamation exceeds 256 members".into(),
            ));
        }
        let deadline = db
            .resource_governor
            .device_io()
            .write_operation_deadline(Deadline::after(Duration::from_millis(
                db.resource_governor.config().io.default_wait_millis,
            )))
            .map_err(index_error)?;
        let mut budget = ResourceBudget::new(
            count,
            (MAX_MANIFEST_BYTES as u64 + 1) * count as u64,
            deadline,
        );
        Self::prepare(db, operation, seq, &mut budget).map(Some)
    }

    pub(super) fn prepare(
        db: &'a Database,
        operation: &IntegrationOperation,
        seq: u64,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let selection = Selection::for_operation(operation)
            .ok_or_else(|| Error::InvalidInput("operation is not artifact reclamation".into()))?;
        let count = selection.generations().len();
        if count > MAX_BATCH || budget.remaining_candidates() < count {
            return Err(index_error(StableError::new(
                "BUDGET_EXCEEDED",
                "reclamation candidate budget exceeded",
            )));
        }
        let device_io = db
            .resource_governor
            .device_io()
            .capture_write_operation()
            .map_err(index_error)?;
        let deadline = device_io
            .write_operation_deadline(budget.deadline())
            .map_err(index_error)?;
        // One fixed allocation per Vec. Charges include retained identity
        // strings, Box ownership, two scratch lookup keys and control overhead.
        let per_member = size_of::<BoundIdentity>()
            + size_of::<Box<dyn ArtifactReclamationClaim>>()
            + selection.index_name().len()
            + 70
            + 128;
        let charge = per_member
            .checked_mul(count)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>() + 4096))
            .and_then(|bytes| bytes.checked_add(selection.index_name().len() * 2))
            .ok_or_else(|| {
                index_error(StableError::new(
                    "ARTIFACT_MEMORY_SIZE",
                    "reclamation batch charge overflows",
                ))
            })?;
        let memory = db
            .artifact_store
            .reserve_reclamation_batch_memory(charge)
            .map_err(index_error)?;
        let mut batch = Self {
            claims: bounded_vec(count)?,
            identities: bounded_vec(count)?,
            deadline,
            device_io,
            _memory: memory,
        };
        let index_id = IndexId::parse(selection.index_name()).map_err(index_error)?;
        let state = db.state.read().map_err(lock_error)?;
        if next_sequence(&state)? != seq {
            return Err(Error::Conflict(
                "reclamation sequence changed before admission".into(),
            ));
        }
        retention_catalog::preflight_terminal_transition(
            &state.catalog.retention_catalog,
            operation,
            seq,
        )?;
        if let IntegrationOperation::ReclaimIndexGenerations { reclamation } = operation {
            if reclamation.commit_seq != CommitSeq(seq) {
                return Err(corrupt_message(
                    "index reclamation commit differs from next durable sequence",
                ));
            }
            state
                .catalog
                .index_catalog
                .validate_reclamation(reclamation)
                .map_err(index_error)?;
        }
        let mut collect = |generation, digest: Option<&Digest>| -> Result<()> {
            batch.check_ready()?;
            if let Some(digest) = digest {
                if digest.algorithm != "blake3"
                    || digest.value.len() != 64
                    || !digest
                        .value
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err(corrupt_message(
                        "reclamation binding is not canonical blake3",
                    ));
                }
                batch.identities.push(BoundIdentity {
                    key: ArtifactKey {
                        index_id: index_id.clone(),
                        generation,
                    },
                    digest: digest.clone(),
                });
            }
            Ok(())
        };
        match &selection {
            Selection::Index(id, generations) => state
                .catalog
                .index_catalog
                .visit_selected_bindings(id, generations, &mut collect)
                .map_err(index_error)??,
            Selection::Retention(generations) => state
                .catalog
                .retention_catalog
                .visit_selected_bindings(generations, &mut collect)
                .map_err(index_error)??,
        }
        drop(state);
        budget
            .consume_candidates(count - batch.identities.len())
            .map_err(index_error)?;
        if let Selection::Index(id, generations) = &selection {
            let mut handles = db.retained_indexes.lock().map_err(lock_error)?;
            let mut key = ((*id).clone(), Generation(0));
            // Check every member before evicting any unique volatile cache.
            for generation in *generations {
                key.1 = *generation;
                if handles
                    .get(&key)
                    .is_some_and(|handle| Arc::strong_count(handle) > 1)
                {
                    return Err(Error::Backpressure {
                        code: "ARTIFACT_GENERATION_BUSY".into(),
                        message: "selected index generation has an external runtime reader".into(),
                    });
                }
            }
            for generation in *generations {
                key.1 = *generation;
                handles.remove(&key);
            }
        }
        // No state/Catalog/cache mutex remains across physical I/O.
        for identity in &batch.identities {
            batch.check_ready()?;
            batch.claims.push(
                db.artifact_store
                    .claim_reclamation(&identity.key, &identity.digest, budget)
                    .map_err(index_error)?,
            );
        }
        batch.check_ready()?;
        Ok(batch)
    }

    pub(super) fn check_ready(&self) -> Result<()> {
        self.device_io
            .write_operation_deadline(self.deadline)
            .map_err(index_error)?;
        Ok(())
    }

    pub(super) fn finish(self, db: &Database, cleanup_allowed: bool) -> ArtifactReconcileReport {
        let mut report = ArtifactReconcileReport::default();
        if cleanup_allowed {
            for claim in self.claims {
                match claim.quarantine("durable catalog reclaimed") {
                    Ok(receipt) => {
                        report.quarantined = report.quarantined.saturating_add(1);
                        report.quarantined_bytes =
                            report.quarantined_bytes.saturating_add(receipt.moved_bytes);
                    }
                    Err(_) => report.physical_pending = report.physical_pending.saturating_add(1),
                }
            }
        } else {
            report.physical_pending = self.claims.len() as u64;
        }
        db.metrics
            .index_artifact_quarantines
            .fetch_add(report.quarantined, Ordering::Relaxed);
        db.metrics
            .index_artifact_physical_pending
            .fetch_add(report.physical_pending, Ordering::Relaxed);
        report
    }
}

fn bounded_vec<T>(count: usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values.try_reserve_exact(count).map_err(|_| {
        index_error(StableError::new(
            "ARTIFACT_MEMORY",
            "reclamation collection allocation failed",
        ))
    })?;
    if values.capacity() > count {
        return Err(index_error(StableError::new(
            "ARTIFACT_MEMORY_SIZE",
            "reclamation collection exceeded admitted capacity",
        )));
    }
    Ok(values)
}

#[cfg(test)]
pub(in crate::engine) mod tests;
