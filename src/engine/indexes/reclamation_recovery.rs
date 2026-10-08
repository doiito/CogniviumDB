//! Catalog-authorized recovery; an absent source needs a real durable barrier.
use super::*;
use cognivium_common::StableError;
use cognivium_index_api::ArtifactReclamationOutcome;
use cognivium_index_artifact_local::MAX_MANIFEST_BYTES;

pub(in crate::engine) fn reconcile_reclaimed_artifacts(
    state: &State,
    artifact_store: &dyn ArtifactStore,
    index_id: Option<&IndexId>,
    mode: IndexStartupMode,
    deadline: Deadline,
) -> cognivium_common::Result<ArtifactReconcileReport> {
    reconcile_reclaimed_artifacts_except(state, artifact_store, index_id, mode, None, deadline)
}

pub(super) fn reconcile_reclaimed_artifacts_except(
    state: &State,
    artifact_store: &dyn ArtifactStore,
    index_id: Option<&IndexId>,
    mode: IndexStartupMode,
    excluded_commit: Option<CommitSeq>,
    deadline: Deadline,
) -> cognivium_common::Result<ArtifactReconcileReport> {
    // Historical selection remains a full Catalog clone until the separate
    // borrowed-page coordinator is wired. Do not claim globally bounded debt.
    let mut records = state.catalog.index_catalog.all_records()?;
    records.retain(|record| {
        record.state == LifecycleState::Reclaimed
            && record.artifact.is_some()
            && index_id.is_none_or(|id| id == &record.descriptor.id)
            && excluded_commit.is_none_or(|seq| record.reclaimed_at != Some(seq))
    });
    let mut report = ArtifactReconcileReport::default();
    if records.is_empty() {
        return Ok(report);
    }
    if mode == IndexStartupMode::ImmutableReplica {
        for record in records {
            let key = ArtifactKey {
                index_id: record.descriptor.id,
                generation: record.descriptor.generation,
            };
            if artifact_store.contains(&key)? {
                return Err(StableError::new(
                    "INDEX_RECLAIMED_ARTIFACT_PRESENT",
                    "immutable replica contains a catalog-reclaimed index artifact",
                ));
            }
        }
        return Ok(report);
    }
    let count = u64::try_from(records.len())
        .map_err(|_| StableError::new("ARTIFACT_LIMIT", "recovery count overflows"))?;
    let io_bytes = (MAX_MANIFEST_BYTES as u64 + 1)
        .checked_mul(count)
        .ok_or_else(|| StableError::new("ARTIFACT_LIMIT", "recovery I/O charge overflows"))?;
    let mut budget = ResourceBudget::new(records.len(), io_bytes, deadline);
    let mut recovery = match artifact_store.begin_reclamation_recovery(&mut budget) {
        Ok(recovery) => recovery,
        Err(_) => {
            // No per-member fallback can prove the missing-source sync debt.
            report.physical_pending = count;
            return Ok(report);
        }
    };
    for record in records {
        let key = ArtifactKey {
            index_id: record.descriptor.id,
            generation: record.descriptor.generation,
        };
        let artifact = record.artifact.expect("selected durable artifact identity");
        match recovery.reconcile(&key, &artifact.manifest_digest, "catalog reclaimed") {
            Ok(ArtifactReclamationOutcome::Quarantined(receipt)) => {
                report.quarantined = report.quarantined.saturating_add(1);
                report.quarantined_bytes =
                    report.quarantined_bytes.saturating_add(receipt.moved_bytes);
            }
            Ok(ArtifactReclamationOutcome::AbsentAfterBarrier) => {}
            Err(_) => report.physical_pending = report.physical_pending.saturating_add(1),
        }
    }
    Ok(report)
}
