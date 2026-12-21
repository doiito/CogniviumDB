//! WAL-derived logical objects. Storage owns MVCC; this module owns domain
//! identity, normalized payloads and the API's observed history boundaries.
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_storage_api::{PointBatchOptions, SnapshotReader};

/// Only normalized bodies the Retention verifier can read, never an unrelated
/// Observation, Memory or management envelope. Keep the private type URLs here.
pub(in crate::engine) fn retention_verification_payload_bound(
    batch: &cognivium_storage_api::MutationBatch,
) -> usize {
    batch
        .mutations
        .iter()
        .filter(|row| {
            row.operation == cognivium_storage_api::MutationOperation::Put
                && [
                    ResourceObject::TYPE_URL,
                    Claim::TYPE_URL,
                    Evidence::TYPE_URL,
                ]
                .contains(&row.type_url.as_str())
        })
        .map(|row| row.payload.len())
        .max()
        .unwrap_or(0)
}

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod bench;
mod durable;
mod durable_point;
mod evidence_point;
pub(in crate::engine) use evidence_point::{EvidencePointRead, point_plan as evidence_point_plan};
mod claim_points;
mod format;
mod identity;
#[cfg(test)]
mod memory_tests;
mod migration;
mod paired;
pub use paired::migration::{
    BgeM3ProjectionFormat, BgeM3ProjectionMigration, BgeM3ProjectionProgress,
};
mod query_audit;
mod read;
mod repository;
mod resource_points;
mod review_directory;
mod security_history;
pub use security_history::SecurityHistoryBackfillReport;
pub(in crate::engine) use security_history::append as append_security_history;
pub(in crate::engine) use security_history::rebuild as rebuild_security_history;
pub(in crate::engine) use security_history::{SecurityHistoryLink, ensure_security_history};
#[cfg(test)]
mod tests;
mod typed;
mod write;

pub(in crate::engine) use format::OBSERVATION_FRAME_BYTES;
pub(in crate::engine) use format::ProjectionSourceDigest as AuthorityProjectionSourceDigest;
use format::*;
pub(in crate::engine) use identity::ObjectIdentity;
pub(in crate::engine) use identity::key_digest as object_identity_key;
#[cfg(test)]
pub(in crate::engine) use identity::tests::populate_all as populate_business_identity_fixture;
pub(in crate::engine) use identity::verify_current_coverage as verify_identity_coverage;
pub(super) use migration::{
    MigrationEventShape, migrate, migrate_at_deadline, needs_migration, validate_captured_coverage,
    validate_coverage, validate_history as validate_migration_history,
};
pub(in crate::engine) use read::LocalAuthoritySnapshot;
pub(in crate::engine) use read::authority_read_error;
#[cfg(test)]
pub(in crate::engine) use read::{evidence_payload_read_attempts, with_evidence_read_hook};
#[cfg(test)]
pub(in crate::engine) fn test_evidence_payload_bytes(value: &Evidence) -> Result<usize> {
    Ok(object_mutation(value)?.payload.len())
}
#[cfg(test)]
pub(in crate::engine) use read::{observation_decode_calls, observation_point_calls};
pub(super) use repository::{
    AuthorityClaimVisitor, AuthorityDurableBytesVisitor, AuthorityDurableRecordVisitor,
    AuthorityEvidenceBatchVisitor, AuthorityEvidenceVisitor, AuthorityIndexClaimVisitor,
    AuthorityIndexMemoryVisitor, AuthorityIndexResourceVisitor, AuthorityReadSnapshot,
    AuthorityRepository, AuthorityResourceVisitor, AuthorityRetrievalClaimVisitor,
    AuthorityRetrievalContradictionVisitor, AuthorityRetrievalEvidenceVisitor,
};
pub(in crate::engine) use review_directory::{
    ReviewDirectoryCursor, ReviewDirectoryEventShape, ReviewDirectoryPage, ReviewDirectoryRequest,
    VerifiedReviewDirectoryPrefix, WriteProjection, backfill_encrypted_review_directory,
    backfill_review_directory, review_directory_needs_backfill,
};
pub(in crate::engine) use typed::{
    CLAIM_SCHEMA_ID, RESOURCE_SCHEMA_ID, TENANT_FIELD_ID, authority_candidate_key_space,
    register_authority_typed_columns,
};
pub(super) use write::append_projection;

pub(super) struct PreparedStorageRecord<'a> {
    storage: cognivium_storage_local::OnlineWrite<'a>,
    history: Option<state::HistoryDirectoryAdmission>,
    observation: Option<state::ObservationAdmission>,
    evidence: Option<state::EvidenceAdmission>,
    retention: Option<retention_runtime::RetentionCommitAdmission<'a>>,
}

impl Database {
    pub(super) fn prepare_storage_record(
        &self,
        record: &DurableRecord,
    ) -> Result<PreparedStorageRecord<'_>> {
        self.prepare_storage_record_with_history(record, None)
    }
    pub(super) fn prepare_storage_record_with_history(
        &self,
        record: &DurableRecord,
        link: Option<SecurityHistoryLink>,
    ) -> Result<PreparedStorageRecord<'_>> {
        self.prepare_storage_record_context(record, link, None)
    }

    pub(super) fn prepare_storage_record_until(
        &self,
        record: &DurableRecord,
        deadline: Deadline,
    ) -> Result<PreparedStorageRecord<'_>> {
        self.prepare_storage_record_context(record, None, Some(deadline))
    }

    pub(super) fn prepare_storage_record_context(
        &self,
        record: &DurableRecord,
        link: Option<SecurityHistoryLink>,
        deadline: Option<Deadline>,
    ) -> Result<PreparedStorageRecord<'_>> {
        let encoded = wal::validate_record_size(record)?;
        validate_record_recovery_memory(
            record,
            encoded,
            self.config.wal.recovery_memory_hard_bytes,
        )?;
        let state = self.state.read().map_err(lock_error)?;
        let head = state.commit_seq;
        let observation = match record {
            DurableRecord::Knowledge(record) => Some(
                state
                    .knowledge
                    .observations
                    .prepare(head, record, deadline)?,
            ),
            _ => None,
        };
        let evidence = match record {
            DurableRecord::Knowledge(record) => {
                state.knowledge.evidence.prepare(head, record, deadline)?
            }
            _ => None,
        };
        let history = state
            .knowledge
            .reserve_history_admission(history_admission::appended_versions(record)?)?;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "authority storage requires recovery before another commit".into(),
            ));
        }
        let authority = AuthorityRepository::capture_authority(&self.storage, head, head)?;
        drop(state);
        let _history_owner = link
            .map(|_| self.resource_governor.retained_memory().reserve(4096))
            .transpose()
            .map_err(storage_error)?;
        let mut batch = persistence::owned_storage_record_batch_until(
            record,
            true,
            authority.as_ref(),
            self.resource_governor.retained_memory(),
            deadline,
        )?;
        if let Some(link) = link {
            let mut source = authority.projection_source()?;
            source.append_record(record)?;
            security_history::append(batch.batch_mut()?, link, Some(source.digest()))?;
        }
        let original_bound = if self.device_io_runtime.binary_bge_m3_projections {
            let batch = batch.batch_mut()?;
            let bound = retention_verification_payload_bound(batch);
            paired::pack_batch(
                batch,
                &self.config,
                self.resource_governor.retained_memory(),
                deadline,
            )?;
            bound
        } else {
            0
        };
        let final_batch = batch.batch()?;
        let prepared = self
            .storage
            .prepare_online(final_batch)
            .map_err(storage_error)?;
        if prepared.commit_seq().0 != record.commit_seq() {
            return Err(Error::Conflict(
                "prepared storage sequence does not match the durable record".into(),
            ));
        }
        let retention = self.retention_runtime.prepare_commit(
            record,
            authority,
            || original_bound.max(retention_verification_payload_bound(final_batch)),
            deadline,
        )?;
        Ok(PreparedStorageRecord {
            storage: prepared,
            history,
            observation,
            evidence,
            retention,
        })
    }

    pub(super) fn publish_prepared_record(
        &self,
        prepared: PreparedStorageRecord<'_>,
        seq: u64,
    ) -> Result<()> {
        if let Some(observation) = prepared.observation {
            let installed = self
                .state
                .write()
                .map_err(lock_error)?
                .knowledge
                .observations
                .install(observation);
            if let Err(error) = installed {
                self.metrics.ready.store(false, Ordering::Release);
                return Err(error);
            }
        }
        if let Some(evidence) = prepared.evidence {
            let installed = self
                .state
                .write()
                .map_err(lock_error)?
                .knowledge
                .evidence
                .install(evidence);
            if let Err(error) = installed {
                self.metrics.ready.store(false, Ordering::Release);
                return Err(error);
            }
        }
        if let Some(history) = prepared.history {
            let installed = self
                .state
                .write()
                .map_err(lock_error)?
                .knowledge
                .install_history_admission(history);
            if let Err(error) = installed {
                self.metrics.ready.store(false, Ordering::Release);
                return Err(error);
            }
        }
        if prepared
            .storage
            .publish(CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            })
            .is_err()
        {
            // The WAL is already durable. Recovery must replay this committed
            // transaction; strict authority reads reject the lagging storage.
            self.metrics.ready.store(false, Ordering::Release);
        }
        if let Some(retention) = prepared.retention {
            retention.install(seq)?;
        }
        Ok(())
    }
}
