//! WAL-derived logical objects. Storage owns MVCC; this module owns domain
//! identity, normalized payloads and the API's observed history boundaries.
use super::*;
use cognivium_storage_api::{PointBatchOptions, PreparedWrite, SnapshotReader};

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod bench;
mod durable;
mod durable_point;
mod format;
mod migration;
mod read;
mod repository;
#[cfg(test)]
mod tests;
mod typed;
mod write;

pub(in crate::engine) use format::ProjectionSourceDigest as AuthorityProjectionSourceDigest;
use format::*;
pub(super) use migration::{MigrationEventShape, migrate, needs_migration, validate_coverage};
pub(in crate::engine) use read::LocalAuthoritySnapshot;
pub(super) use repository::{
    AuthorityClaimVisitor, AuthorityDurableBytesVisitor, AuthorityDurableRecordVisitor,
    AuthorityEvidenceVisitor, AuthorityReadSnapshot, AuthorityRepository, AuthorityResourceVisitor,
};
pub(in crate::engine) use typed::{
    CLAIM_SCHEMA_ID, RESOURCE_SCHEMA_ID, TENANT_FIELD_ID, authority_candidate_key_space,
    register_authority_typed_columns,
};
pub(super) use write::append_projection;

impl Database {
    pub(super) fn prepare_storage_record(
        &self,
        record: &DurableRecord,
    ) -> Result<Box<dyn PreparedWrite>> {
        wal::validate_record_size(record)?;
        let state = self.state.read().map_err(lock_error)?;
        let head = state.commit_seq;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "authority storage requires recovery before another commit".into(),
            ));
        }
        let authority = AuthorityRepository::capture_authority(&self.storage, head, head)?;
        drop(state);
        let prepared = self
            .storage
            .prepare(&storage_record_batch(record, true, authority.as_ref())?)
            .map_err(storage_error)?;
        if prepared.commit_seq().0 != record.commit_seq() {
            return Err(Error::Conflict(
                "prepared storage sequence does not match the durable record".into(),
            ));
        }
        Ok(prepared)
    }

    pub(super) fn publish_prepared_record(&self, prepared: Box<dyn PreparedWrite>, seq: u64) {
        if self
            .storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .is_err()
        {
            // The WAL is already durable. Recovery must replay this committed
            // transaction; strict authority reads reject the lagging storage.
            self.metrics.ready.store(false, Ordering::Release);
        }
    }
}
