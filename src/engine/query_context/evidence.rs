//! Internal payload adapter; callers authorize source, target and edge first.
use super::*;
use cognivium_storage_api::TypeScanOptions;

/// A continuation keeps its original reader pin, not a recapture at the same seq.
pub(in crate::engine) struct GovernedEvidenceRead<'a> {
    pub snapshot: Option<(u64, &'a dyn authority::AuthorityReadSnapshot)>,
    pub tenant: &'a str,
    pub ids: &'a [String],
    pub deadline: Deadline,
}

impl SecurityQueryContext {
    pub(in crate::engine) fn visit_governed_evidence(
        &mut self,
        database: &Database,
        tenant: &str,
        ids: &[String],
        operation_deadline: Deadline,
        visitor: &mut authority::AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        self.visit_governed_evidence_from(
            database,
            GovernedEvidenceRead {
                snapshot: None,
                tenant,
                ids,
                deadline: operation_deadline,
            },
            visitor,
        )
    }

    pub(in crate::engine) fn visit_governed_evidence_from(
        &mut self,
        database: &Database,
        read: GovernedEvidenceRead<'_>,
        visitor: &mut authority::AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        let witness = self.witness.clone();
        if read.tenant != witness.principal.tenant
            || read
                .snapshot
                .is_some_and(|(snapshot, _)| snapshot != self.snapshot)
        {
            return Err(Error::Forbidden);
        }
        scoped(&witness.io, || {
            witness.verify(database)?;
            let options = TypeScanOptions {
                deadline: read.deadline.min(witness.deadline),
                work: self.work.shared().clone(),
            };
            options
                .deadline
                .check()
                .map_err(authority::authority_read_error)?;
            let captured;
            let reader = if let Some((_, reader)) = read.snapshot {
                reader
            } else {
                captured = authority::AuthorityRepository::capture_authority(
                    &database.storage,
                    witness.authorization_head,
                    self.snapshot,
                )?;
                captured.as_ref()
            };
            reader.visit_evidence_batch_bounded(
                read.tenant,
                read.ids,
                self.maximum_payload_bytes,
                &options,
                &self.memory,
                visitor,
            )?;
            witness.verify(database)
        })
    }
}
