//! Retain the original build fee until both its ticket and cleanup owner end.
use super::*;
use crate::engine::encrypted_index_commit::IndexCommitEnvelope;
use crate::engine::initialization::{
    encrypted_index_artifact_error, validate_encrypted_index_artifact_binding,
};

/// Metadata is admitted by the caller before invoking the real producer again.
#[cfg(test)]
pub(in crate::engine) fn competing_publication_record_for_test(
    original: &IntegrationRecord,
) -> Result<DurableRecord> {
    let IntegrationOperation::PublishIndexGeneration { generation } = &original.operation else {
        return Err(Error::InvalidInput(
            "replay probe requires a native publication".into(),
        ));
    };
    Ok(publication_record(
        &original.tenant_id,
        &original.idempotency_key,
        original
            .request_digest
            .clone()
            .ok_or_else(|| Error::InvalidInput("native digest missing".into()))?,
        generation.clone(),
        CommitSeq(original.commit_seq),
    ))
}

struct PublicationCharge {
    account: SharedMemoryBudget,
    _fee: MemoryReservation,
}

#[derive(Clone)]
pub(in crate::engine) struct PublicationPlanning(Arc<PublicationCharge>);

pub(in crate::engine) struct PlannedPublication<'a> {
    artifact: Option<PreparedEncryptedArtifactPublication<'a>>,
    // The receipt/cleanup must end before the last original fee is refunded.
    planning: PublicationPlanning,
}

pub(in crate::engine) struct PublicationRecordParts {
    generation: GenerationRecord,
    request_digest: String,
}

fn shared_owner_bytes() -> Result<usize> {
    allocation(add(
        std::mem::size_of::<PublicationCharge>(),
        2 * std::mem::size_of::<usize>(),
    )?)
}

impl PublicationPlanning {
    pub(in crate::engine) fn account(&self) -> &SharedMemoryBudget {
        &self.0.account
    }
    fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<'a> ReadyEncryptedExternalGeneration<'a> {
    /// All fallible work happens while the caller still owns this Ready in an
    /// outer Option. Any rejection releases the temporary reader first.
    pub(in crate::engine) fn admit_publication_commit(
        &mut self,
        state: &State,
        memory: &SharedMemoryBudget,
        tenant: &str,
        key: &str,
        opened: OpenedBuiltGeneration,
    ) -> Result<IndexCommitEnvelope> {
        self.validate_current(state, memory)?;
        let artifact = self.generation.artifact.as_ref().expect("Ready artifact");
        let encryption = artifact.encryption.as_deref().expect("encrypted Ready");
        if opened.logical_manifest_digest != artifact.manifest_digest
            || opened.physical.format_version() != encryption.format_version
            || opened.physical.encrypted_manifest_digest() != &encryption.encrypted_manifest_digest
        {
            return Err(Error::Conflict(
                "encrypted build opened a different receipt binding".into(),
            ));
        }
        let index = opened.index;
        let commit_seq = CommitSeq(next_sequence(state)?);
        prepare_index_catalog_transition(
            state,
            &self.generation,
            index.as_ref(),
            commit_seq,
            None,
        )?;
        if index.descriptor() != &self.generation.descriptor
            || index.watermark().delta_seq != commit_seq
        {
            return Err(Error::Conflict(
                "encrypted built generation did not reach its commit frontier".into(),
            ));
        }
        index.verify().map_err(index_error)?;
        self.generation.target_seq = commit_seq;
        self.generation.watermark = index.watermark();
        drop(index);
        let envelope = IndexCommitEnvelope::reserve(memory, tenant, key, &self.request_digest)?;
        self._planning
            .grow(shared_owner_bytes()?)
            .map_err(index_error)?;
        Ok(envelope)
    }

    /// Called only after admission. Install the returned publication outside
    /// Engine before constructing Integration/Audit/Outbox or the final ticket.
    pub(in crate::engine) fn into_publication_parts(
        self,
    ) -> (PublicationRecordParts, PlannedPublication<'a>) {
        let planning = PublicationPlanning(Arc::new(PublicationCharge {
            account: self.memory,
            _fee: self._planning,
        }));
        (
            PublicationRecordParts {
                generation: self.generation,
                request_digest: self.request_digest,
            },
            PlannedPublication {
                artifact: Some(self.publication),
                planning,
            },
        )
    }

    pub(in crate::engine) fn catalog_owns_publication(&self, state: &State) -> Result<bool> {
        catalog_owns(state, self.publication.receipt())
    }

    pub(in crate::engine) fn begin_catalog_commit(self) {
        self.publication.begin_catalog_commit();
    }

    pub(in crate::engine) fn quarantine_publication(self, reason: &str) -> Result<()> {
        self.publication
            .quarantine(reason)
            .map(|_| ())
            .map_err(encrypted_index_artifact_error)
    }
}

impl PublicationRecordParts {
    pub(in crate::engine) fn into_record(self, tenant: &str, key: &str) -> DurableRecord {
        let commit_seq = self.generation.target_seq;
        publication_record(
            tenant,
            key,
            self.request_digest,
            self.generation,
            commit_seq,
        )
    }
}

impl PlannedPublication<'_> {
    pub(in crate::engine) fn planning(&self) -> PublicationPlanning {
        self.planning.clone()
    }
    pub(in crate::engine) fn validate_original(
        &self,
        original: &PublicationPlanning,
    ) -> Result<()> {
        if self.artifact.is_none() || !self.planning.same_owner(original) {
            return Err(Error::Conflict(
                "encrypted publication lost its original owner".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::engine) fn receipt(
        &self,
    ) -> &cognivium_index_artifact_local::EncryptedArtifactPublicationReceipt {
        self.artifact
            .as_ref()
            .expect("uncommitted publication")
            .receipt()
    }
    pub(in crate::engine) fn catalog_owns_publication(&self, state: &State) -> Result<bool> {
        catalog_owns(state, self.receipt())
    }
    pub(in crate::engine) fn begin_catalog_commit(&mut self) {
        self.artifact
            .take()
            .expect("validated publication")
            .begin_catalog_commit();
    }
    pub(in crate::engine) fn quarantine(&mut self, reason: &str) -> Result<()> {
        if let Some(artifact) = self.artifact.take() {
            artifact
                .quarantine(reason)
                .map_err(encrypted_index_artifact_error)?;
        }
        Ok(())
    }
}

fn catalog_owns(
    state: &State,
    receipt: &cognivium_index_artifact_local::EncryptedArtifactPublicationReceipt,
) -> Result<bool> {
    let key = &receipt.logical_body().seed.key;
    state
        .catalog
        .index_catalog
        .visit_generation(&key.index_id, key.generation, |generation| {
            let Some(artifact) = generation.artifact.as_ref() else {
                return Ok::<_, Error>(false);
            };
            if artifact.encrypted_manifest_digest() != Some(receipt.encrypted_manifest_digest()) {
                return Ok(false);
            }
            validate_encrypted_index_artifact_binding(
                receipt.logical_body(),
                receipt.logical_manifest_digest(),
                generation,
                artifact,
            )?;
            Ok(true)
        })
        .map_err(index_error)?
        .transpose()
        .map(|owned| owned.unwrap_or(false))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn original(memory: &SharedMemoryBudget) -> Result<PublicationPlanning> {
        let mut fee = memory.reserve(4096).map_err(index_error)?;
        fee.grow(shared_owner_bytes()?).map_err(index_error)?;
        Ok(PublicationPlanning(Arc::new(PublicationCharge {
            account: memory.clone(),
            _fee: fee,
        })))
    }

    #[test]
    fn publication_original_fee_survives_both_consumers_exact_short_parent_and_unwind() {
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let cleanup = original(&parent).unwrap();
        let charge = parent.usage().used;
        let ticket = cleanup.clone();
        assert!(cleanup.same_owner(&ticket) && ticket.account().shares_account(&parent));
        assert_eq!(parent.usage().used, charge);
        drop(ticket);
        assert_eq!(parent.usage().used, charge);
        drop(cleanup);
        assert_eq!(parent.usage().used, 0);
        let exact = parent.child(charge);
        let ticket = original(&exact).unwrap();
        let cleanup = ticket.clone();
        drop(ticket);
        assert_eq!(exact.usage().used, charge);
        drop(cleanup);
        assert_eq!(parent.usage().used, 0);
        let short = parent.child(charge - 1);
        assert!(original(&short).is_err());
        assert_eq!(short.usage().used, 0);
        let pressure = parent.reserve(parent.usage().limit - charge + 1).unwrap();
        assert!(original(&exact).is_err());
        assert_eq!(exact.usage().used, 0);
        drop(pressure);
        let cleanup = original(&exact).unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ticket = cleanup.clone();
                panic!("publication WAL preparation unwinds before external cleanup");
            }))
            .is_err()
        );
        assert_eq!(exact.usage().used, charge);
        drop(cleanup);
        assert_eq!(parent.usage().used, 0);
    }
}
