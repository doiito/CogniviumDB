//! Borrow only bounded physical authority; retain the original parent fees.
use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, digest, mul, string};
use cognivium_index_catalog::{GenerationArtifact, GenerationRecord, IndexMaintenanceEpoch};

pub(super) struct Candidate {
    pub(super) key: ArtifactKey,
    pub(super) artifact: GenerationArtifact,
    pub(super) binding: EncryptedArtifactPhysicalBinding,
    target_seq: CommitSeq,
    watermark: cognivium_index_api::IndexWatermark,
    retired_at: Option<CommitSeq>,
}
impl Candidate {
    pub(super) fn bytes(id: &IndexId, artifact: &GenerationArtifact) -> Result<usize> {
        let encryption = artifact.encryption.as_deref().ok_or_else(|| {
            Error::IncompatibleFormat(
                "encrypted database catalog contains a plaintext index artifact binding".into(),
            )
        })?;
        let mut bytes = add(string(id.as_str())?, digest(&artifact.manifest_digest)?)?;
        bytes = add(
            bytes,
            allocation(size_of::<
                cognivium_index_catalog::GenerationArtifactEncryption,
            >())?,
        )?;
        add(
            bytes,
            mul(digest(&encryption.encrypted_manifest_digest)?, 2)?,
        )
    }
    pub(super) fn copy(id: &IndexId, record: &GenerationRecord) -> Result<Self> {
        let artifact = record.artifact.as_ref().ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "retired encrypted index generation has no artifact binding".into(),
        })?;
        let binding = super::super::super::encrypted_index_artifact_physical_binding(artifact)?;
        validate_bound_digest(&artifact.manifest_digest)?;
        Ok(Self {
            key: ArtifactKey {
                index_id: id.clone(),
                generation: record.descriptor.generation,
            },
            artifact: artifact.clone(),
            binding,
            target_seq: record.target_seq,
            watermark: record.watermark,
            retired_at: record.retired_at,
        })
    }
    fn matches(&self, record: &GenerationRecord) -> bool {
        record.state == LifecycleState::Retired
            && record.target_seq == self.target_seq
            && record.watermark == self.watermark
            && record.retired_at == self.retired_at
            && record.artifact.as_ref() == Some(&self.artifact)
    }
}

pub(super) struct FreshPlan {
    pub(super) original: Arc<OriginalPlan>,
    pub(super) work: ResourceBudget,
}
pub(super) struct OriginalPlan {
    pub(super) index_id: IndexId,
    pub(super) store: Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    pub(super) candidates: Vec<Candidate>,
    pub(super) retained_by_policy: usize,
    head: u64,
    epoch: IndexMaintenanceEpoch,
    memory: SharedMemoryBudget,
    // Candidate/config/binding data and all external claim collections drop first.
    _planning: MemoryReservation,
}
impl FreshPlan {
    pub(super) fn capture(inner: &Inner, id: &str, request: &IndexReclaimRequest) -> Result<Self> {
        require_commit_owners(inner)?;
        let head = common_ready_head_locked(inner)?;
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let epoch = catalog.maintenance_epoch().map_err(index_error)?;
        let bytes = add(
            add(4096, string(id)?)?,
            allocation(mul(request.max_reclaims, size_of::<Candidate>())?)?,
        )?;
        let mut planning = inner
            .transaction_memory
            .reserve(bytes)
            .map_err(index_error)?;
        let id = IndexId::parse(id).map_err(index_error)?;
        let mut candidates = bounded_vec(request.max_reclaims, "candidate")?;
        let mut retained_by_policy = 0usize;
        let mut retired_seen = 0usize;
        catalog
            .visit_index_generations_reverse(&id, |record| -> Result<()> {
                if record.state != LifecycleState::Retired {
                    return Ok(());
                }
                retired_seen = retired_seen.saturating_add(1);
                let retired_at = record.retired_at.ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "retired encrypted index generation has no retirement commit".into(),
                })?;
                if retired_seen <= request.retain_retired_generations
                    || head.saturating_sub(retired_at.0) < request.minimum_retired_commits
                    || candidates.len() >= request.max_reclaims
                {
                    retained_by_policy = retained_by_policy.saturating_add(1);
                    return Ok(());
                }
                let artifact = record.artifact.as_ref().ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "retired encrypted index generation has no artifact binding".into(),
                })?;
                planning
                    .grow(Candidate::bytes(&id, artifact)?)
                    .map_err(index_error)?;
                candidates.push(Candidate::copy(&id, record)?);
                Ok(())
            })
            .map_err(index_error)??;
        if catalog.maintenance_epoch().map_err(index_error)? != epoch {
            return Err(stale());
        }
        // The original clock starts after selection, before collection admission.
        let work = ResourceBudget::new(
            candidates.len(),
            reclamation_io_bytes(candidates.len())?,
            Deadline::after(Duration::from_millis(
                inner.replayed.config.resources.io.default_wait_millis,
            )),
        );
        #[cfg(test)]
        clock_probe::observe(false, work.deadline());
        let collections = size_of::<PreparedEncryptedArtifactReclamation<'_>>()
            + 2 * size_of::<Generation>()
            + 2 * size_of::<u64>();
        planning
            .grow(add(4096, allocation(mul(candidates.len(), collections)?)?)?)
            .map_err(index_error)?;
        planning
            .grow(allocation(add(
                size_of::<OriginalPlan>(),
                2 * size_of::<usize>(),
            )?)?)
            .map_err(index_error)?;
        Ok(Self {
            original: Arc::new(OriginalPlan {
                index_id: id,
                store: inner.replayed.artifact_store.clone(),
                candidates,
                retained_by_policy,
                head,
                epoch,
                memory: inner.transaction_memory.clone(),
                _planning: planning,
            }),
            work,
        })
    }

    pub(super) fn admit_commit(
        &mut self,
        tenant: &str,
        key: &str,
        digest: &str,
    ) -> Result<crate::engine::encrypted_index_commit::IndexCommitEnvelope> {
        let original = Arc::get_mut(&mut self.original).ok_or_else(|| {
            Error::Conflict("reclamation original capture was shared before admission".into())
        })?;
        let envelope = crate::engine::encrypted_index_commit::IndexCommitEnvelope::reserve(
            &original.memory,
            tenant,
            key,
            digest,
        )?;
        // The original collection charge already covers eligible/record and
        // response vectors. Fund operation/audit/outbox/point-key ID copies
        // before constructing them, from that same original account.
        original
            ._planning
            .grow(mul(string(original.index_id.as_str())?, 8)?)
            .map_err(index_error)?;
        Ok(envelope)
    }
}
impl OriginalPlan {
    pub(super) fn require_current(&self, inner: &Inner) -> Result<()> {
        require_commit_owners(inner)?;
        let catalog = &inner.replayed.state.catalog.index_catalog;
        if common_ready_head_locked(inner)? != self.head
            || !Arc::ptr_eq(&inner.replayed.artifact_store, &self.store)
            || !inner.transaction_memory.shares_account(&self.memory)
            || catalog.maintenance_epoch().map_err(index_error)? != self.epoch
        {
            return Err(stale());
        }
        for candidate in &self.candidates {
            let matches = catalog
                .visit_generation(
                    &candidate.key.index_id,
                    candidate.key.generation,
                    |record| Ok::<_, Error>(candidate.matches(record)),
                )
                .map_err(index_error)?
                .ok_or_else(stale)??;
            if !matches {
                return Err(stale());
            }
        }
        Ok(())
    }
}

pub(super) fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_INDEX_RECLAIM_STALE".into(),
        message: "encrypted reclamation parent changed while preparing physical claims".into(),
    }
}
