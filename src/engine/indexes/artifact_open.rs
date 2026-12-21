use super::*;

/// Keeps immutable-artifact validation distinct from mutable catch-up work.
/// Only failures in the first phase may justify moving a catalog-bound artifact.
pub(in crate::engine) enum PersistentOpenFailure {
    Artifact(Error),
    CatchUp { error: Error, reason_code: String },
}

impl PersistentOpenFailure {
    pub(super) fn should_quarantine(&self) -> bool {
        matches!(self, Self::Artifact(error) if !is_index_memory_pressure(error))
    }

    pub(super) fn is_memory_pressure(&self) -> bool {
        match self {
            Self::Artifact(error) | Self::CatchUp { error, .. } => is_index_memory_pressure(error),
        }
    }

    /// A verified artifact may still outrun its bounded mutable delta overlay.
    /// That is a degraded index, not a corrupted immutable replica namespace.
    pub(super) fn permits_immutable_degradation(&self) -> bool {
        matches!(self, Self::CatchUp { reason_code, .. } if reason_code == "INDEX_DELTA_LIMIT")
    }

    pub(super) fn reason_code(&self) -> &str {
        match self {
            Self::CatchUp { reason_code, .. } => reason_code,
            Self::Artifact(_) => "INDEX_OPEN_FAILED",
        }
    }

    pub(in crate::engine) fn into_error(self) -> Error {
        match self {
            Self::Artifact(error) | Self::CatchUp { error, .. } => error,
        }
    }
}

pub(in crate::engine) fn open_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
    require_sparse_runtime(generation, learned_sparse_runtime)?;
    let index = open_verified_artifact_generation(
        state.commit_seq,
        registry,
        artifact_store,
        index_memory,
        generation,
    )
    .map_err(PersistentOpenFailure::Artifact)?;
    finish_persistent_generation(state, generation, index, learned_sparse_runtime)
}

#[allow(dead_code)] // Production encrypted runtime wiring follows this verified bridge.
pub(in crate::engine) fn open_encrypted_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    index_id: &IndexId,
    generation: Generation,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
    let generation = state
        .catalog
        .index_catalog
        .get(index_id, generation)
        .map_err(index_error)
        .map_err(PersistentOpenFailure::Artifact)?
        .ok_or_else(|| {
            PersistentOpenFailure::Artifact(Error::Conflict(
                "encrypted index generation is absent from the authenticated catalog".into(),
            ))
        })?;
    if !matches!(
        generation.state,
        LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
    ) {
        return Err(PersistentOpenFailure::Artifact(corrupt_message(
            "encrypted index generation is not live",
        )));
    }
    open_bound_encrypted_persistent_generation(
        state,
        registry,
        artifact_store,
        index_memory,
        &generation,
        learned_sparse_runtime,
    )
}

/// Receipt-authorized immutable open, deliberately independent of State.
pub(in crate::engine) fn prepare_publication_artifact_open<'a>(
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &'a GenerationRecord,
    publication: &cognivium_index_artifact_local::PreparedEncryptedArtifactPublication<'_>,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<OpenedEncryptedGeneration<'a>, PersistentOpenFailure> {
    if generation.state != LifecycleState::Ready {
        return Err(PersistentOpenFailure::Artifact(corrupt_message(
            "prepared encrypted index generation is not ready",
        )));
    }
    let binding = generation.artifact.as_ref().ok_or_else(|| {
        PersistentOpenFailure::Artifact(corrupt_message(
            "prepared encrypted index generation has no artifact binding",
        ))
    })?;
    let receipt = publication.receipt();
    if binding.encrypted_manifest_digest() != Some(receipt.encrypted_manifest_digest()) {
        return Err(PersistentOpenFailure::Artifact(corrupt_message(
            "prepared encrypted index outer digest differs from its receipt",
        )));
    }
    crate::engine::initialization::validate_encrypted_index_artifact_binding(
        receipt.logical_body(),
        receipt.logical_manifest_digest(),
        generation,
        binding,
    )
    .map_err(PersistentOpenFailure::Artifact)?;
    prepare_catalog_artifact_open(
        registry,
        artifact_store,
        index_memory,
        generation,
        learned_sparse_runtime,
    )
}

/// One actual authenticated artifact handle bound to the original borrowed
/// generation. It cannot be cloned or installed before State catch-up.
pub(in crate::engine) struct OpenedEncryptedGeneration<'a> {
    generation: &'a GenerationRecord,
    index: Arc<dyn MutableIndex>,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
}

/// Retains the actual reader for lock-free destruction. It grants no query,
/// installation or access to the handle before State catch-up has completed.
pub(in crate::engine) struct OpenedGenerationDropOwner {
    _index: Arc<dyn MutableIndex>,
}

impl OpenedEncryptedGeneration<'_> {
    pub(in crate::engine) fn generation(&self) -> &GenerationRecord {
        self.generation
    }
    pub(in crate::engine) fn retain_drop_owner(&self) -> OpenedGenerationDropOwner {
        OpenedGenerationDropOwner {
            _index: self.index.clone(),
        }
    }
    pub(in crate::engine) fn finish(
        self,
        state: &State,
    ) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
        finish_persistent_generation(
            state,
            self.generation,
            self.index,
            self.learned_sparse_runtime,
        )
    }
}

pub(in crate::engine) fn open_bound_encrypted_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
    prepare_catalog_artifact_open(
        registry,
        artifact_store,
        index_memory,
        generation,
        learned_sparse_runtime,
    )?
    .finish(state)
}

/// Catalog-bound immutable open with no State borrow or Engine guard.
pub(in crate::engine) fn prepare_catalog_artifact_open<'a>(
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &'a GenerationRecord,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<OpenedEncryptedGeneration<'a>, PersistentOpenFailure> {
    prepare_encrypted_artifact_open(
        registry,
        artifact_store,
        index_memory,
        generation,
        None,
        learned_sparse_runtime,
    )
}

/// A receipt-authorized replacement open. It deliberately has no State borrow.
pub(in crate::engine) fn prepare_rebinding_artifact_open<'a>(
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &'a GenerationRecord,
    receipt: &cognivium_index_artifact_local::EncryptedArtifactReencryptionCandidateReceipt,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<OpenedEncryptedGeneration<'a>, PersistentOpenFailure> {
    let artifact = generation.artifact.as_ref().ok_or_else(|| {
        PersistentOpenFailure::Artifact(corrupt_message(
            "encrypted replacement has no original artifact",
        ))
    })?;
    let original =
        crate::engine::initialization::encrypted_index_artifact_physical_binding(artifact)
            .map_err(PersistentOpenFailure::Artifact)?;
    if generation.state != LifecycleState::Active
        || receipt.source_binding() != &original
        || receipt.logical_manifest_digest() != &artifact.manifest_digest
    {
        return Err(PersistentOpenFailure::Artifact(corrupt_message(
            "encrypted replacement receipt differs from original generation",
        )));
    }
    prepare_encrypted_artifact_open(
        registry,
        artifact_store,
        index_memory,
        generation,
        Some(receipt.replacement_binding()),
        learned_sparse_runtime,
    )
}

fn prepare_encrypted_artifact_open<'a>(
    registry: &IndexRegistry,
    artifact_store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &'a GenerationRecord,
    replacement: Option<&cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding>,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<OpenedEncryptedGeneration<'a>, PersistentOpenFailure> {
    validate_index_generation(generation).map_err(PersistentOpenFailure::Artifact)?;
    let provider = registry
        .provider(&generation.descriptor.provider)
        .map_err(index_error)
        .map_err(PersistentOpenFailure::Artifact)?;
    validate_encrypted_provider_generation(provider.as_ref(), generation)
        .map_err(PersistentOpenFailure::Artifact)?;
    require_sparse_runtime(generation, learned_sparse_runtime)?;
    let binding = generation.artifact.as_ref().ok_or_else(|| {
        PersistentOpenFailure::Artifact(corrupt_message(
            "encrypted index generation has no artifact binding",
        ))
    })?;
    if binding.encryption.is_none() {
        return Err(PersistentOpenFailure::Artifact(corrupt_message(
            "encrypted index generation has no outer manifest binding",
        )));
    }
    let physical_binding = match replacement {
        Some(binding) => binding.clone(),
        None => crate::engine::initialization::encrypted_index_artifact_physical_binding(binding)
            .map_err(PersistentOpenFailure::Artifact)?,
    };
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let artifact = artifact_store
        .open_range_bound(&key, &physical_binding)
        .map_err(crate::engine::initialization::encrypted_index_artifact_error)
        .map_err(PersistentOpenFailure::Artifact)?;
    crate::engine::initialization::validate_encrypted_index_artifact_binding(
        &artifact.manifest.body,
        &artifact.manifest.manifest_digest,
        generation,
        binding,
    )
    .map_err(PersistentOpenFailure::Artifact)?;
    let index = index_memory
        .open_range(
            provider.as_ref(),
            generation.descriptor.clone(),
            &generation.provider_config,
            artifact,
        )
        .map_err(index_error)
        .map_err(PersistentOpenFailure::Artifact)?;
    Ok(OpenedEncryptedGeneration {
        generation,
        index,
        learned_sparse_runtime,
    })
}

fn validate_encrypted_provider_generation(
    provider: &dyn IndexProvider,
    generation: &GenerationRecord,
) -> Result<()> {
    index_domain(&generation.descriptor.id, &generation.descriptor.provider)?;
    if provider.provider_id() != generation.descriptor.provider
        || provider.artifact_open_mode() != ArtifactOpenMode::VerifiedRange
        || provider
            .validate(&generation.provider_config)
            .map_err(index_error)?
            != generation.descriptor.config_digest
        || provider
            .capabilities_for_format(generation.descriptor.format)
            .map_err(index_error)?
            != generation.descriptor.capabilities
    {
        return Err(corrupt_message(
            "encrypted index provider identity, config, format, or open mode is invalid",
        ));
    }
    Ok(())
}

fn require_sparse_runtime(
    generation: &GenerationRecord,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<(), PersistentOpenFailure> {
    if generation.descriptor.id.as_str() != "claim-sparse" {
        return Ok(());
    }
    let runtime = learned_sparse_runtime.ok_or_else(|| PersistentOpenFailure::CatchUp {
        error: Error::IncompatibleFormat(
            "active claim-sparse generation requires its exact model runtime".into(),
        ),
        reason_code: "SPARSE_RUNTIME_UNAVAILABLE".into(),
    })?;
    runtime
        .require_provider_config(&generation.provider_config)
        .map_err(sparse_catch_up_failure)
}

fn finish_persistent_generation(
    state: &State,
    generation: &GenerationRecord,
    index: Arc<dyn MutableIndex>,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
    if generation.descriptor.id.as_str() == "claim-sparse" {
        let runtime = learned_sparse_runtime.expect("sparse runtime checked before artifact open");
        sparse_generation::catch_up_generation(
            state,
            index.as_ref(),
            &generation.provider_config,
            runtime,
        )
        .map_err(sparse_catch_up_failure)?;
        if index.watermark().delta_seq < generation.watermark.delta_seq {
            return Err(PersistentOpenFailure::CatchUp {
                error: corrupt_message(
                    "recovered claim-sparse watermark is behind durable catalog",
                ),
                reason_code: "INDEX_CATCH_UP_WATERMARK".into(),
            });
        }
        return Ok(index);
    }
    catch_up_index(state, generation.descriptor.id.as_str(), index.as_ref()).map_err(
        |failure| PersistentOpenFailure::CatchUp {
            error: failure.error,
            reason_code: failure.reason_code,
        },
    )?;
    index
        .verify()
        .map_err(|error| PersistentOpenFailure::CatchUp {
            reason_code: error.code.clone(),
            error: index_error(error),
        })?;
    if index.watermark().delta_seq < generation.watermark.delta_seq {
        return Err(PersistentOpenFailure::CatchUp {
            error: corrupt_message("recovered index watermark is behind durable catalog"),
            reason_code: "INDEX_CATCH_UP_WATERMARK".into(),
        });
    }
    Ok(index)
}

fn sparse_catch_up_failure(error: Error) -> PersistentOpenFailure {
    let reason_code = match &error {
        Error::Backpressure { code, .. } | Error::CodedConflict { code, .. } => code.clone(),
        Error::DeadlineExceeded => "DEADLINE_EXCEEDED".into(),
        Error::IncompatibleFormat(_) => "SPARSE_RUNTIME_INCOMPATIBLE".into(),
        _ => "LEARNED_SPARSE_CATCH_UP_FAILED".into(),
    };
    PersistentOpenFailure::CatchUp { error, reason_code }
}

pub(in crate::engine) fn open_verified_artifact_generation(
    durable_head: u64,
    registry: &IndexRegistry,
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
) -> Result<Arc<dyn MutableIndex>> {
    let binding = generation
        .artifact
        .as_ref()
        .ok_or_else(|| Error::Conflict("persistent generation has no artifact binding".into()))?;
    if binding.watermark.base_seq > CommitSeq(durable_head) {
        return Err(corrupt_message(
            "index artifact base watermark exceeds durable head",
        ));
    }
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let provider = registry
        .provider(&generation.descriptor.provider)
        .map_err(index_error)?;
    let index = match provider.artifact_open_mode() {
        ArtifactOpenMode::Eager => {
            let artifact = artifact_store
                .open(&key, &binding.manifest_digest)
                .map_err(index_error)?;
            validate_artifact_catalog_binding(&artifact.manifest, binding)?;
            index_memory
                .open(
                    provider.as_ref(),
                    generation.descriptor.clone(),
                    &generation.provider_config,
                    artifact,
                )
                .map_err(index_error)?
        }
        ArtifactOpenMode::VerifiedRange => {
            let artifact = artifact_store
                .open_range(&key, &binding.manifest_digest)
                .map_err(index_error)?;
            validate_artifact_catalog_binding(&artifact.manifest, binding)?;
            index_memory
                .open_range(
                    provider.as_ref(),
                    generation.descriptor.clone(),
                    &generation.provider_config,
                    artifact,
                )
                .map_err(index_error)?
        }
    };
    index.verify().map_err(index_error)?;
    Ok(index)
}

fn validate_artifact_catalog_binding(
    manifest: &ArtifactManifest,
    binding: &GenerationArtifact,
) -> Result<()> {
    if manifest.body.seed.watermark != binding.watermark
        || manifest.body.total_bytes != binding.total_bytes
    {
        Err(corrupt_message(
            "catalog and artifact manifest binding disagree",
        ))
    } else {
        Ok(())
    }
}

struct CatchUpFailure {
    error: Error,
    reason_code: String,
}

impl CatchUpFailure {
    fn engine(error: Error) -> Self {
        Self {
            error,
            reason_code: "INDEX_CATCH_UP_FAILED".into(),
        }
    }

    fn provider(error: cognivium_common::StableError) -> Self {
        Self {
            reason_code: error.code.clone(),
            error: index_error(error),
        }
    }
}

fn catch_up_index(
    state: &State,
    index_id: &str,
    index: &dyn MutableIndex,
) -> std::result::Result<(), CatchUpFailure> {
    let base_seq = index.watermark().delta_seq.0;
    if base_seq > state.commit_seq {
        return Err(CatchUpFailure {
            error: corrupt_message("index watermark exceeds durable head"),
            reason_code: "INDEX_CATCH_UP_WATERMARK".into(),
        });
    }
    let deltas = match index_id {
        "claim-fulltext" | "claim-vector" | "claim-graph" | "claim-graph-analytics" => {
            claim_replay_deltas(state, base_seq, state.commit_seq)
        }
        "resource-current" => state
            .resource
            .resources
            .values()
            .filter(|object| object.system_from > base_seq)
            .map(|object| {
                resource_index_delta(
                    object,
                    object.system_from,
                    if object.deleted {
                        DeltaOperation::Delete
                    } else {
                        DeltaOperation::Upsert
                    },
                )
            })
            .collect::<Result<Vec<_>>>(),
        "memory-fulltext" | "memory-temporal" => state
            .resource
            .memories
            .values()
            .filter(|memory| memory.system_from > base_seq)
            .map(|memory| {
                memory_index_delta(
                    memory,
                    memory.system_from,
                    if memory.deleted {
                        DeltaOperation::Delete
                    } else {
                        DeltaOperation::Upsert
                    },
                )
            })
            .collect::<Result<Vec<_>>>(),
        _ => Ok(Vec::new()),
    }
    .map_err(CatchUpFailure::engine)?;
    apply_deltas(index, state.commit_seq, deltas)
}

fn apply_deltas(
    index: &dyn MutableIndex,
    head: u64,
    mut deltas: Vec<IndexDelta>,
) -> std::result::Result<(), CatchUpFailure> {
    deltas.sort_by(|left, right| {
        left.commit_seq
            .cmp(&right.commit_seq)
            .then_with(|| left.resource_id.cmp(&right.resource_id))
    });
    for delta in deltas {
        index.apply(&[delta]).map_err(CatchUpFailure::provider)?;
    }
    if index.watermark().delta_seq < CommitSeq(head) {
        let noop = noop_index_delta(head).map_err(CatchUpFailure::engine)?;
        index.apply(&[noop]).map_err(CatchUpFailure::provider)?;
    }
    Ok(())
}

/// The caller pins both the artifact and its original authority snapshot before
/// releasing the commit lock. Later writes must never change the replay horizon.
pub(in crate::engine) fn open_frozen_channel(
    db: &Database,
    snapshot: u64,
    generation: &GenerationRecord,
) -> Result<Arc<dyn MutableIndex>> {
    let sparse = db.learned_sparse_runtime.as_ref();
    require_sparse_runtime(generation, sparse).map_err(PersistentOpenFailure::into_error)?;
    let index = open_verified_artifact_generation(
        snapshot,
        &db.index_registry,
        &db.artifact_store,
        &db.index_memory,
        generation,
    )?;
    let base = index.watermark().delta_seq.0;
    if base > snapshot || generation.watermark.delta_seq.0 > snapshot {
        return Err(corrupt_message(
            "frozen channel exceeds its registered head",
        ));
    }
    let state = db.state.read().map_err(lock_error)?;
    if state.commit_seq < snapshot {
        return Err(corrupt_message(
            "frozen channel registration is ahead of durable state",
        ));
    }
    match generation.descriptor.id.as_str() {
        "claim-fulltext" | "claim-vector" => {
            let changes = claim_replay_deltas(&state, base, snapshot)?;
            drop(state);
            apply_deltas(index.as_ref(), snapshot, changes).map_err(|failure| failure.error)?;
            index.verify().map_err(index_error)?;
        }
        "claim-sparse" => {
            let runtime = sparse.expect("sparse runtime validated above");
            let replay = |tail: &[Claim]| {
                sparse_generation::catch_up_versions(
                    tail,
                    CommitSeq(snapshot),
                    index.as_ref(),
                    &generation.provider_config,
                    runtime,
                )
            };
            let tail = state.knowledge.claim_history_from(base.saturating_add(1));
            if tail
                .iter()
                .any(|c| c.system_from > base && c.system_from <= snapshot)
            {
                replay(tail)?;
            } else {
                // All remaining commits are no-ops. No Claim references need to be held.
                drop(state);
                replay(&[])?;
            }
        }
        _ => return Err(corrupt_message("unexpected frozen channel")),
    }
    if index.watermark().delta_seq != CommitSeq(snapshot) {
        return Err(corrupt_message(
            "frozen channel failed to reach its registered head",
        ));
    }
    Ok(index)
}

fn claim_replay_deltas(state: &State, base_seq: u64, head: u64) -> Result<Vec<IndexDelta>> {
    let project = |claim: &Claim| {
        let operation = if matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
            DeltaOperation::Upsert
        } else {
            DeltaOperation::Delete
        };
        let mut delta = claim_index_delta(claim, claim.system_from, operation)?;
        delta.prior_vector_presence = Some(claim_vector_presence_at(state, claim, base_seq)?);
        Ok(delta)
    };
    let first = base_seq.saturating_add(1);
    if state.commit_seq == head {
        return state
            .knowledge
            .claim_head_candidates_from(first)
            .filter(|row| row.system_from > base_seq)
            .map(project)
            .collect();
    }
    // A version closed after registration was still the head at the pinned time.
    state
        .knowledge
        .claim_history_from(first)
        .iter()
        .filter(|row| {
            row.system_from > base_seq
                && row.system_from <= head
                && row.system_to.is_none_or(|end| head < end)
        })
        .map(project)
        .collect()
}
