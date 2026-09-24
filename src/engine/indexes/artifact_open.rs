use super::*;

/// Keeps immutable-artifact validation distinct from mutable catch-up work.
/// Only failures in the first phase may justify moving a catalog-bound artifact.
pub(super) enum PersistentOpenFailure {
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

    pub(super) fn into_error(self) -> Error {
        match self {
            Self::Artifact(error) | Self::CatchUp { error, .. } => error,
        }
    }
}

pub(super) fn open_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> std::result::Result<Arc<dyn MutableIndex>, PersistentOpenFailure> {
    if generation.descriptor.id.as_str() == "claim-sparse" {
        let runtime = learned_sparse_runtime.ok_or_else(|| PersistentOpenFailure::CatchUp {
            error: Error::IncompatibleFormat(
                "active claim-sparse generation requires its exact model runtime".into(),
            ),
            reason_code: "SPARSE_RUNTIME_UNAVAILABLE".into(),
        })?;
        runtime
            .require_provider_config(&generation.provider_config)
            .map_err(sparse_catch_up_failure)?;
        let index = open_verified_artifact_generation(
            state,
            registry,
            artifact_store,
            index_memory,
            generation,
        )
        .map_err(PersistentOpenFailure::Artifact)?;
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
    let index = open_verified_artifact_generation(
        state,
        registry,
        artifact_store,
        index_memory,
        generation,
    )
    .map_err(PersistentOpenFailure::Artifact)?;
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

fn open_verified_artifact_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
) -> Result<Arc<dyn MutableIndex>> {
    let binding = generation
        .artifact
        .as_ref()
        .ok_or_else(|| Error::Conflict("persistent generation has no artifact binding".into()))?;
    if binding.watermark.base_seq > CommitSeq(state.commit_seq) {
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
    let mut deltas = match index_id {
        "claim-fulltext" | "claim-vector" | "claim-graph" | "claim-graph-analytics" => state
            .knowledge
            .claims
            .values()
            .filter(|claim| claim.system_from > base_seq)
            .map(|claim| {
                let operation =
                    if matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
                        DeltaOperation::Upsert
                    } else {
                        DeltaOperation::Delete
                    };
                let mut delta = claim_index_delta(claim, claim.system_from, operation)?;
                delta.prior_vector_presence =
                    Some(claim_vector_presence_at(state, &claim.id, base_seq));
                Ok(delta)
            })
            .collect::<Result<Vec<_>>>(),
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
    deltas.sort_by(|left, right| {
        left.commit_seq
            .cmp(&right.commit_seq)
            .then_with(|| left.resource_id.cmp(&right.resource_id))
    });
    for delta in deltas {
        index.apply(&[delta]).map_err(CatchUpFailure::provider)?;
    }
    if index.watermark().delta_seq < CommitSeq(state.commit_seq) {
        let noop = noop_index_delta(state.commit_seq).map_err(CatchUpFailure::engine)?;
        index.apply(&[noop]).map_err(CatchUpFailure::provider)?;
    }
    Ok(())
}
