//! Typed authority projection for learned-sparse generations.
//!
//! This module deliberately owns no artifact format. It converts one fixed
//! Engine State snapshot into provider-neutral typed sparse documents under a
//! shared-parent memory reservation. Publication remains in the generation
//! coordinator.

use std::mem::size_of;

use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::memory::{MemoryEstimator, checked_add, checked_mul, to_usize};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbeddingProducer, SparseEmbeddingRequest,
    SparseInferenceShape, SparseInputRole, SparseMutation,
};
use cognivium_index_api::{IndexIntegrityDepth, MutableIndex, descriptor_digest};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use super::*;

const DOCUMENT_OWNERSHIP_OVERHEAD_BYTES: u64 = 2_048;
const VECTOR_ALLOCATION_OVERHEAD_BYTES: u64 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProjectionPlan {
    documents: usize,
    peak_bytes: usize,
    retained_bytes: usize,
}

#[derive(Debug)]
pub(super) struct ProjectedSparseDocuments {
    documents: Vec<SparseDocument>,
    _memory: MemoryReservation,
}

impl ProjectedSparseDocuments {
    pub(super) fn documents(&self) -> &[SparseDocument] {
        &self.documents
    }
}

pub(super) fn claim_search_text(claim: &Claim) -> Result<String> {
    let object = claim.object.as_search_text();
    let bytes = claim
        .subject
        .len()
        .checked_add(claim.predicate.len())
        .and_then(|value| value.checked_add(object.len()))
        .and_then(|value| value.checked_add(claim.text.len()))
        .and_then(|value| value.checked_add(3))
        .ok_or_else(|| projection_error("claim search text length overflows"))?;
    let mut text = String::with_capacity(bytes);
    text.push_str(&claim.subject);
    text.push(' ');
    text.push_str(&claim.predicate);
    text.push(' ');
    text.push_str(&object);
    text.push(' ');
    text.push_str(&claim.text);
    debug_assert_eq!(text.len(), bytes);
    Ok(text)
}

pub(super) fn project_claim_documents(
    state: &State,
    producer: &dyn SparseEmbeddingProducer,
    memory: &SharedMemoryBudget,
    budget: &mut ResourceBudget,
) -> Result<ProjectedSparseDocuments> {
    let plan = projection_plan(state, producer)?;
    let mut reservation = memory
        .reserve(plan.peak_bytes)
        .map_err(super::index_error)?;
    let mut claims = state
        .knowledge
        .claims
        .values()
        .filter(|claim| eligible(claim))
        .collect::<Vec<_>>();
    if claims.len() != plan.documents {
        return Err(Error::Conflict(
            "learned-sparse projection snapshot changed during planning".into(),
        ));
    }
    claims.sort_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)));
    let mut previous = None;
    let mut documents = Vec::with_capacity(claims.len());
    for claim in claims {
        let key = SparseDocumentKey {
            tenant: TenantId::parse(&claim.tenant_id).map_err(super::index_error)?,
            resource_id: ResourceId::parse(&claim.id).map_err(super::index_error)?,
        };
        if previous.as_ref().is_some_and(|value| value >= &key) {
            return Err(Error::Conflict(
                "learned-sparse authority projection contains duplicate keys".into(),
            ));
        }
        let text = claim_search_text(claim)?;
        let embedding = producer
            .embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Document,
                    text: &text,
                },
                budget,
            )
            .map_err(super::index_error)?;
        embedding
            .validate(producer.identity(), producer.limits())
            .map_err(super::index_error)?;
        previous = Some(key.clone());
        documents.push(SparseDocument {
            key,
            source_commit: CommitSeq(claim.system_from),
            embedding,
        });
    }
    reservation
        .shrink(plan.peak_bytes - plan.retained_bytes)
        .map_err(super::index_error)?;
    Ok(ProjectedSparseDocuments {
        documents,
        _memory: reservation,
    })
}

pub(super) fn prepare_generation(
    state: &State,
    index_memory: &IndexMemoryRuntime,
    artifact_store: &dyn ArtifactStore,
    provider: &dyn IndexProvider,
    descriptor: IndexDescriptor,
    provider_config: &[u8],
    runtime: &learned_sparse::LearnedSparseRuntime,
) -> Result<PreparedIndexGeneration> {
    runtime.require_provider_config(provider_config)?;
    let producer = runtime.producer()?;
    let mut budget = runtime.generation_budget();
    let projected = project_claim_documents(
        state,
        producer.as_ref(),
        runtime.generation_memory(),
        &mut budget,
    )?;
    let output = index_memory
        .build_sparse(
            provider,
            descriptor.clone(),
            provider_config,
            projected.documents(),
            CommitSeq(state.commit_seq),
        )
        .map_err(super::index_error)?;
    if !output.has_artifacts() {
        return Err(Error::Conflict(
            "claim-sparse provider did not produce a persistent artifact".into(),
        ));
    }
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let watermark = output.watermark();
    let published = output
        .publish(
            artifact_store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).map_err(super::index_error)?,
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
        )
        .map_err(super::index_error)?;
    Ok(PreparedIndexGeneration::Published {
        key,
        manifest_digest: published.manifest.manifest_digest.clone(),
        artifact: GenerationArtifact {
            manifest_digest: published.manifest.manifest_digest,
            watermark: published.watermark,
            total_bytes: published.manifest.body.total_bytes,
            verification: published.verification,
        },
    })
}

pub(super) fn validate_ready_generation(
    runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    index: &dyn MutableIndex,
    provider_config: &[u8],
    commit_seq: CommitSeq,
) -> Result<()> {
    let runtime = runtime.ok_or_else(|| {
        Error::InvalidInput("claim-sparse requires the offline learned-sparse runtime".into())
    })?;
    runtime.require_provider_config(provider_config)?;
    let mut scrub_budget = runtime.scrub_budget();
    let scrub = index.scrub(&mut scrub_budget).map_err(super::index_error)?;
    if scrub.depth != IndexIntegrityDepth::FullArtifact || scrub.checked_files != 4 {
        return Err(Error::Conflict(
            "claim-sparse generation did not pass a full four-file artifact scrub".into(),
        ));
    }
    let mut apply_budget = runtime.generation_budget();
    let watermark = index
        .apply_sparse(commit_seq, &[SparseMutation::noop()], &mut apply_budget)
        .map_err(super::index_error)?;
    index.verify().map_err(super::index_error)?;
    if watermark.delta_seq != commit_seq || index.watermark().delta_seq != commit_seq {
        return Err(Error::Conflict(
            "claim-sparse generation did not reach the catalog commit watermark".into(),
        ));
    }
    Ok(())
}

fn projection_plan(
    state: &State,
    producer: &dyn SparseEmbeddingProducer,
) -> Result<ProjectionPlan> {
    let limits = producer.limits();
    limits
        .validate(producer.identity().vocabulary_size)
        .map_err(super::index_error)?;
    producer.identity().validate().map_err(super::index_error)?;
    let mut documents = 0_usize;
    let mut maximum_text_bytes = 0_u64;
    let mut maximum_transient = 0_u64;
    let mut retained = MemoryEstimator::new();
    for claim in state
        .knowledge
        .claims
        .values()
        .filter(|claim| eligible(claim))
    {
        TenantId::parse(&claim.tenant_id).map_err(super::index_error)?;
        ResourceId::parse(&claim.id).map_err(super::index_error)?;
        let text = claim_search_text(claim)?;
        let input_bytes = u64::try_from(text.len())
            .map_err(|_| projection_error("claim search text exceeds the architecture"))?;
        if input_bytes > u64::from(limits.maximum_input_bytes) {
            return Err(Error::InvalidInput(
                "learned-sparse claim text exceeds the model input limit".into(),
            ));
        }
        let estimate = producer
            .estimate_memory(SparseInferenceShape {
                input_bytes,
                token_upper_bound: u64::from(limits.maximum_tokens),
                batch_size: 1,
            })
            .map_err(super::index_error)?;
        estimate.checked_total().map_err(super::index_error)?;
        maximum_text_bytes = maximum_text_bytes.max(input_bytes);
        maximum_transient = maximum_transient.max(estimate.transient_bytes);
        retained
            .add(DOCUMENT_OWNERSHIP_OVERHEAD_BYTES)
            .map_err(super::index_error)?
            .add_string_len(claim.tenant_id.len())
            .map_err(super::index_error)?
            .add_string_len(claim.id.len())
            .map_err(super::index_error)?
            .add_allocation(
                estimate
                    .output_bytes
                    .checked_add(VECTOR_ALLOCATION_OVERHEAD_BYTES)
                    .ok_or_else(|| projection_error("sparse output memory overflows"))?,
            )
            .map_err(super::index_error)?;
        documents = documents
            .checked_add(1)
            .ok_or_else(|| projection_error("sparse document count overflows"))?;
    }
    retained
        .add_vec_capacity(documents, size_of::<SparseDocument>() as u64)
        .map_err(super::index_error)?;
    let retained_bytes = retained.bytes();
    let reference_bytes =
        checked_mul(documents as u64, size_of::<&Claim>() as u64).map_err(super::index_error)?;
    let peak_bytes = checked_add(
        retained_bytes,
        checked_add(
            reference_bytes,
            checked_add(maximum_text_bytes, maximum_transient).map_err(super::index_error)?,
        )
        .map_err(super::index_error)?,
    )
    .map_err(super::index_error)?;
    Ok(ProjectionPlan {
        documents,
        peak_bytes: to_usize(peak_bytes).map_err(super::index_error)?,
        retained_bytes: to_usize(retained_bytes).map_err(super::index_error)?,
    })
}

fn eligible(claim: &Claim) -> bool {
    matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
}

fn projection_error(message: impl Into<String>) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest};
    use cognivium_index_api::FormatVersion;
    use cognivium_index_api::sparse::{
        SparseEmbedding, SparseEmbeddingLimits, SparseEntry, SparseInferenceUsage,
        SparseMemoryEstimate, SparseModelIdentity, SparseOutputTransform,
    };
    use cognivium_types::ProviderId;

    use super::*;

    #[derive(Debug)]
    struct FixtureProducer {
        identity: SparseModelIdentity,
        observed: Mutex<Vec<(SparseInputRole, String)>>,
    }

    impl FixtureProducer {
        fn new() -> Self {
            Self {
                identity: SparseModelIdentity {
                    provider_id: ProviderId::parse("fixture.sparse").unwrap(),
                    format: FormatVersion { major: 1, minor: 0 },
                    revision: "fixture-v1".into(),
                    model_digest: Digest::blake3(b"model"),
                    tokenizer_digest: Digest::blake3(b"tokenizer"),
                    vocabulary_digest: Digest::blake3(b"vocabulary"),
                    vocabulary_size: 32,
                    output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
                },
                observed: Mutex::new(Vec::new()),
            }
        }
    }

    impl SparseEmbeddingProducer for FixtureProducer {
        fn identity(&self) -> &SparseModelIdentity {
            &self.identity
        }

        fn limits(&self) -> SparseEmbeddingLimits {
            SparseEmbeddingLimits {
                maximum_input_bytes: 1_024,
                maximum_tokens: 128,
                maximum_batch_size: 1,
                maximum_non_zero: 2,
            }
        }

        fn estimate_memory(
            &self,
            shape: SparseInferenceShape,
        ) -> cognivium_common::Result<SparseMemoryEstimate> {
            Ok(SparseMemoryEstimate {
                transient_bytes: shape.input_bytes * 2,
                output_bytes: 2 * size_of::<SparseEntry>() as u64,
            })
        }

        fn embed(
            &self,
            request: SparseEmbeddingRequest<'_>,
            budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<SparseEmbedding> {
            budget.check_deadline()?;
            budget.consume_candidates(1)?;
            self.observed
                .lock()
                .unwrap()
                .push((request.role, request.text.to_owned()));
            Ok(SparseEmbedding {
                identity: self.identity.clone(),
                entries: vec![SparseEntry {
                    term_id: (request.text.len() % 32) as u32,
                    weight: 1.0,
                }],
                usage: SparseInferenceUsage {
                    input_bytes: request.text.len() as u64,
                    token_count: 1,
                    output_non_zero: 1,
                },
            })
        }
    }

    fn claim(id: &str, tenant: &str, status: ClaimStatus, system_from: u64) -> Claim {
        Claim {
            id: id.into(),
            tenant_id: tenant.into(),
            subject: format!("subject:{id}"),
            predicate: "relates_to".into(),
            object: TypedValue::String(format!("object:{id}")),
            status,
            valid_from: 0,
            valid_to: None,
            system_from,
            system_to: None,
            evidence_ids: Vec::new(),
            confidence: 1.0,
            text: format!("text:{id}"),
            embedding: Vec::new(),
            observation_id: format!("observation:{id}"),
            attributes: BTreeMap::new(),
            superseded_by: None,
        }
    }

    #[test]
    fn projection_is_typed_sorted_filtered_and_parent_governed() {
        let mut state = State::default();
        state.knowledge.claims.insert(
            "claim:b".into(),
            claim("claim:b", "tenant-b", ClaimStatus::Contested, 8),
        );
        state.knowledge.claims.insert(
            "claim:ignored".into(),
            claim("claim:ignored", "tenant-a", ClaimStatus::Proposed, 9),
        );
        state.knowledge.claims.insert(
            "claim:a".into(),
            claim("claim:a", "tenant-a", ClaimStatus::Verified, 7),
        );
        let producer = FixtureProducer::new();
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let child = parent.child(1024 * 1024);
        let mut budget = ResourceBudget::new(2, 1, Deadline::after(Duration::from_secs(1)));
        let projected = project_claim_documents(&state, &producer, &child, &mut budget).unwrap();
        assert_eq!(projected.documents().len(), 2);
        assert_eq!(projected.documents()[0].key.tenant.as_str(), "tenant-a");
        assert_eq!(projected.documents()[0].key.resource_id.as_str(), "claim:a");
        assert_eq!(projected.documents()[0].source_commit, CommitSeq(7));
        assert_eq!(projected.documents()[1].key.tenant.as_str(), "tenant-b");
        assert!(parent.usage().used > 0);
        let observed = producer.observed.lock().unwrap();
        assert_eq!(observed.len(), 2);
        assert!(
            observed
                .iter()
                .all(|(role, _)| *role == SparseInputRole::Document)
        );
        assert_eq!(
            observed[0].1,
            "subject:claim:a relates_to object:claim:a text:claim:a"
        );
        drop(observed);
        drop(projected);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn one_byte_short_memory_rejects_before_inference() {
        let mut state = State::default();
        state.knowledge.claims.insert(
            "claim:a".into(),
            claim("claim:a", "tenant-a", ClaimStatus::Verified, 7),
        );
        let producer = FixtureProducer::new();
        let plan = projection_plan(&state, &producer).unwrap();
        let memory = SharedMemoryBudget::new(plan.peak_bytes - 1);
        let mut budget = ResourceBudget::new(1, 1, Deadline::after(Duration::from_secs(1)));
        assert!(project_claim_documents(&state, &producer, &memory, &mut budget).is_err());
        assert!(producer.observed.lock().unwrap().is_empty());
        assert_eq!(memory.usage().used, 0);
    }
}
