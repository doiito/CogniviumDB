//! Typed authority projection for learned-sparse generations.
//!
//! This module deliberately owns no artifact format. It converts one fixed
//! Engine State snapshot into provider-neutral typed sparse documents under a
//! shared-parent memory reservation. Publication remains in the generation
//! coordinator.

use std::mem::size_of;

use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::memory::{MemoryEstimator, checked_add, checked_mul, to_usize};
#[cfg(test)]
use cognivium_index_api::sparse::SparseDocument;
use cognivium_index_api::sparse::{
    SparseDocumentKey, SparseEmbedding, SparseEmbeddingProducer, SparseEmbeddingRequest,
    SparseIndexQuery, SparseInferenceShape, SparseInputRole, SparseMutation,
};
use cognivium_index_api::{IndexIntegrityDepth, MutableIndex, descriptor_digest};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use super::*;

const DOCUMENT_OWNERSHIP_OVERHEAD_BYTES: u64 = 2_048;
const VECTOR_ALLOCATION_OVERHEAD_BYTES: u64 = 64;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProjectionPlan {
    documents: usize,
    peak_bytes: usize,
    retained_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MutationProjectionPlan {
    changes: usize,
    upserts: usize,
    peak_bytes: usize,
    retained_bytes: usize,
}

#[cfg(test)]
#[derive(Debug)]
pub(super) struct ProjectedSparseDocuments {
    documents: Vec<SparseDocument>,
    _memory: MemoryReservation,
}

#[cfg(test)]
impl ProjectedSparseDocuments {
    pub(super) fn documents(&self) -> &[SparseDocument] {
        &self.documents
    }
}

#[derive(Debug)]
pub(super) struct ProjectedSparseMutations {
    mutations: Vec<SparseMutation>,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct OnlineSparseBatch {
    projected: ProjectedSparseMutations,
    deadline: cognivium_common::Deadline,
}

#[derive(Debug)]
pub(in crate::engine) struct SparseQueryResult {
    pub(in crate::engine) ranked_ids: Vec<String>,
    pub(in crate::engine) generation: u64,
    pub(in crate::engine) watermark: u64,
}

impl ProjectedSparseMutations {
    pub(super) fn mutations(&self) -> &[SparseMutation] {
        &self.mutations
    }
}

impl OnlineSparseBatch {
    pub(super) fn apply(
        &self,
        index: &dyn MutableIndex,
        commit_seq: CommitSeq,
        runtime: &learned_sparse::LearnedSparseRuntime,
    ) -> Result<()> {
        let mut budget = runtime.apply_budget(self.deadline);
        let watermark = index
            .apply_sparse(commit_seq, self.projected.mutations(), &mut budget)
            .map_err(super::index_error)?;
        if watermark.delta_seq != commit_seq || index.watermark().delta_seq != commit_seq {
            return Err(Error::Conflict(
                "claim-sparse online apply returned the wrong watermark".into(),
            ));
        }
        index.verify().map_err(super::index_error)
    }
}

pub(super) fn claim_search_text(claim: &Claim) -> Result<String> {
    let object = claim.object.as_search_text();
    let bytes = claim_search_text_bytes(claim, object.len())?;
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

fn claim_search_text_bytes(claim: &Claim, object_bytes: usize) -> Result<usize> {
    claim
        .subject
        .len()
        .checked_add(claim.predicate.len())
        .and_then(|value| value.checked_add(object_bytes))
        .and_then(|value| value.checked_add(claim.text.len()))
        .and_then(|value| value.checked_add(3))
        .ok_or_else(|| projection_error("claim search text length overflows"))
}

#[cfg(test)]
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

pub(super) fn project_commit_mutations(
    state: &State,
    commit_seq: CommitSeq,
    producer: &dyn SparseEmbeddingProducer,
    memory: &SharedMemoryBudget,
    budget: &mut ResourceBudget,
) -> Result<ProjectedSparseMutations> {
    let claims = || {
        state
            .knowledge
            .claim_versions
            .iter()
            .filter(|claim| claim.system_from == commit_seq.0)
    };
    let plan = mutation_projection_plan(claims(), producer, true)?;
    let reservation = memory
        .reserve(plan.peak_bytes)
        .map_err(super::index_error)?;
    let mut versions = Vec::with_capacity(plan.changes);
    versions.extend(claims());
    versions.sort_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)));
    build_projected_mutations(versions.as_slice(), plan, producer, budget, reservation)
}

pub(super) fn project_online_commit(
    state: &State,
    commit_seq: CommitSeq,
    runtime: &learned_sparse::LearnedSparseRuntime,
) -> Result<OnlineSparseBatch> {
    let changed = state
        .knowledge
        .claim_versions
        .iter()
        .filter(|claim| claim.system_from == commit_seq.0)
        .count();
    let deadline = runtime.online_deadline();
    let producer = runtime.producer()?;
    let mut budget = runtime.inference_budget(changed, deadline)?;
    let projected = project_commit_mutations(
        state,
        commit_seq,
        producer.as_ref(),
        runtime.mutation_memory(),
        &mut budget,
    )?;
    Ok(OnlineSparseBatch {
        projected,
        deadline,
    })
}

fn project_sorted_mutations(
    claims: &[&Claim],
    producer: &dyn SparseEmbeddingProducer,
    memory: &SharedMemoryBudget,
    budget: &mut ResourceBudget,
) -> Result<ProjectedSparseMutations> {
    let plan = mutation_projection_plan(claims.iter().copied(), producer, false)?;
    let reservation = memory
        .reserve(plan.peak_bytes)
        .map_err(super::index_error)?;
    build_projected_mutations(claims, plan, producer, budget, reservation)
}

fn build_projected_mutations(
    claims: &[&Claim],
    plan: MutationProjectionPlan,
    producer: &dyn SparseEmbeddingProducer,
    budget: &mut ResourceBudget,
    mut reservation: MemoryReservation,
) -> Result<ProjectedSparseMutations> {
    if claims.len() != plan.changes {
        return Err(Error::Conflict(
            "learned-sparse mutation projection changed after planning".into(),
        ));
    }
    let mut mutations = Vec::with_capacity(plan.changes.max(1));
    let mut previous = None;
    let mut actual_upserts = 0_usize;
    let batch_limit = usize::from(producer.limits().maximum_batch_size);
    if batch_limit == 0 {
        return Err(Error::InvalidInput(
            "learned-sparse producer batch limit must be positive".into(),
        ));
    }
    let mut offset = 0_usize;
    while offset < claims.len() {
        if !eligible(claims[offset]) {
            let key = mutation_key(claims[offset])?;
            validate_mutation_key_order(previous.as_ref(), &key)?;
            previous = Some(key.clone());
            mutations.push(SparseMutation::delete(key));
            offset += 1;
            continue;
        }

        let mut keys = Vec::new();
        let mut texts = Vec::new();
        keys.try_reserve_exact(batch_limit.min(claims.len() - offset))
            .map_err(|_| projection_error("sparse mutation key batch allocation failed"))?;
        texts
            .try_reserve_exact(batch_limit.min(claims.len() - offset))
            .map_err(|_| projection_error("sparse mutation text batch allocation failed"))?;
        while offset < claims.len() && eligible(claims[offset]) && texts.len() < batch_limit {
            let key = mutation_key(claims[offset])?;
            validate_mutation_key_order(previous.as_ref(), &key)?;
            previous = Some(key.clone());
            keys.push(key);
            texts.push(claim_search_text(claims[offset])?);
            offset += 1;
        }
        let mut requests = Vec::new();
        requests
            .try_reserve_exact(texts.len())
            .map_err(|_| projection_error("sparse inference request batch allocation failed"))?;
        requests.extend(texts.iter().map(|text| SparseEmbeddingRequest {
            role: SparseInputRole::Document,
            text,
        }));
        let embeddings = producer
            .embed_batch(&requests, budget)
            .map_err(super::index_error)?;
        if embeddings.len() != keys.len() {
            return Err(Error::Conflict(
                "learned-sparse producer returned the wrong batch length".into(),
            ));
        }
        for (key, embedding) in keys.into_iter().zip(embeddings) {
            embedding
                .validate(producer.identity(), producer.limits())
                .map_err(super::index_error)?;
            mutations.push(SparseMutation::upsert(key, embedding));
            actual_upserts = actual_upserts
                .checked_add(1)
                .ok_or_else(|| projection_error("sparse upsert count overflows"))?;
        }
    }
    if mutations.is_empty() {
        mutations.push(SparseMutation::noop());
    }
    if actual_upserts != plan.upserts {
        return Err(Error::Conflict(
            "learned-sparse mutation eligibility changed after planning".into(),
        ));
    }
    reservation
        .shrink(plan.peak_bytes - plan.retained_bytes)
        .map_err(super::index_error)?;
    Ok(ProjectedSparseMutations {
        mutations,
        _memory: reservation,
    })
}

fn mutation_key(claim: &Claim) -> Result<SparseDocumentKey> {
    Ok(SparseDocumentKey {
        tenant: TenantId::parse(&claim.tenant_id).map_err(super::index_error)?,
        resource_id: ResourceId::parse(&claim.id).map_err(super::index_error)?,
    })
}

fn validate_mutation_key_order(
    previous: Option<&SparseDocumentKey>,
    key: &SparseDocumentKey,
) -> Result<()> {
    if previous.is_some_and(|value| value >= key) {
        return Err(Error::Conflict(
            "learned-sparse mutation projection contains unordered or duplicate keys".into(),
        ));
    }
    Ok(())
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
    if provider.build_mode() != cognivium_index_api::IndexBuildMode::External {
        return Err(Error::Conflict(
            "claim-sparse provider must use the external build path".into(),
        ));
    }
    let source_shape = sparse_authority_shape(state, producer.limits().maximum_non_zero)?;
    let source_memory = runtime
        .generation_memory()
        .reserve(
            usize::try_from(source_shape.maximum_record_bytes)
                .map_err(|_| projection_error("sparse source record exceeds this architecture"))?,
        )
        .map_err(super::index_error)?;
    let mut source = SparseAuthoritySource {
        shape: source_shape,
        claims: state.knowledge.claims.values(),
        producer,
        budget: runtime.generation_budget(),
        _memory: source_memory,
    };
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let watermark = cognivium_index_api::IndexWatermark {
        base_seq: CommitSeq(state.commit_seq),
        delta_seq: CommitSeq(state.commit_seq),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let published = index_memory
        .build_external_and_publish(
            provider,
            descriptor.clone(),
            provider_config,
            artifact_store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).map_err(super::index_error)?,
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            &mut source,
        )
        .map_err(super::index_error)?;
    Ok(PreparedIndexGeneration::Published {
        key,
        manifest_digest: published.manifest.manifest_digest.clone(),
        artifact: GenerationArtifact {
            manifest_digest: published.manifest.manifest_digest,
            watermark: published.output.watermark,
            total_bytes: published.manifest.body.total_bytes,
            verification: published.output.verification,
        },
    })
}

#[derive(Debug)]
struct SparseAuthoritySource<'a> {
    shape: cognivium_index_api::ExternalBuildSourceShape,
    claims: std::collections::hash_map::Values<'a, String, Claim>,
    producer: Arc<dyn SparseEmbeddingProducer>,
    budget: ResourceBudget,
    _memory: MemoryReservation,
}

impl cognivium_index_api::IndexDeltaSource for SparseAuthoritySource<'_> {
    fn shape(&self) -> cognivium_index_api::ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        Err(cognivium_common::StableError::new(
            "UNSUPPORTED_EXTERNAL_SOURCE",
            "claim-sparse authority source is typed and cannot emit generic deltas",
        ))
    }

    fn next_sparse(
        &mut self,
    ) -> cognivium_common::Result<Option<cognivium_index_api::sparse::SparseDocument>> {
        for claim in self.claims.by_ref() {
            if !eligible(claim) {
                continue;
            }
            let object = claim.object.as_search_text();
            let text_bytes = claim
                .subject
                .len()
                .checked_add(claim.predicate.len())
                .and_then(|value| value.checked_add(object.len()))
                .and_then(|value| value.checked_add(claim.text.len()))
                .and_then(|value| value.checked_add(3))
                .ok_or_else(|| {
                    cognivium_common::StableError::new(
                        "SPARSE_PROJECTION_LIMIT",
                        "claim search text length overflows",
                    )
                })?;
            let mut text = String::with_capacity(text_bytes);
            text.push_str(&claim.subject);
            text.push(' ');
            text.push_str(&claim.predicate);
            text.push(' ');
            text.push_str(&object);
            text.push(' ');
            text.push_str(&claim.text);
            let embedding = self.producer.embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Document,
                    text: &text,
                },
                &mut self.budget,
            )?;
            embedding.validate(self.producer.identity(), self.producer.limits())?;
            return Ok(Some(cognivium_index_api::sparse::SparseDocument {
                key: SparseDocumentKey {
                    tenant: TenantId::parse(&claim.tenant_id)?,
                    resource_id: ResourceId::parse(&claim.id)?,
                },
                source_commit: CommitSeq(claim.system_from),
                embedding,
            }));
        }
        Ok(None)
    }
}

fn sparse_authority_shape(
    state: &State,
    maximum_non_zero: u32,
) -> Result<cognivium_index_api::ExternalBuildSourceShape> {
    let mut records = 0_u64;
    let mut input_bytes = 0_u64;
    let mut maximum_record_bytes = 0_u64;
    let mut maximum_text_bytes = 0_u64;
    for claim in state
        .knowledge
        .claims
        .values()
        .filter(|claim| eligible(claim))
    {
        let text_bytes = u64::try_from(claim_search_text_bytes(
            claim,
            claim.object.as_search_text().len(),
        )?)
        .map_err(|_| projection_error("claim search text exceeds u64"))?;
        let record_bytes = text_bytes
            .checked_add(claim.tenant_id.len() as u64)
            .and_then(|value| value.checked_add(claim.id.len() as u64))
            .and_then(|value| {
                u64::from(maximum_non_zero)
                    .checked_mul(8)
                    .and_then(|entries| value.checked_add(entries))
            })
            .and_then(|value| value.checked_add(512))
            .ok_or_else(|| projection_error("claim sparse source byte count overflows"))?;
        records = records
            .checked_add(1)
            .ok_or_else(|| projection_error("claim sparse source count overflows"))?;
        input_bytes = input_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| projection_error("claim sparse source bytes overflow"))?;
        maximum_record_bytes = maximum_record_bytes.max(record_bytes);
        maximum_text_bytes = maximum_text_bytes.max(text_bytes);
    }
    cognivium_index_api::ExternalBuildSourceShape {
        snapshot: CommitSeq(state.commit_seq),
        maximum_records: records,
        maximum_input_bytes: input_bytes,
        maximum_record_bytes,
        maximum_text_bytes,
    }
    .validate()
    .map_err(super::index_error)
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

pub(super) fn catch_up_generation(
    state: &State,
    index: &dyn MutableIndex,
    provider_config: &[u8],
    runtime: &learned_sparse::LearnedSparseRuntime,
) -> Result<()> {
    runtime.require_provider_config(provider_config)?;
    let base = index.watermark().delta_seq;
    let head = CommitSeq(state.commit_seq);
    if base > head {
        return Err(Error::Conflict(
            "claim-sparse runtime watermark exceeds the durable head".into(),
        ));
    }
    let commit_count = head.0 - base.0;
    if commit_count > runtime.maximum_catch_up_commits() {
        return Err(Error::Backpressure {
            code: "SPARSE_CATCH_UP_COMMIT_LIMIT".into(),
            message: "claim-sparse catch-up exceeds the configured commit limit".into(),
        });
    }
    let version_count = state
        .knowledge
        .claim_versions
        .iter()
        .filter(|claim| claim.system_from > base.0 && claim.system_from <= head.0)
        .count();
    if version_count > runtime.maximum_catch_up_claim_versions() {
        return Err(Error::Backpressure {
            code: "SPARSE_CATCH_UP_VERSION_LIMIT".into(),
            message: "claim-sparse catch-up exceeds the configured Claim version limit".into(),
        });
    }
    let reference_bytes = checked_mul(version_count as u64, size_of::<&Claim>() as u64)
        .and_then(to_usize)
        .map_err(super::index_error)?;
    let _references_memory = runtime
        .catch_up_memory()
        .reserve(reference_bytes)
        .map_err(super::index_error)?;
    let mut versions = Vec::new();
    versions
        .try_reserve_exact(version_count)
        .map_err(|_| Error::Backpressure {
            code: "SPARSE_CATCH_UP_MEMORY".into(),
            message: "claim-sparse catch-up reference allocation failed".into(),
        })?;
    versions.extend(
        state
            .knowledge
            .claim_versions
            .iter()
            .filter(|claim| claim.system_from > base.0 && claim.system_from <= head.0),
    );
    versions.sort_by(|left, right| {
        (left.system_from, &left.tenant_id, &left.id).cmp(&(
            right.system_from,
            &right.tenant_id,
            &right.id,
        ))
    });
    let producer = runtime.producer()?;
    let deadline = runtime.catch_up_deadline();
    let mut offset = 0_usize;
    let mut sequence = base.0;
    while sequence < head.0 {
        sequence = sequence
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("claim-sparse catch-up sequence overflows".into()))?;
        deadline.check().map_err(super::index_error)?;
        let start = offset;
        while offset < versions.len() && versions[offset].system_from == sequence {
            offset += 1;
        }
        let changes = &versions[start..offset];
        let mut inference = runtime.inference_budget(changes.len(), deadline)?;
        let projected = project_sorted_mutations(
            changes,
            producer.as_ref(),
            runtime.mutation_memory(),
            &mut inference,
        )?;
        let mut apply = runtime.apply_budget(deadline);
        let watermark = index
            .apply_sparse(CommitSeq(sequence), projected.mutations(), &mut apply)
            .map_err(super::index_error)?;
        if watermark.delta_seq != CommitSeq(sequence) {
            return Err(Error::Conflict(
                "claim-sparse catch-up returned the wrong watermark".into(),
            ));
        }
    }
    if offset != versions.len() || index.watermark().delta_seq != head {
        return Err(Error::Conflict(
            "claim-sparse catch-up did not reach the durable head".into(),
        ));
    }
    index.verify().map_err(super::index_error)
}

pub(super) fn prepare_catalog_commit(
    state: &State,
    index: &dyn MutableIndex,
    provider_config: &[u8],
    runtime: &learned_sparse::LearnedSparseRuntime,
    commit_seq: CommitSeq,
) -> Result<()> {
    catch_up_generation(state, index, provider_config, runtime)?;
    if commit_seq.0
        != state.commit_seq.checked_add(1).ok_or_else(|| {
            Error::Conflict("claim-sparse catalog commit sequence overflows".into())
        })?
    {
        return Err(Error::Conflict(
            "claim-sparse catalog commit is not contiguous with the durable head".into(),
        ));
    }
    let deadline = runtime.online_deadline();
    let mut budget = runtime.apply_budget(deadline);
    let watermark = index
        .apply_sparse(commit_seq, &[SparseMutation::noop()], &mut budget)
        .map_err(super::index_error)?;
    index.verify().map_err(super::index_error)?;
    if watermark.delta_seq != commit_seq || index.watermark().delta_seq != commit_seq {
        return Err(Error::Conflict(
            "claim-sparse catalog commit did not reach its target watermark".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) fn query(
    runtime: &learned_sparse::LearnedSparseRuntime,
    index: &dyn MutableIndex,
    tenant: &str,
    text: &str,
    maximum_candidates: usize,
    snapshot: CommitSeq,
    index_work: &mut crate::retrieval::IndexWorkBudget,
) -> Result<SparseQueryResult> {
    let descriptor = index.descriptor();
    if descriptor.id.as_str() != "claim-sparse"
        || descriptor.provider.as_str() != "builtin.sparse.paged"
        || descriptor.domain != Domain::Claim
        || &descriptor.config_digest != runtime.provider_config_digest()
        || !descriptor
            .capabilities
            .queries
            .contains(&QueryCapability::LearnedSparse)
    {
        return Err(Error::Conflict(
            "claim-sparse query index is not bound to the loaded runtime".into(),
        ));
    }
    if index.watermark().delta_seq != snapshot {
        return Err(Error::Conflict(
            "claim-sparse query index is not at the requested snapshot".into(),
        ));
    }
    let producer = runtime.producer()?;
    let limits = producer.limits();
    let input_bytes = u64::try_from(text.len())
        .map_err(|_| projection_error("learned-sparse query text exceeds the architecture"))?;
    if input_bytes > u64::from(limits.maximum_input_bytes) {
        return Err(Error::InvalidInput(
            "learned-sparse query text exceeds the model input limit".into(),
        ));
    }
    let estimate = producer
        .estimate_memory(SparseInferenceShape {
            input_bytes,
            token_upper_bound: u64::from(limits.maximum_tokens),
            batch_size: 1,
        })
        .map_err(super::index_error)?;
    let inference_bytes = estimate
        .checked_total()
        .and_then(|bytes| {
            checked_add(
                bytes,
                DOCUMENT_OWNERSHIP_OVERHEAD_BYTES + VECTOR_ALLOCATION_OVERHEAD_BYTES,
            )
        })
        .map_err(super::index_error)?;
    let _inference_memory = runtime
        .query_inference_memory()
        .reserve(to_usize(inference_bytes).map_err(super::index_error)?)
        .map_err(super::index_error)?;
    let deadline = runtime.query_deadline();
    let mut inference_budget = runtime.inference_budget(1, deadline)?;
    let embedding = producer
        .embed(
            SparseEmbeddingRequest {
                role: SparseInputRole::Query,
                text,
            },
            &mut inference_budget,
        )
        .map_err(super::index_error)?;
    embedding
        .validate(producer.identity(), limits)
        .map_err(super::index_error)?;
    let limit = u32::try_from(maximum_candidates)
        .map_err(|_| Error::InvalidInput("sparse query candidate limit exceeds u32".into()))?;
    let tenant = TenantId::parse(tenant).map_err(super::index_error)?;
    let candidates = index_work
        .execute(runtime.query_io_bytes(), deadline, |query_budget| {
            index.search_sparse(
                &SparseIndexQuery {
                    tenant,
                    embedding,
                    limit,
                    snapshot,
                },
                query_budget,
            )
        })
        .map_err(super::index_error)?;
    candidates.validate().map_err(super::index_error)?;
    if candidates.domain != Domain::Claim
        || candidates.snapshot != snapshot
        || candidates.authoritative_acl_checked
        || candidates.ids.len() != candidates.scores.len()
        || candidates.scores.windows(2).any(|pair| {
            pair[0].score < pair[1].score
                || (pair[0].score == pair[1].score && pair[0].id >= pair[1].id)
        })
    {
        return Err(Error::Conflict(
            "claim-sparse provider returned invalid candidate metadata or order".into(),
        ));
    }
    let mut unique = BTreeSet::new();
    let mut ranked_ids = Vec::with_capacity(candidates.scores.len());
    for scored in candidates.scores {
        if !unique.insert(scored.id.clone()) {
            return Err(Error::Conflict(
                "claim-sparse provider returned duplicate candidates".into(),
            ));
        }
        ranked_ids.push(scored.id.as_str().to_owned());
    }
    Ok(SparseQueryResult {
        ranked_ids,
        generation: descriptor.generation.0,
        watermark: snapshot.0,
    })
}

#[cfg(test)]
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

fn mutation_projection_plan<'a>(
    claims: impl Iterator<Item = &'a Claim>,
    producer: &dyn SparseEmbeddingProducer,
    include_reference_storage: bool,
) -> Result<MutationProjectionPlan> {
    let limits = producer.limits();
    limits
        .validate(producer.identity().vocabulary_size)
        .map_err(super::index_error)?;
    producer.identity().validate().map_err(super::index_error)?;
    let mut changes = 0_usize;
    let mut upserts = 0_usize;
    let mut maximum_text_bytes = 0_u64;
    let mut retained = MemoryEstimator::new();
    for claim in claims {
        TenantId::parse(&claim.tenant_id).map_err(super::index_error)?;
        ResourceId::parse(&claim.id).map_err(super::index_error)?;
        retained
            .add(DOCUMENT_OWNERSHIP_OVERHEAD_BYTES)
            .map_err(super::index_error)?
            .add_string_len(claim.tenant_id.len())
            .map_err(super::index_error)?
            .add_string_len(claim.id.len())
            .map_err(super::index_error)?;
        if eligible(claim) {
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
            retained
                .add_allocation(
                    estimate
                        .output_bytes
                        .checked_add(VECTOR_ALLOCATION_OVERHEAD_BYTES)
                        .ok_or_else(|| projection_error("sparse output memory overflows"))?,
                )
                .map_err(super::index_error)?;
            upserts = upserts
                .checked_add(1)
                .ok_or_else(|| projection_error("sparse upsert count overflows"))?;
        }
        changes = changes
            .checked_add(1)
            .ok_or_else(|| projection_error("sparse mutation count overflows"))?;
    }
    retained
        .add_vec_capacity(changes.max(1), size_of::<SparseMutation>() as u64)
        .map_err(super::index_error)?;
    let retained_bytes = retained.bytes();
    let maximum_batch = upserts.min(usize::from(limits.maximum_batch_size));
    let (batch_text_bytes, maximum_transient, batch_control_bytes) = if maximum_batch == 0 {
        (0, 0, 0)
    } else {
        let batch = u64::try_from(maximum_batch)
            .map_err(|_| projection_error("sparse batch size exceeds this architecture"))?;
        let batch_text_bytes =
            checked_mul(maximum_text_bytes, batch).map_err(super::index_error)?;
        let token_upper_bound =
            checked_mul(u64::from(limits.maximum_tokens), batch).map_err(super::index_error)?;
        let estimate = producer
            .estimate_memory(SparseInferenceShape {
                input_bytes: batch_text_bytes,
                token_upper_bound,
                batch_size: batch,
            })
            .map_err(super::index_error)?;
        estimate.checked_total().map_err(super::index_error)?;
        let control_per_item = (size_of::<String>()
            + size_of::<SparseDocumentKey>()
            + size_of::<SparseEmbeddingRequest<'static>>()
            + size_of::<SparseEmbedding>()) as u64;
        let batch_control_bytes =
            checked_mul(control_per_item, batch).map_err(super::index_error)?;
        (
            batch_text_bytes,
            estimate.transient_bytes,
            batch_control_bytes,
        )
    };
    let reference_bytes = if include_reference_storage {
        checked_mul(changes as u64, size_of::<&Claim>() as u64).map_err(super::index_error)?
    } else {
        0
    };
    let peak_bytes = checked_add(
        retained_bytes,
        checked_add(
            reference_bytes,
            checked_add(
                batch_control_bytes,
                checked_add(batch_text_bytes, maximum_transient).map_err(super::index_error)?,
            )
            .map_err(super::index_error)?,
        )
        .map_err(super::index_error)?,
    )
    .map_err(super::index_error)?;
    Ok(MutationProjectionPlan {
        changes,
        upserts,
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
        observed_batches: Mutex<Vec<usize>>,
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
                    pipeline_digest: Digest::blake3(b"fixture-pipeline"),
                    vocabulary_size: 32,
                    output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
                },
                observed: Mutex::new(Vec::new()),
                observed_batches: Mutex::new(Vec::new()),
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
                maximum_batch_size: 2,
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

        fn embed_batch(
            &self,
            requests: &[SparseEmbeddingRequest<'_>],
            budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<Vec<SparseEmbedding>> {
            if requests.is_empty() || requests.len() > usize::from(self.limits().maximum_batch_size)
            {
                return Err(cognivium_common::StableError::new(
                    "FIXTURE_BATCH",
                    "fixture batch is invalid",
                ));
            }
            self.observed_batches.lock().unwrap().push(requests.len());
            requests
                .iter()
                .map(|request| self.embed(*request, budget))
                .collect()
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

    #[test]
    fn online_mutations_are_typed_sorted_and_noop_is_explicit() {
        let mut state = State::default();
        state
            .knowledge
            .claim_versions
            .push(claim("claim:b", "tenant-b", ClaimStatus::Verified, 9));
        state
            .knowledge
            .claim_versions
            .push(claim("claim:a", "tenant-a", ClaimStatus::Rejected, 9));
        state.knowledge.claim_versions.push(claim(
            "claim:old",
            "tenant-a",
            ClaimStatus::Verified,
            8,
        ));
        let producer = FixtureProducer::new();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut budget = ResourceBudget::new(2, 0, Deadline::after(Duration::from_secs(1)));
        let projected =
            project_commit_mutations(&state, CommitSeq(9), &producer, &memory, &mut budget)
                .unwrap();
        assert_eq!(projected.mutations().len(), 2);
        assert!(matches!(
            &projected.mutations()[0],
            SparseMutation::Delete { key }
                if key.tenant.as_str() == "tenant-a" && key.resource_id.as_str() == "claim:a"
        ));
        assert!(matches!(
            &projected.mutations()[1],
            SparseMutation::Upsert { key, .. }
                if key.tenant.as_str() == "tenant-b" && key.resource_id.as_str() == "claim:b"
        ));
        assert_eq!(producer.observed.lock().unwrap().len(), 1);
        drop(projected);
        assert_eq!(memory.usage().used, 0);

        let mut noop_budget = ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(1)));
        let noop =
            project_commit_mutations(&state, CommitSeq(10), &producer, &memory, &mut noop_budget)
                .unwrap();
        assert_eq!(noop.mutations(), &[SparseMutation::Noop]);
    }

    #[test]
    fn mutation_projection_batches_consecutive_upserts_and_delete_is_a_barrier() {
        let claims = [
            claim("claim:a", "tenant-a", ClaimStatus::Verified, 9),
            claim("claim:b", "tenant-a", ClaimStatus::Contested, 9),
            claim("claim:c", "tenant-a", ClaimStatus::Rejected, 9),
            claim("claim:d", "tenant-a", ClaimStatus::Verified, 9),
            claim("claim:e", "tenant-a", ClaimStatus::Verified, 9),
            claim("claim:f", "tenant-a", ClaimStatus::Verified, 9),
        ];
        let references = claims.iter().collect::<Vec<_>>();
        let producer = FixtureProducer::new();
        let plan = mutation_projection_plan(references.iter().copied(), &producer, false).unwrap();
        let memory = SharedMemoryBudget::new(plan.peak_bytes);
        let mut budget = ResourceBudget::new(5, 0, Deadline::after(Duration::from_secs(1)));
        let projected =
            project_sorted_mutations(&references, &producer, &memory, &mut budget).unwrap();
        assert_eq!(projected.mutations().len(), 6);
        assert!(matches!(
            projected.mutations()[2],
            SparseMutation::Delete { .. }
        ));
        assert_eq!(*producer.observed_batches.lock().unwrap(), vec![2, 2, 1]);
        drop(projected);
        assert_eq!(memory.usage().used, 0);

        let producer = FixtureProducer::new();
        let one_short = SharedMemoryBudget::new(plan.peak_bytes - 1);
        let mut budget = ResourceBudget::new(5, 0, Deadline::after(Duration::from_secs(1)));
        assert!(project_sorted_mutations(&references, &producer, &one_short, &mut budget).is_err());
        assert!(producer.observed_batches.lock().unwrap().is_empty());
        assert_eq!(one_short.usage().used, 0);
    }
}
