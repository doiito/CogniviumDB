//! Native precomputed ingestion. Encoded rows travel with their owner through
//! idempotency, promotion, WAL, checkpoint and historical projection.
use super::*;
use crate::model::{Claim, IndexBuildRequest, ObservationInput};
use cognivium_common::StableError;
use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEmbeddingLimits, SparseEmbeddingRequest, SparseEntry,
    SparseInferenceShape, SparseInferenceUsage, SparseInputRole, SparseMemoryEstimate,
    SparseModelIdentity,
};
use cognivium_learned_sparse_model::bge_m3::{BgeM3, BgeM3SparseRow};
use std::fmt::Write;
mod pair;
pub use pair::BGE_M3_PAIR_ATTRIBUTE;

pub const BGE_M3_ATTRIBUTE: &str = "cognivium.bge_m3.v1";
const HEADER: usize = 64 + 64 + 8;
const ENTRY: usize = 16;

impl ObservationInput {
    /// Attach an external encoding of exactly `self.text`. It is an ordinary
    /// visible attribute, subject to the same access and retention policy.
    /// Call before calculating an atomic batch digest. Set dense separately.
    pub fn attach_bge_m3(&mut self, model: &BgeM3, encoded: &BgeM3SparseRow) -> Result<()> {
        let data = self.sparse_attribute(model, encoded)?;
        self.attributes
            .insert(BGE_M3_ATTRIBUTE.into(), serde_json::Value::String(data));
        Ok(())
    }

    fn sparse_attribute(&self, model: &BgeM3, encoded: &BgeM3SparseRow) -> Result<String> {
        let row = encoded.as_embedding();
        model
            .validate(row, model.maximum_tokens())
            .map_err(runtime_error)?;
        if self.attributes.contains_key(BGE_M3_ATTRIBUTE)
            || self.attributes.contains_key(BGE_M3_PAIR_ATTRIBUTE)
            || row.usage.input_bytes != self.text.len() as u64
        {
            return Err(invalid(
                "duplicate sparse attachment or inconsistent source length",
            ));
        }
        let source = blake3::hash(self.text.as_bytes());
        if source.as_bytes() != encoded.source_blake3() {
            return Err(invalid("BGE-M3 encoding source text mismatch"));
        }
        Ok(render(row, source))
    }
}

fn render(row: &SparseEmbedding, source: blake3::Hash) -> String {
    let mut data = String::with_capacity(HEADER + ENTRY * row.entries.len());
    write!(
        &mut data,
        "{}{}{:08x}",
        row.identity.pipeline_digest.value,
        source.to_hex(),
        row.usage.token_count
    )
    .expect("string write");
    for e in &row.entries {
        write!(&mut data, "{:08x}{:08x}", e.term_id, e.weight.to_bits()).expect("string write");
    }
    data
}

pub(in crate::engine) fn recover_bound_row(
    model: &BgeM3,
    text: &str,
    dense: &[f32],
    attrs: &std::collections::BTreeMap<String, serde_json::Value>,
) -> Result<BgeM3SparseRow> {
    if !attrs.contains_key(BGE_M3_PAIR_ATTRIBUTE) {
        return Err(invalid("missing BGE-M3 pair binding"));
    }
    let data = payload(
        attrs.get(BGE_M3_ATTRIBUTE),
        text,
        model.identity(),
        model.maximum_tokens(),
    )?;
    pair::verify(attrs, dense, data)?;
    let producer = PrecomputedProducer {
        model: model.clone(),
        maximum: model.maximum_tokens(),
    };
    let mut row = producer.decode(data).map_err(runtime_error)?;
    row.usage.input_bytes = text.len() as u64;
    model
        .accept_precomputed(row, *blake3::hash(text.as_bytes()).as_bytes())
        .and_then(|s| s.bind_dense(dense))
        .map_err(runtime_error)
}

pub(in crate::engine) fn render_bound_row(
    row: &BgeM3SparseRow,
    dense: &[f32],
    attrs: &std::collections::BTreeMap<String, serde_json::Value>,
) -> Result<String> {
    if !attrs.contains_key(BGE_M3_PAIR_ATTRIBUTE) {
        return Err(invalid("missing BGE-M3 pair binding"));
    }
    let data = render(
        row.as_embedding(),
        blake3::Hash::from_bytes(*row.source_blake3()),
    );
    pair::verify(attrs, dense, &data)?;
    Ok(data)
}

fn payload<'a>(
    value: Option<&'a serde_json::Value>,
    text: &str,
    identity: &SparseModelIdentity,
    maximum: u32,
) -> Result<&'a str> {
    let Some(value) = value else { return Ok("") };
    let data = value
        .as_str()
        .ok_or_else(|| invalid("invalid BGE-M3 attribute type"))?;
    if !(HEADER..=HEADER + ENTRY * maximum as usize).contains(&data.len())
        || !(data.len() - HEADER).is_multiple_of(ENTRY)
        || !data
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        || data[..64] != identity.pipeline_digest.value
        || data[64..128] != *blake3::hash(text.as_bytes()).to_hex().as_str()
    {
        return Err(invalid(
            "inconsistent BGE-M3 attachment, model or source text",
        ));
    }
    Ok(data)
}

pub(in crate::engine) fn claim_payload<'a>(
    claim: &'a Claim,
    producer: &dyn SparseEmbeddingProducer,
) -> Result<&'a str> {
    let data = payload(
        claim.attributes.get(BGE_M3_ATTRIBUTE),
        &claim.text,
        producer.identity(),
        producer.limits().maximum_non_zero,
    )?;
    pair::verify(&claim.attributes, &claim.embedding, data)?;
    Ok(data)
}

pub(in crate::engine) fn validate_input(
    config: &crate::engine::DatabaseConfig,
    input: &ObservationInput,
) -> Result<()> {
    let Some(value) = input.attributes.get(BGE_M3_ATTRIBUTE) else {
        return pair::verify(&input.attributes, &input.embedding, "");
    };
    let config = config
        .precomputed_sparse
        .as_ref()
        .ok_or_else(|| invalid("BGE-M3 attachment requires precomputed_sparse configuration"))?;
    let producer = PrecomputedProducer::new(&config.provider)?;
    let data = payload(
        Some(value),
        &input.text,
        producer.identity(),
        producer.maximum,
    )?;
    producer.decode(data).map_err(runtime_error)?;
    pair::verify(&input.attributes, &input.embedding, data)
}

/// Only the projection code supplies validated, content-bound envelopes here.
/// Never advertise text reuse or pass ordinary queries to a model decoder.
#[derive(Debug)]
pub(super) struct PrecomputedProducer {
    model: BgeM3,
    maximum: u32,
}

impl PrecomputedProducer {
    pub(super) fn new(provider: &PagedSparseConfig) -> Result<Self> {
        let model = BgeM3::from_identity(provider.model.clone()).map_err(runtime_error)?;
        Ok(Self {
            maximum: model
                .maximum_tokens()
                .min(provider.delta.maximum_entries_per_document),
            model,
        })
    }
    fn decode(&self, data: &str) -> cognivium_common::Result<SparseEmbedding> {
        let bad = || StableError::new("BGE_M3_CONTRACT", "malformed precomputed sparse row");
        let word = |part: &str| u32::from_str_radix(part, 16).map_err(|_| bad());
        let mut output = SparseEmbedding {
            identity: self.identity().clone(),
            entries: Vec::new(),
            // Projection work measures the encoded record consumed here.
            usage: SparseInferenceUsage {
                input_bytes: data.len() as u64,
                token_count: 2,
                output_non_zero: 0,
            },
        };
        if data.is_empty() {
            return Ok(output);
        }
        if !data.is_ascii()
            || data.len() < HEADER
            || data.len() > self.limits().maximum_input_bytes as usize
            || !(data.len() - HEADER).is_multiple_of(ENTRY)
            || data[..64] != self.identity().pipeline_digest.value
        {
            return Err(bad());
        }
        output.usage.token_count = word(&data[128..HEADER])?;
        output.entries.reserve_exact((data.len() - HEADER) / ENTRY);
        for pos in (HEADER..data.len()).step_by(ENTRY) {
            output.entries.push(SparseEntry {
                term_id: word(&data[pos..pos + 8])?,
                weight: f32::from_bits(word(&data[pos + 8..pos + ENTRY])?),
            });
        }
        output.usage.output_non_zero = output.entries.len() as u32;
        self.model.validate(&output, self.maximum)?;
        Ok(output)
    }
}

impl SparseEmbeddingProducer for PrecomputedProducer {
    fn identity(&self) -> &SparseModelIdentity {
        self.model.identity()
    }
    fn limits(&self) -> SparseEmbeddingLimits {
        SparseEmbeddingLimits {
            maximum_input_bytes: HEADER as u32 + ENTRY as u32 * self.maximum,
            maximum_tokens: self.model.maximum_tokens(),
            maximum_batch_size: 32,
            maximum_non_zero: self.maximum,
        }
    }
    fn estimate_memory(
        &self,
        shape: SparseInferenceShape,
    ) -> cognivium_common::Result<SparseMemoryEstimate> {
        if !(1..=u64::from(self.limits().maximum_batch_size)).contains(&shape.batch_size) {
            return Err(StableError::new(
                "BGE_M3_CONTRACT",
                "invalid projection batch size",
            ));
        }
        let per_row = self.identity().cloned_memory_bytes()? + u64::from(self.maximum) * 8 + 256;
        Ok(SparseMemoryEstimate {
            transient_bytes: 4096,
            output_bytes: shape.batch_size * per_row,
        })
    }
    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<SparseEmbedding> {
        budget.check_deadline()?;
        if request.role != SparseInputRole::Document {
            return Err(StableError::new(
                "BGE_M3_QUERY_REQUIRED",
                "supply a typed precomputed query to hybrid_claim_candidates",
            ));
        }
        let row = self.decode(request.text)?;
        budget.consume_candidates(row.entries.len())?;
        Ok(row)
    }
}

/// Native paged index settings shared by local and precomputed projections.
/// In external mode no model session, bundle or tokenizer is loaded by the database.
#[derive(Debug, Clone)]
pub struct PrecomputedSparseConfig {
    pub provider: PagedSparseConfig,
    pub query_inference_memory_hard_bytes: usize,
    /// Provider-side directory/posting/candidate work.
    pub query_memory_hard_bytes: usize,
    pub maximum_query_io_bytes: u64,
    pub query_timeout_millis: u64,
    /// Staging and declared native transient memory for one buffered
    /// generation projection. This child still competes through the process
    /// retained-memory parent.
    pub generation_memory_hard_bytes: usize,
    pub generation_timeout_millis: u64,
    pub maximum_generation_scrub_io_bytes: u64,
    pub generation_scrub_timeout_millis: u64,
    /// Owned typed mutations plus the declared inference transient peak for
    /// one authoritative commit.
    pub mutation_memory_hard_bytes: usize,
    pub mutation_timeout_millis: u64,
    /// Sorted historical references retained while replaying an artifact to a
    /// fixed durable head.
    pub catch_up_memory_hard_bytes: usize,
    pub maximum_catch_up_commits: u64,
    pub maximum_catch_up_claim_versions: u64,
    pub catch_up_timeout_millis: u64,
}

impl PrecomputedSparseConfig {
    /// Start with bounded paged settings. Tune capacity before publishing a generation.
    pub fn bge_m3(model: &BgeM3) -> Self {
        Self {
            provider: provider_defaults(model.identity().clone()),
            query_inference_memory_hard_bytes: 64 * 1024 * 1024,
            query_memory_hard_bytes: 512 * 1024 * 1024,
            maximum_query_io_bytes: 4 * 1024 * 1024 * 1024,
            query_timeout_millis: 30_000,
            generation_memory_hard_bytes: 512 * 1024 * 1024,
            generation_timeout_millis: 60_000,
            maximum_generation_scrub_io_bytes: 16 * 1024 * 1024 * 1024,
            generation_scrub_timeout_millis: 60_000,
            mutation_memory_hard_bytes: 64 * 1024 * 1024,
            mutation_timeout_millis: 30_000,
            catch_up_memory_hard_bytes: 64 * 1024 * 1024,
            maximum_catch_up_commits: 1_000_000,
            maximum_catch_up_claim_versions: 1_000_000,
            catch_up_timeout_millis: 60_000,
        }
    }

    pub fn build_request(&self) -> Result<IndexBuildRequest> {
        self.provider.validate().map_err(runtime_error)?;
        PrecomputedProducer::new(&self.provider)?;
        Ok(IndexBuildRequest {
            index_id: "claim-sparse".into(),
            provider: INDEX_PROVIDER_ID.into(),
            config: serde_json::to_value(&self.provider)
                .map_err(|_| invalid("cannot serialize sparse provider settings"))?,
        })
    }

    pub(super) fn from_runtime(
        config: &LearnedSparseRuntimeConfig,
        provider: PagedSparseConfig,
    ) -> Self {
        Self {
            provider,
            query_inference_memory_hard_bytes: config.query_inference_memory_hard_bytes,
            query_memory_hard_bytes: config.query_memory_hard_bytes,
            maximum_query_io_bytes: config.maximum_query_io_bytes,
            query_timeout_millis: config.query_timeout_millis,
            generation_memory_hard_bytes: config.generation_memory_hard_bytes,
            generation_timeout_millis: config.generation_timeout_millis,
            maximum_generation_scrub_io_bytes: config.maximum_generation_scrub_io_bytes,
            generation_scrub_timeout_millis: config.generation_scrub_timeout_millis,
            mutation_memory_hard_bytes: config.mutation_memory_hard_bytes,
            mutation_timeout_millis: config.mutation_timeout_millis,
            catch_up_memory_hard_bytes: config.catch_up_memory_hard_bytes,
            maximum_catch_up_commits: config.maximum_catch_up_commits,
            maximum_catch_up_claim_versions: config.maximum_catch_up_claim_versions,
            catch_up_timeout_millis: config.catch_up_timeout_millis,
        }
    }

    pub(in crate::engine) fn validate(&self, resources: &ResourceGovernorConfig) -> Result<()> {
        self.validate_limits(resources)?;
        PrecomputedProducer::new(&self.provider)?;
        Ok(())
    }

    pub(super) fn validate_limits(&self, resources: &ResourceGovernorConfig) -> Result<()> {
        let provider = &self.provider;
        if self.generation_timeout_millis == 0
            || self.generation_timeout_millis > MAX_GENERATION_TIMEOUT_MILLIS
            || self.maximum_generation_scrub_io_bytes == 0
            || self.maximum_generation_scrub_io_bytes > MAX_GENERATION_SCRUB_IO_BYTES
            || self.generation_scrub_timeout_millis == 0
            || self.generation_scrub_timeout_millis > MAX_GENERATION_TIMEOUT_MILLIS
            || self.mutation_timeout_millis == 0
            || self.mutation_timeout_millis > MAX_MUTATION_TIMEOUT_MILLIS
            || self.maximum_catch_up_commits == 0
            || self.maximum_catch_up_commits > MAX_CATCH_UP_COMMITS
            || self.maximum_catch_up_claim_versions == 0
            || self.maximum_catch_up_claim_versions > MAX_CATCH_UP_CLAIM_VERSIONS
            || self.catch_up_timeout_millis == 0
            || self.catch_up_timeout_millis > MAX_CATCH_UP_TIMEOUT_MILLIS
            || self.maximum_query_io_bytes == 0
            || self.maximum_query_io_bytes > MAX_QUERY_IO_BYTES
            || self.query_timeout_millis == 0
            || self.query_timeout_millis > MAX_QUERY_TIMEOUT_MILLIS
        {
            return Err(invalid("learned-sparse runtime limits are inconsistent"));
        }
        resources
            .validate_child_memory_limit(self.query_inference_memory_hard_bytes)
            .map_err(|error| invalid_stable("query inference memory", error))?;
        resources
            .validate_child_memory_limit(self.query_memory_hard_bytes)
            .map_err(|error| invalid_stable("query memory", error))?;
        resources
            .validate_child_memory_limit(self.generation_memory_hard_bytes)
            .map_err(|error| invalid_stable("generation memory", error))?;
        resources
            .validate_child_memory_limit(self.mutation_memory_hard_bytes)
            .map_err(|error| invalid_stable("mutation memory", error))?;
        resources
            .validate_child_memory_limit(self.catch_up_memory_hard_bytes)
            .map_err(|error| invalid_stable("catch-up memory", error))?;
        provider
            .validate()
            .map_err(|error| invalid_stable("provider config", error))?;
        if provider
            .minimum_query_memory_bytes()
            .map_err(|error| invalid_stable("provider query memory", error))?
            > self.query_memory_hard_bytes
        {
            return Err(invalid(
                "learned-sparse query pool cannot admit its minimum posting read plan",
            ));
        }

        Ok(())
    }
}

pub(super) fn provider_defaults(model: SparseModelIdentity) -> PagedSparseConfig {
    use cognivium_index_sparse_paged::{
        BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseQueryLimits,
        PostingArtifactBuildLimits, PostingExtentReadLimits, PostingPageLimits,
        SparseArtifactMetaLimits, SparseDeltaLimits, TermDirectoryLimits,
    };

    let terms = TermDirectoryLimits {
        leaf_page_bytes: 32 * 1024,
        maximum_root_bytes: 4 * 1024 * 1024,
        maximum_entries: 100_000,
        maximum_leaves: 100_000,
        maximum_tenant_bytes: 256,
        maximum_resource_id_bytes: 512,
        maximum_directory_bytes: 1024 * 1024 * 1024,
    };
    let documents = DocumentDirectoryLimits {
        leaf_page_bytes: 32 * 1024,
        maximum_root_bytes: 4 * 1024 * 1024,
        maximum_entries: 100_000,
        maximum_leaves: 100_000,
        maximum_tenant_bytes: 256,
        maximum_resource_id_bytes: 512,
        maximum_directory_bytes: 1024 * 1024 * 1024,
        maximum_total_sparse_entries: 10_000_000,
    };
    let page = PostingPageLimits {
        maximum_page_bytes: 32 * 1024,
        maximum_records: 1_024,
        maximum_tenant_bytes: 256,
        maximum_resource_id_bytes: 512,
    };
    let meta = SparseArtifactMetaLimits {
        maximum_meta_bytes: 256 * 1024,
        maximum_documents: 100_000,
        maximum_terms: 100_000,
        maximum_postings: 10_000_000,
        maximum_pages: 1_000_000,
        maximum_binary_file_bytes: 4 * 1024 * 1024 * 1024,
    };
    PagedSparseConfig {
        model,
        build: BufferedSparseArtifactLimits {
            postings: PostingArtifactBuildLimits {
                page,
                directory: terms,
                maximum_terms: 100_000,
                maximum_total_postings: 10_000_000,
                maximum_postings_bytes: 4 * 1024 * 1024 * 1024,
            },
            documents,
            meta,
            maximum_entries_per_document: 2_048,
        },
        query: PagedSparseQueryLimits {
            meta,
            terms,
            documents,
            postings: PostingExtentReadLimits {
                page,
                maximum_extent_bytes: 32 * 1024 * 1024,
                maximum_pages: 1_024,
                maximum_postings: 100_000,
            },
            maximum_query_non_zero: 2_048,
            maximum_result_limit: 10_000,
            maximum_query_candidates: 1_000_000,
            maximum_query_io_bytes: 1024 * 1024 * 1024,
            candidate_memory_bytes: 256,
            decoded_posting_memory_bytes: 640,
            fixed_query_memory_bytes: 64 * 1024,
        },
        delta: SparseDeltaLimits {
            maximum_documents: 100_000,
            maximum_total_entries: 10_000_000,
            maximum_entries_per_document: 2_048,
            maximum_changed_documents: 10_000,
            maximum_overlay_postings: 1_000_000,
            maximum_resident_bytes: 256 * 1024 * 1024,
            maximum_apply_io_bytes: 256 * 1024 * 1024,
        },
        external: cognivium_index_sparse_paged::SparseExternalBuildConfig::default(),
        maximum_open_io_bytes: 16 * 1024 * 1024,
        open_deadline_millis: 30_000,
        scrub_buffer_bytes: 1024 * 1024,
        overlay_pool_bytes: 512 * 1024 * 1024,
    }
}
