//! Native candidate retrieval over one Claim snapshot. No scan fallback.
//! Business eligibility runs in each provider before truncation. Consumers
//! must still check authorization and visibility at the returned snapshot.
use super::indexed_candidates::{
    candidate_error, finish_channel, read_before, read_channel_filtered, validate_channel_index,
};
use super::*;
use cognivium_index_api::{
    CandidateEligibility,
    sparse::{SparseEmbedding, SparseIndexQuery, SparseOutputTransform},
};
use cognivium_ranking::{RankedChannel, RrfLimits, reciprocal_rank_fusion};
use cognivium_types::ScoredId;
use serde::Deserialize;

mod chinese;
mod explain;
use explain::Trace;
pub use explain::{
    HybridChannelCost, HybridCost, HybridExplanation, HybridRank, HybridRerank, HybridRerankBudget,
    HybridRerankContext, HybridReranker, HybridSearchOptions, RrfContribution,
};
mod filters;
mod frozen;
mod optimizer;
use cognivium_index_api::sparse::PreparedSparse;
pub use cognivium_index_api::sparse::{SparseRankMode, SparseRankStats};
use filters::{Filters, Gate};
pub use filters::{HybridAttributePredicate, HybridClaimFilter, HybridPredicateOperator};
pub(super) use frozen::HybridHandles;
pub use frozen::{
    FrozenHybridClaims, HybridGenerations, PreparedHybridFilter, PreparedHybridSparse,
    SparsePreparationStats,
};
pub use optimizer::{HybridAssignment, HybridOptimizer, HybridPolicy, HybridRole, HybridRoute};
use optimizer::{Pricing, run_reserved};
type SparsePlan<'a> = Option<(&'a dyn PreparedSparse, SparseRankMode)>;

const MAX_PAGE: usize = 1000;
const TEXT: &str = "claim-fulltext";
const VECTOR: &str = "claim-vector";
const SPARSE: &str = "claim-sparse";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HybridChannel<T> {
    pub input: T,
    pub weight: f32,
    pub limit: usize,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum HybridText {
    /// Already analyzed terms for the configured BM25 index.
    Terms(Vec<String>),
    /// Query-local groups of equivalent phrases. No recursive expansion.
    Chinese {
        text: String,
        aliases: Vec<Vec<String>>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HybridClaimQuery {
    pub fulltext: Option<HybridChannel<HybridText>>,
    pub vector: Option<HybridChannel<Vec<f32>>>,
    pub sparse: Option<HybridChannel<SparseEmbedding>>,
    /// All listed literals must occur in Claim.text before any top-K.
    /// Requires bounded authority point reads during candidate admission.
    pub required_phrases: Vec<String>,
    pub rank_constant: u32,
    pub limit: usize,
    pub snapshot_seq: Option<u64>,
    pub valid_time: TimestampMillis,
    pub max_index_work: usize,
    pub max_index_io_bytes: u64,
    pub deadline_ms: u64,
}

/// Logical counters for the requested authority checks, excluding business callbacks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HybridAuthorityStats {
    pub point_batches: usize,
    pub point_rows: usize,
    pub cache_hits: usize,
    pub payload_bytes: u64,
    pub batch_splits: usize,
    pub bitmap_checks: usize,
    pub bitmap_rejections: usize,
}

#[derive(Debug, Serialize)]
pub struct HybridClaimResponse {
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub authoritative_acl_checked: bool,
    pub channels: BTreeMap<String, IndexedCandidateChannel>,
    pub fused: Vec<ScoredId>,
    pub remaining_index_work: usize,
    pub remaining_index_io_bytes: u64,
    /// Native diagnostics only. Keep the existing wire response stable.
    #[serde(skip)]
    pub authority_stats: HybridAuthorityStats,
    #[serde(skip)]
    pub sparse_rank_stats: Option<SparseRankStats>,
    /// Native per-stage accounting, only when explicitly requested.
    #[serde(skip)]
    pub explanation: Option<Box<HybridExplanation>>,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _memory: QueryResultLease,
}

struct Sources {
    text: Arc<dyn MutableIndex>,
    vector: Arc<dyn MutableIndex>,
    sparse: Option<Arc<dyn MutableIndex>>,
}

impl HybridClaimQuery {
    fn selections(&self) -> [(&'static str, bool); 3] {
        [
            (TEXT, self.fulltext.is_some()),
            (VECTOR, self.vector.is_some()),
            (SPARSE, self.sparse.is_some()),
        ]
    }
    fn admit(&self, db: &Database) -> Result<(ResourceBudget, QueryResultLease)> {
        if !(1..=1000).contains(&self.deadline_ms)
            || !(1..=RetrievalRequest::MAX_INDEX_WORK).contains(&self.max_index_work)
            || !(1..=64 * 1024 * 1024).contains(&self.max_index_io_bytes)
            || !(1..=MAX_PAGE).contains(&self.limit)
            || self.rank_constant == 0
            || self.rank_constant > u32::MAX - MAX_PAGE as u32
        {
            return Err(invalid());
        }
        let deadline = Deadline::after(Duration::from_millis(self.deadline_ms));
        let mut budget =
            ResourceBudget::new(self.max_index_work, self.max_index_io_bytes, deadline);
        let mut count = 0;
        for (weight, limit) in [
            self.fulltext.as_ref().map(|c| (c.weight, c.limit)),
            self.vector.as_ref().map(|c| (c.weight, c.limit)),
            self.sparse.as_ref().map(|c| (c.weight, c.limit)),
        ]
        .into_iter()
        .flatten()
        {
            if !weight.is_finite()
                || weight <= 0.0
                || weight > 1_000_000.0
                || !(1..=MAX_PAGE).contains(&limit)
            {
                return Err(invalid());
            }
            count += limit;
        }
        if count < self.limit {
            return Err(invalid());
        }
        if let Some(channel) = &self.vector {
            let v = &channel.input;
            if v.is_empty() || v.len() > db.config.max_embedding_dimensions {
                return Err(invalid());
            }
            budget
                .consume_candidates(v.len())
                .map_err(candidate_error)?;
            if v.iter().any(|x| !x.is_finite()) {
                return Err(invalid());
            }
        }
        if let Some(channel) = &self.sparse {
            let runtime = db.learned_sparse_runtime.as_ref().ok_or_else(unavailable)?;
            budget.tighten_deadline(runtime.query_deadline());
            let producer = runtime.producer()?;
            let row = &channel.input;
            if self.max_index_io_bytes > runtime.query_io_bytes()
                || row.entries.len() > producer.limits().maximum_non_zero as usize
            {
                return Err(invalid());
            }
            budget
                .consume_candidates(row.entries.len())
                .map_err(candidate_error)?;
            if producer.identity().output_transform == SparseOutputTransform::BgeM3TokenMax {
                crate::BgeM3::from_identity(producer.identity().clone())
                    .and_then(|m| m.validate(row, producer.limits().maximum_non_zero))
                    .map_err(candidate_error)?;
            } else {
                row.validate(producer.identity(), producer.limits())
                    .map_err(candidate_error)?;
            }
        }
        // Bounded channel and fusion scratch, including owned IDs and query copies.
        let bytes = (count * (3 * 4096 + 1024) + 128 * 1024)
            .saturating_add(
                self.vector
                    .as_ref()
                    .map_or(0, |c| c.input.len().saturating_mul(4)),
            )
            .saturating_add(
                self.sparse
                    .as_ref()
                    .map_or(0, |c| c.input.entries.len().saturating_mul(8)),
            );
        let memory = db.query_result_memory.retain_bytes(bytes)?;
        Ok((budget, memory))
    }

    fn check_snapshot(&self, snapshot: u64) -> Result<()> {
        if self.snapshot_seq.is_some_and(|s| s != snapshot) {
            return Err(Error::CodedConflict {
                code: "INDEX_SNAPSHOT_CHANGED".into(),
                message: "hybrid Claim snapshot differs from the requested commit".into(),
            });
        }
        Ok(())
    }
}

impl Database {
    pub fn hybrid_claim_candidates(
        &self,
        tenant: &str,
        request: &HybridClaimQuery,
    ) -> Result<HybridClaimResponse> {
        self.live_hybrid(tenant, request, None, None)
    }
    pub fn hybrid_claim_candidates_filtered(
        &self,
        tenant: &str,
        request: &HybridClaimQuery,
        filter: &mut dyn CandidateEligibility,
    ) -> Result<HybridClaimResponse> {
        self.live_hybrid(tenant, request, None, Some(filter))
    }
    /// Apply temporal visibility and all attributes before each channel's Top K.
    pub fn hybrid_claim_candidates_where(
        &self,
        tenant: &str,
        request: &HybridClaimQuery,
        conditions: &HybridClaimFilter,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        self.live_hybrid(tenant, request, Some(conditions), business)
    }
    fn measure_hybrid(
        &self,
        request: &HybridClaimQuery,
        operation: query_observation::Operation,
        run: impl FnOnce(Instant) -> Result<HybridClaimResponse>,
    ) -> Result<HybridClaimResponse> {
        let started = Instant::now();
        let observation = self.observe_query(operation, started);
        let result = run(started);
        observation.complete(result.as_ref().map(|reply| {
            query_observation::Work {
                output: reply.fused.len(),
                index_work: request
                    .max_index_work
                    .saturating_sub(reply.remaining_index_work),
                index_io: request
                    .max_index_io_bytes
                    .saturating_sub(reply.remaining_index_io_bytes),
                ..Default::default()
            }
        }));
        result
    }

    fn live_hybrid(
        &self,
        tenant: &str,
        request: &HybridClaimQuery,
        conditions: Option<&HybridClaimFilter>,
        filter: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        self.measure_hybrid(request, query_observation::Operation::Hybrid, |started| {
            let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
            let (budget, memory) = request.admit(self)?;
            let deadline = budget.deadline();
            let state = read_before(&self.state, deadline)?;
            let snapshot = state.commit_seq;
            request.check_snapshot(snapshot)?;
            self.check_native_readiness(&request.selections(), deadline)?;
            let sources = Sources {
                text: read_before(&self.claim_index, deadline)?.clone(),
                vector: read_before(&self.claim_vector_index, deadline)?.clone(),
                sparse: read_before(&self.claim_sparse_index, deadline)?.clone(),
            };
            let authority = (conditions.is_some() || !request.required_phrases.is_empty())
                .then(|| {
                    authority::LocalAuthoritySnapshot::capture_before(
                        &self.storage,
                        snapshot,
                        snapshot,
                        deadline,
                    )
                })
                .transpose()?;
            let response = sources.run(
                self,
                &tenant,
                request,
                snapshot,
                authority.as_ref(),
                Filters {
                    gate: conditions.map_or(Gate::None, |f| {
                        Gate::Visible(f, snapshot, request.valid_time)
                    }),
                    business: filter,
                },
                None,
                None,
                budget,
                memory,
                started,
            )?;
            self.check_native_readiness(&request.selections(), deadline)?;
            Ok(response)
        })
    }
}

impl Sources {
    fn sparse_at(&self, db: &Database, snapshot: u64) -> Result<&dyn MutableIndex> {
        let index = self.sparse.as_deref().ok_or_else(unavailable)?;
        validate_channel_index(index, SPARSE, snapshot)?;
        let runtime = db.learned_sparse_runtime.as_ref().ok_or_else(unavailable)?;
        if &index.descriptor().config_digest != runtime.provider_config_digest()
            || index.descriptor().provider.as_str() != "builtin.sparse.paged"
        {
            return Err(unavailable());
        }
        Ok(index)
    }

    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        db: &Database,
        tenant: &TenantId,
        request: &HybridClaimQuery,
        snapshot: u64,
        authority: Option<&authority::LocalAuthoritySnapshot>,
        filters: Filters<'_, '_>,
        plan: SparsePlan<'_>,
        mut trace: Option<Trace<'_, '_>>,
        mut budget: ResourceBudget,
        memory: QueryResultLease,
        started: Instant,
    ) -> Result<HybridClaimResponse> {
        let mut channels = BTreeMap::new();
        let mut sparse_rank_stats = None;
        let mut weights = BTreeMap::new();
        let shared = request
            .selections()
            .iter()
            .filter(|(_, enabled)| *enabled)
            .count()
            > 1;
        let mut eligibility = chinese::Eligibility::new(
            db,
            tenant,
            authority,
            filters,
            &request.required_phrases,
            shared,
            &mut budget,
        )?;
        let route = trace
            .as_mut()
            .map(|t| t.choose(request, &budget))
            .transpose()?
            .flatten();
        if let Some(c) = &request.fulltext
            && route.and_then(|r| r.fulltext).is_some_and(|a| a.depth == 0)
        {
            // Validation still applies to a requested channel which the policy omitted.
            let _analysis = db.query_result_memory.retain_bytes(1024 * 1024)?;
            chinese::terms(&c.input, db.config.max_text_bytes, &mut budget)?;
        }
        if let Some(t) = &mut trace {
            t.admission(&budget)?;
        }
        let step = route.and_then(|r| r.fulltext);
        if let Some(c) = &request.fulltext
            && step.is_none_or(|s| s.depth > 0)
        {
            let limit = step.map_or(c.limit, |s| s.depth);
            let page = run_reserved(&mut budget, step, |allowed| {
                let _analysis = db.query_result_memory.retain_bytes(1024 * 1024)?;
                let terms = chinese::terms(&c.input, db.config.max_text_bytes, allowed)?;
                let query = IndexQuery::FullText {
                    tenant: tenant.clone(),
                    terms,
                    mode: FullTextMode::Any,
                    limit,
                    snapshot: CommitSeq(snapshot),
                };
                read_channel_filtered(
                    self.text.as_ref(),
                    TEXT,
                    query,
                    snapshot,
                    limit,
                    allowed,
                    eligibility.as_filter(),
                )
            })?;
            if let Some(t) = &mut trace {
                t.channel("fulltext", c.weight, limit, &page, &budget)?;
            }
            weights.insert("fulltext", c.weight);
            channels.insert("fulltext".into(), page);
        }
        let step = route.and_then(|r| r.vector);
        if let Some(c) = &request.vector
            && step.is_none_or(|s| s.depth > 0)
        {
            let limit = step.map_or(c.limit, |s| s.depth);
            let page = run_reserved(&mut budget, step, |allowed| {
                let query = IndexQuery::VectorKnn {
                    tenant: tenant.clone(),
                    vector: c.input.clone(),
                    limit,
                    snapshot: CommitSeq(snapshot),
                };
                read_channel_filtered(
                    self.vector.as_ref(),
                    VECTOR,
                    query,
                    snapshot,
                    limit,
                    allowed,
                    eligibility.as_filter(),
                )
            })?;
            if let Some(t) = &mut trace {
                t.channel("vector", c.weight, limit, &page, &budget)?;
            }
            weights.insert("vector", c.weight);
            channels.insert("vector".into(), page);
        }
        let step = route.and_then(|r| r.sparse);
        if let Some(c) = &request.sparse
            && step.is_none_or(|s| s.depth > 0)
        {
            let limit = step.map_or(c.limit, |s| s.depth);
            let page = run_reserved(&mut budget, step, |allowed| {
                let start = Instant::now();
                let index = self.sparse_at(db, snapshot)?;
                let query = SparseIndexQuery {
                    tenant: tenant.clone(),
                    embedding: c.input.clone(),
                    limit: limit as u32,
                    snapshot: CommitSeq(snapshot),
                };
                let rows = if let Some((prepared, mode)) = plan {
                    let (rows, stats) = prepared
                        .search(&query, mode, eligibility.as_filter(), allowed)
                        .map_err(candidate_error)?;
                    sparse_rank_stats = Some(stats);
                    rows
                } else {
                    match eligibility.as_filter() {
                        Some(filter) => index.search_sparse_filtered(&query, filter, allowed),
                        None => index.search_sparse(&query, allowed),
                    }
                    .map_err(candidate_error)?
                };
                finish_channel(index, rows, snapshot, limit, start)
            })?;
            if let Some(t) = &mut trace {
                t.channel("sparse", c.weight, limit, &page, &budget)?;
            }
            weights.insert("sparse", c.weight);
            channels.insert("sparse".into(), page);
        }
        let authority_stats = eligibility.stats;
        drop(eligibility);
        let mut fused = fuse(&channels, &weights, request, &mut budget, trace.as_mut())?;
        let explanation = trace
            .map(|t| {
                t.finish(
                    HybridRerankContext {
                        tenant_id: tenant.as_str(),
                        snapshot_seq: snapshot,
                        valid_time: request.valid_time,
                    },
                    &mut fused,
                    request.limit,
                    &mut budget,
                )
            })
            .transpose()?;
        budget.check_deadline().map_err(candidate_error)?;
        db.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(HybridClaimResponse {
            snapshot_seq: snapshot,
            valid_time: request.valid_time,
            authoritative_acl_checked: false,
            channels,
            fused,
            remaining_index_work: budget.remaining_candidates(),
            remaining_index_io_bytes: budget.remaining_io_bytes(),
            authority_stats,
            sparse_rank_stats,
            elapsed_micros: explanation.as_ref().map_or_else(
                || started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
                |e| e.total.elapsed_micros,
            ),
            explanation,
            _memory: memory,
        })
    }
}

fn fuse(
    channels: &BTreeMap<String, IndexedCandidateChannel>,
    weights: &BTreeMap<&str, f32>,
    request: &HybridClaimQuery,
    budget: &mut ResourceBudget,
    mut trace: Option<&mut Trace<'_, '_>>,
) -> Result<Vec<ScoredId>> {
    let mut items = Vec::new();
    for (name, channel) in channels {
        budget
            .consume_candidates(channel.scores.len())
            .map_err(candidate_error)?;
        if !channel.scores.is_empty() {
            items.push((
                name.as_str(),
                channel
                    .scores
                    .iter()
                    .map(|item| &item.id)
                    .collect::<Vec<_>>(),
            ));
        }
    }
    if items.is_empty() {
        return Ok(vec![]);
    }
    let ranked = items
        .iter()
        .map(|(name, ids)| RankedChannel {
            name,
            weight: weights[name],
            items: ids,
        })
        .collect::<Vec<_>>();
    let rows = reciprocal_rank_fusion(
        &ranked,
        RrfLimits {
            rank_constant: request.rank_constant,
            maximum_channels: 3,
            maximum_items_per_channel: MAX_PAGE as u32,
            maximum_unique_candidates: 3 * MAX_PAGE as u32,
        },
    )
    .map_err(candidate_error)?;
    let depth = trace
        .as_ref()
        .map_or(request.limit, |t| t.depth(request.limit));
    Ok(rows
        .into_iter()
        .take(depth)
        .map(|row| {
            if let Some(t) = &mut trace {
                t.output.ranks.push(HybridRank {
                    fusion_rank: t.output.ranks.len() + 1,
                    fusion_score: row.score,
                    contributions: row.contributions,
                    rerank_score: None,
                });
            }
            ScoredId {
                id: row.id.clone(),
                score: row.score,
            }
        })
        .collect())
}

fn unavailable() -> Error {
    Error::CodedConflict {
        code: "INDEX_NOT_READY".into(),
        message: "requested hybrid generation is unavailable or incompatible".into(),
    }
}
fn invalid() -> Error {
    Error::InvalidInput("hybrid Claim query exceeds its channel or resource bounds".into())
}

impl<T> std::fmt::Debug for HybridChannel<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridChannel").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for HybridText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridText").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for HybridClaimQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridClaimQuery").finish_non_exhaustive()
    }
}
