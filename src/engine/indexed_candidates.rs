//! Native, scored, bounded Claim candidates. These are NOT authoritative facts.
//! Consumers must recheck Claims at the returned snapshot before using them.
use super::*;
use cognivium_types::{CandidateSet, ScoredId};
use serde::{Deserialize, Serialize};

const INDEX_IO_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ID_BYTES: usize = 4096;
const MAX_DEADLINE_MS: u64 = 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexedCandidatesRequest {
    /// Terms already analyzed for the configured full-text index.
    pub terms: Vec<String>,
    pub vector: Vec<f32>,
    /// Graph seeds must have been authoritatively checked by the consumer.
    pub graph_seeds: Vec<String>,
    pub graph_hops: u8,
    pub limit: usize,
    pub snapshot_seq: Option<u64>,
    pub valid_time: Option<TimestampMillis>,
    pub max_index_work: usize,
    pub max_index_io_bytes: u64,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IndexedCandidateChannel {
    pub index_id: String,
    pub provider_id: String,
    pub generation: u64,
    pub watermark: u64,
    pub elapsed_micros: u64,
    pub scores: Vec<ScoredId>,
    /// A full top-K page may omit further matches; it is not a corpus count.
    pub at_candidate_limit: bool,
    pub adjacency_visits: Option<u64>,
    /// A short approximate page cannot establish that no other match exists.
    #[serde(default)]
    pub approximate: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IndexedCandidatesResponse {
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub authoritative_acl_checked: bool,
    pub channels: BTreeMap<String, IndexedCandidateChannel>,
    pub remaining_index_work: usize,
    pub remaining_index_io_bytes: u64,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _result_memory: Option<QueryResultLease>,
}

impl Database {
    /// Read native index scores without an authority scan or exact fallback.
    ///
    /// Only the current durable snapshot is accepted by these mutable index
    /// handles. Keep the returned snapshot when performing bounded Claim point
    /// queries. An index/limit/epoch failure returns an error, never a partial
    /// response or a hidden scan. Legacy `retrieve` behavior is unchanged.
    pub fn indexed_claim_candidates(
        &self,
        tenant: &str,
        request: &IndexedCandidatesRequest,
    ) -> Result<IndexedCandidatesResponse> {
        self.indexed_claim_candidates_eligible(tenant, request, None)
    }

    /// Text/vector eligibility inside native providers. Unsupported
    /// channels fail before reads; their unfiltered APIs retain prior behavior.
    pub fn indexed_claim_candidates_filtered(
        &self,
        tenant: &str,
        request: &IndexedCandidatesRequest,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
    ) -> Result<IndexedCandidatesResponse> {
        if !request.graph_seeds.is_empty() {
            return Err(Error::InvalidInput(
                "filtered mutable candidates support only text and vector channels".into(),
            ));
        }
        self.indexed_claim_candidates_eligible(tenant, request, Some(eligibility))
    }

    fn indexed_claim_candidates_eligible(
        &self,
        tenant: &str,
        request: &IndexedCandidatesRequest,
        mut eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
    ) -> Result<IndexedCandidatesResponse> {
        let started = Instant::now();
        let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
        validate(request, &self.config)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let mut budget =
            ResourceBudget::new(request.max_index_work, request.max_index_io_bytes, deadline);
        budget
            .consume_candidates(
                request
                    .terms
                    .len()
                    .saturating_add(request.graph_seeds.len()),
            )
            .map_err(candidate_error)?;
        // Reserve bounded output capacity BEFORE invoking a provider. IDs are
        // limited to 4096 bytes by the types contract. The SPI owns its own
        // transient index memory; this lease accounts retained result data.
        let channels = usize::from(!request.terms.is_empty())
            + usize::from(!request.vector.is_empty())
            + usize::from(!request.graph_seeds.is_empty());
        let admitted = request
            .limit
            .checked_mul(channels)
            .and_then(|count| count.checked_mul(2 * MAX_ID_BYTES + 256))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| Error::InvalidInput("candidate memory size overflow".into()))?;
        let memory = self.query_result_memory.retain_bytes(admitted)?;
        let state = read_before(&self.state, deadline)?;
        let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot != state.commit_seq {
            return Err(Error::CodedConflict {
                code: "INDEX_SNAPSHOT_CHANGED".into(),
                message: "native mutable indexes require the current durable snapshot".into(),
            });
        }
        let valid_time = request.valid_time.unwrap_or_else(now_millis);
        self.check_candidate_readiness(request, deadline)?;
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        let mut output = BTreeMap::new();
        if !request.terms.is_empty() {
            let index = read_before(&self.claim_index, deadline)?.clone();
            output.insert(
                "fulltext".into(),
                read_channel_filtered(
                    index.as_ref(),
                    "claim-fulltext",
                    IndexQuery::FullText {
                        tenant: tenant.clone(),
                        terms: request.terms.clone(),
                        mode: FullTextMode::Any,
                        limit: request.limit,
                        snapshot: CommitSeq(snapshot),
                    },
                    snapshot,
                    request.limit,
                    &mut budget,
                    eligibility
                        .as_mut()
                        .map(|f| &mut **f as &mut dyn cognivium_index_api::CandidateEligibility),
                )?,
            );
        }
        if !request.vector.is_empty() {
            let index = read_before(&self.claim_vector_index, deadline)?.clone();
            output.insert(
                "vector".into(),
                read_channel_filtered(
                    index.as_ref(),
                    "claim-vector",
                    IndexQuery::VectorKnn {
                        tenant: tenant.clone(),
                        vector: request.vector.clone(),
                        limit: request.limit,
                        snapshot: CommitSeq(snapshot),
                    },
                    snapshot,
                    request.limit,
                    &mut budget,
                    eligibility,
                )?,
            );
        }
        if !request.graph_seeds.is_empty() {
            let index = read_before(&self.claim_graph_index, deadline)?.clone();
            let seeds = request
                .graph_seeds
                .iter()
                .map(|id| ResourceId::parse(id.clone()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(candidate_error)?;
            output.insert(
                "graph".into(),
                read_channel(
                    index.as_ref(),
                    "claim-graph",
                    IndexQuery::GraphExpand {
                        tenant,
                        seeds,
                        relationship_types: BTreeSet::new(),
                        max_hops: request.graph_hops,
                        limit: request.limit,
                        valid_at: valid_time,
                        snapshot: CommitSeq(snapshot),
                    },
                    snapshot,
                    request.limit,
                    &mut budget,
                )?,
            );
        }
        budget.check_deadline().map_err(candidate_error)?;
        self.check_candidate_readiness(request, deadline)?;
        Ok(IndexedCandidatesResponse {
            snapshot_seq: snapshot,
            valid_time,
            authoritative_acl_checked: false,
            channels: output,
            remaining_index_work: budget.remaining_candidates(),
            remaining_index_io_bytes: budget.remaining_io_bytes(),
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _result_memory: Some(memory),
        })
    }

    fn check_candidate_readiness(
        &self,
        request: &IndexedCandidatesRequest,
        deadline: Deadline,
    ) -> Result<()> {
        self.check_native_readiness(
            &[
                ("claim-fulltext", !request.terms.is_empty()),
                ("claim-vector", !request.vector.is_empty()),
                ("claim-graph", !request.graph_seeds.is_empty()),
            ],
            deadline,
        )
    }

    pub(super) fn check_native_readiness(
        &self,
        selections: &[(&str, bool)],
        deadline: Deadline,
    ) -> Result<()> {
        let pending = loop {
            deadline.check().map_err(candidate_error)?;
            match self.rebuild_queue.try_lock() {
                Ok(queue) => break queue,
                Err(std::sync::TryLockError::Poisoned(error)) => return Err(lock_error(error)),
                Err(std::sync::TryLockError::WouldBlock) => {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        for &(id, selected) in selections {
            let id = IndexId::parse(id).map_err(candidate_error)?;
            if selected && pending.contains_key(&id) {
                return Err(Error::CodedConflict {
                    code: "INDEX_NOT_READY".into(),
                    message: format!(
                        "selected index {} requires maintenance; scan fallback is disabled",
                        id.as_str()
                    ),
                });
            }
        }
        Ok(())
    }
}

fn validate(request: &IndexedCandidatesRequest, config: &DatabaseConfig) -> Result<()> {
    let term_bytes = request
        .terms
        .iter()
        .try_fold(0usize, |total, term| total.checked_add(term.len()));
    if request.limit == 0
        || request.limit > 100_000
        || request.max_index_work == 0
        || request.max_index_work > RetrievalRequest::MAX_INDEX_WORK
        || request.max_index_io_bytes == 0
        || request.max_index_io_bytes > INDEX_IO_BYTES
        || request.deadline_ms == 0
        || request.deadline_ms > MAX_DEADLINE_MS
        || request.graph_hops > 8
        || (!request.graph_seeds.is_empty() && request.graph_hops == 0)
        || request.graph_seeds.len() > request.limit
        || request.vector.len() > config.max_embedding_dimensions
        || request.vector.iter().any(|value| !value.is_finite())
        || request
            .terms
            .iter()
            .any(|term| term.trim().is_empty() || term.len() > MAX_ID_BYTES)
        || term_bytes.is_none_or(|bytes| bytes > config.max_text_bytes)
        || (request.terms.is_empty() && request.vector.is_empty() && request.graph_seeds.is_empty())
    {
        return Err(Error::InvalidInput(
            "native candidate request exceeds its supported bounds".into(),
        ));
    }
    Ok(())
}

pub(super) fn read_channel(
    index: &dyn Index,
    expected_id: &str,
    query: IndexQuery,
    snapshot: u64,
    maximum: usize,
    budget: &mut ResourceBudget,
) -> Result<IndexedCandidateChannel> {
    read_channel_filtered(index, expected_id, query, snapshot, maximum, budget, None)
}

pub(super) fn read_channel_filtered(
    index: &dyn Index,
    expected_id: &str,
    query: IndexQuery,
    snapshot: u64,
    maximum: usize,
    budget: &mut ResourceBudget,
    eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
) -> Result<IndexedCandidateChannel> {
    let started = Instant::now();
    validate_channel_index(index, expected_id, snapshot)?;
    let candidates = match eligibility {
        Some(filter) => index.search_filtered(&query, filter, budget),
        None => index.search(&query, budget),
    }
    .map_err(candidate_error)?;
    finish_channel(index, candidates, snapshot, maximum, started)
}

pub(super) fn validate_channel_index(
    index: &dyn Index,
    expected_id: &str,
    snapshot: u64,
) -> Result<()> {
    let descriptor = index.descriptor();
    if descriptor.id.as_str() != expected_id
        || descriptor.provider.as_str() == "builtin.memory.hybrid"
    {
        return Err(Error::CodedConflict {
            code: "INDEX_NOT_READY".into(),
            message: format!(
                "selected index {expected_id} has no native runtime; scan fallback is disabled"
            ),
        });
    }
    if descriptor.domain != Domain::Claim
        || index.watermark().delta_seq != CommitSeq(snapshot)
        || index.stale_since().is_some_and(|since| since.0 <= snapshot)
    {
        return Err(Error::CodedConflict {
            code: "INDEX_SNAPSHOT_CHANGED".into(),
            message: "candidate index is stale or has the wrong domain".into(),
        });
    }
    Ok(())
}

pub(super) fn finish_channel(
    index: &dyn Index,
    candidates: CandidateSet,
    snapshot: u64,
    maximum: usize,
    started: Instant,
) -> Result<IndexedCandidateChannel> {
    let descriptor = index.descriptor();
    validate_candidates(&candidates, snapshot, maximum)?;
    let adjacency_visits = candidates
        .filter_provenance
        .filters
        .iter()
        .find_map(|value| value.strip_prefix("adjacency_visits:"))
        .and_then(|value| value.parse().ok());
    let mut scores = candidates.scores;
    scores.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    Ok(IndexedCandidateChannel {
        index_id: descriptor.id.as_str().into(),
        provider_id: descriptor.provider.as_str().into(),
        generation: descriptor.generation.0,
        watermark: index.watermark().delta_seq.0,
        elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
        at_candidate_limit: scores.len() == maximum,
        scores,
        adjacency_visits,
        approximate: descriptor.id.as_str() == "claim-vector",
    })
}

fn validate_candidates(candidates: &CandidateSet, snapshot: u64, maximum: usize) -> Result<()> {
    candidates.validate().map_err(candidate_error)?;
    let unique = candidates
        .scores
        .iter()
        .map(|scored| scored.id.as_str())
        .collect::<BTreeSet<_>>();
    if candidates.domain != Domain::Claim
        || candidates.snapshot != CommitSeq(snapshot)
        || candidates.authoritative_acl_checked
        || candidates.ids.len() > maximum
        || candidates.scores.len() != candidates.ids.len()
        || unique.len() != candidates.scores.len()
        || unique
            .iter()
            .any(|id| id.is_empty() || id.len() > MAX_ID_BYTES)
    {
        return Err(Error::CodedConflict {
            code: "INVALID_CANDIDATE_SET".into(),
            message: "native candidate identity, scores, snapshot or scope contract is invalid"
                .into(),
        });
    }
    Ok(())
}

pub(super) fn candidate_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        return Error::DeadlineExceeded;
    }
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

pub(super) fn read_before<T>(
    lock: &RwLock<T>,
    deadline: Deadline,
) -> Result<std::sync::RwLockReadGuard<'_, T>> {
    loop {
        deadline.check().map_err(candidate_error)?;
        match lock.try_read() {
            Ok(guard) => return Ok(guard),
            Err(std::sync::TryLockError::Poisoned(error)) => return Err(lock_error(error)),
            Err(std::sync::TryLockError::WouldBlock) => {
                std::thread::sleep(Duration::from_millis(1))
            }
        }
    }
}
