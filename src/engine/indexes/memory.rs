use super::*;

use cognivium_common::{MemoryReservation, SharedMemoryBudget, StableError};
use cognivium_index_api::AnalyzedToken;
use cognivium_types::CandidateSet;

const GOVERNED_SEED_FIXED_BYTES: usize = 4 * 1024;
// One provider candidate can own the ID in both IdSet and scores, plus tree
// nodes, vector capacity and allocator metadata. This deliberately exceeds
// the public identifier limit and is reserved before provider execution.
const GOVERNED_SEED_BYTES_PER_CANDIDATE: usize = 10 * 1024;
const GOVERNED_SEED_IO_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum GovernedMemorySeedKind {
    Fulltext,
    Attribute,
    Temporal,
}

pub(in crate::engine) struct GovernedMemorySeedPlan {
    pub(in crate::engine) candidates: CandidateSet,
    pub(in crate::engine) kind: GovernedMemorySeedKind,
    pub(in crate::engine) generation: u64,
    pub(in crate::engine) watermark: u64,
    pub(in crate::engine) _candidate_memory: MemoryReservation,
}

pub(in crate::engine) enum GovernedMemorySeedAttempt {
    NotApplicable,
    Planned(GovernedMemorySeedPlan),
    Fallback(String),
}

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn plan_governed_memory_seed(
    fulltext: Option<&dyn Index>,
    temporal: Option<&dyn Index>,
    tenant: &str,
    request: &MemorySearchRequest,
    query_terms: Option<&[AnalyzedToken]>,
    snapshot: u64,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<GovernedMemorySeedAttempt> {
    let (index, kind, query) = if let Some(terms) = query_terms {
        let Some(index) = fulltext else {
            return Ok(GovernedMemorySeedAttempt::Fallback(
                "MEMORY_FULLTEXT_INDEX_UNAVAILABLE".into(),
            ));
        };
        let tenant = TenantId::parse(tenant).map_err(index_error)?;
        let terms = terms.iter().map(|token| token.term.clone()).collect();
        let mode = match request.text_mode {
            MemoryTextMode::Any => FullTextMode::Any,
            MemoryTextMode::All => FullTextMode::All,
        };
        (
            index,
            GovernedMemorySeedKind::Fulltext,
            IndexQuery::FullText {
                tenant,
                terms,
                mode,
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            },
        )
    } else if let Some(agent) = request.agent_id.as_deref() {
        let Some(index) = temporal else {
            return Ok(GovernedMemorySeedAttempt::Fallback(
                "MEMORY_TEMPORAL_INDEX_UNAVAILABLE".into(),
            ));
        };
        (
            index,
            GovernedMemorySeedKind::Attribute,
            IndexQuery::Exact {
                tenant: TenantId::parse(tenant).map_err(index_error)?,
                field: "agent_id".into(),
                value: agent.into(),
                snapshot: CommitSeq(snapshot),
            },
        )
    } else if request.event_from.is_some() || request.event_to.is_some() {
        let Some(index) = temporal else {
            return Ok(GovernedMemorySeedAttempt::Fallback(
                "MEMORY_TEMPORAL_INDEX_UNAVAILABLE".into(),
            ));
        };
        (
            index,
            GovernedMemorySeedKind::Temporal,
            IndexQuery::Range {
                tenant: TenantId::parse(tenant).map_err(index_error)?,
                field: "event_time".into(),
                lower: request.event_from.map(ordered_time).transpose()?,
                upper: request.event_to.map(ordered_time).transpose()?,
                include_lower: true,
                include_upper: false,
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            },
        )
    } else if request.kinds.len() == 1 {
        let Some(index) = temporal else {
            return Ok(GovernedMemorySeedAttempt::Fallback(
                "MEMORY_TEMPORAL_INDEX_UNAVAILABLE".into(),
            ));
        };
        (
            index,
            GovernedMemorySeedKind::Attribute,
            IndexQuery::Exact {
                tenant: TenantId::parse(tenant).map_err(index_error)?,
                field: "kind".into(),
                value: memory_kind_name(request.kinds[0]).into(),
                snapshot: CommitSeq(snapshot),
            },
        )
    } else if !request.kinds.is_empty() {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_MULTI_KIND_UNSUPPORTED".into(),
        ));
    } else {
        return Ok(GovernedMemorySeedAttempt::NotApplicable);
    };

    if index.descriptor().domain != Domain::Memory
        || index.watermark().delta_seq != CommitSeq(snapshot)
    {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_CONTRACT_MISMATCH".into(),
        ));
    }
    deadline.check().map_err(index_error)?;
    let bytes = request
        .max_candidates
        .checked_mul(GOVERNED_SEED_BYTES_PER_CANDIDATE)
        .and_then(|bytes| bytes.checked_add(GOVERNED_SEED_FIXED_BYTES))
        .ok_or_else(|| Error::Backpressure {
            code: "MEMORY_INDEX_CANDIDATE_MEMORY".into(),
            message: "Memory index candidate bound exceeds address space".into(),
        })?;
    let mut candidate_memory = memory.reserve(bytes).map_err(|error| Error::Backpressure {
        code: "MEMORY_INDEX_CANDIDATE_MEMORY".into(),
        message: format!(
            "Memory index candidate memory unavailable: {}",
            error.message
        ),
    })?;
    let mut work = ResourceBudget::new(request.max_candidates, GOVERNED_SEED_IO_BYTES, deadline);
    let candidates = match index.search(&query, &mut work) {
        Ok(candidates) => candidates,
        Err(error) if governed_seed_resource_failure(&error) => {
            return Err(governed_seed_resource_error(error));
        }
        Err(error) => return Ok(GovernedMemorySeedAttempt::Fallback(error.code)),
    };
    if index.watermark().delta_seq != CommitSeq(snapshot) {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_WATERMARK_RACE".into(),
        ));
    }
    if let Err(error) = candidates.validate() {
        return Ok(GovernedMemorySeedAttempt::Fallback(error.code));
    }
    if candidates.scores.len() > candidates.ids.len()
        || candidates.scores.capacity() > request.max_candidates
    {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_SCORE_CARDINALITY".into(),
        ));
    }
    if candidates.domain != Domain::Memory || candidates.snapshot != CommitSeq(snapshot) {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_RESULT_CONTRACT_MISMATCH".into(),
        ));
    }
    if candidates.ids.len() >= request.max_candidates {
        return Ok(GovernedMemorySeedAttempt::Fallback(
            "MEMORY_INDEX_POSSIBLY_TRUNCATED".into(),
        ));
    }
    let retained_entries = candidates.ids.len().max(candidates.scores.capacity());
    let retained_bytes = retained_entries
        .checked_mul(GOVERNED_SEED_BYTES_PER_CANDIDATE)
        .and_then(|bytes| bytes.checked_add(GOVERNED_SEED_FIXED_BYTES))
        .ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "Memory index candidate retained bound overflowed".into(),
        })?;
    candidate_memory
        .shrink(bytes - retained_bytes)
        .map_err(|_| Error::Corruption {
            offset: 0,
            reason: "Memory index candidate reservation could not be reduced".into(),
        })?;
    Ok(GovernedMemorySeedAttempt::Planned(GovernedMemorySeedPlan {
        candidates,
        kind,
        generation: index.descriptor().generation.0,
        // Both the pre- and post-search checks proved this fixed snapshot.
        // Do not sample the mutable lease a third time for trace metadata.
        watermark: snapshot,
        _candidate_memory: candidate_memory,
    }))
}

fn governed_seed_resource_failure(error: &StableError) -> bool {
    error.retryable
        || matches!(
            error.code.as_str(),
            "DEADLINE_EXCEEDED"
                | "BUDGET_EXCEEDED"
                | "ARTIFACT_MEMORY"
                | "INDEX_MEMORY"
                | "MEMORY_BUDGET_EXCEEDED"
                | "DEVICE_CAPACITY"
        )
}

fn governed_seed_resource_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    }
}

#[derive(Debug)]
pub(in crate::engine) struct MemoryCandidatePlan {
    pub ids: BTreeSet<String>,
    pub fulltext_generation: u64,
    pub fulltext_watermark: u64,
    pub temporal_generation: u64,
    pub temporal_watermark: u64,
    pub fulltext_candidates: Option<usize>,
    pub attribute_candidates: Option<usize>,
    pub temporal_candidates: Option<usize>,
}

#[derive(Debug)]
pub(in crate::engine) enum MemoryIndexAttempt {
    NotApplicable,
    Planned(MemoryCandidatePlan),
    Fallback(String),
}

#[derive(Clone, Copy)]
struct MemoryIndexQueryContext {
    snapshot: u64,
    max_candidates: usize,
    started: Instant,
    deadline: Duration,
}

impl Database {
    pub(in crate::engine) fn plan_memory_candidates(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
        query_terms: Option<&BTreeSet<String>>,
        snapshot: u64,
        started: Instant,
        deadline: Duration,
    ) -> Result<MemoryIndexAttempt> {
        if request.agent_id.is_none()
            && request.kinds.is_empty()
            && query_terms.is_none()
            && request.event_from.is_none()
            && request.event_to.is_none()
        {
            return Ok(MemoryIndexAttempt::NotApplicable);
        }
        let fulltext = self
            .memory_fulltext_index
            .read()
            .map_err(lock_error)?
            .clone();
        let temporal = self
            .memory_temporal_index
            .read()
            .map_err(lock_error)?
            .clone();
        let fulltext_watermark = fulltext.watermark().delta_seq.0;
        let temporal_watermark = temporal.watermark().delta_seq.0;
        if fulltext.descriptor().domain != Domain::Memory
            || temporal.descriptor().domain != Domain::Memory
            || fulltext_watermark != snapshot
            || temporal_watermark != snapshot
        {
            return Ok(MemoryIndexAttempt::Fallback(
                "MEMORY_INDEX_CONTRACT_MISMATCH".into(),
            ));
        }

        if deadline.saturating_sub(started.elapsed()).is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let tenant_id = TenantId::parse(tenant).map_err(index_error)?;
        let context = MemoryIndexQueryContext {
            snapshot,
            max_candidates: request.max_candidates,
            started,
            deadline,
        };
        let selective_shortcut = match fulltext.statistics() {
            Ok(statistics) => {
                fulltext.descriptor().provider.as_str() == "builtin.bm25"
                    && statistics.entries >= 10_000
            }
            Err(error) => return Ok(MemoryIndexAttempt::Fallback(error.code)),
        };
        let mut total_candidates = 0_usize;
        let mut selections = Vec::new();
        let mut fulltext_candidates = None;
        let mut attribute_candidates = None;
        let mut temporal_candidates = None;

        if let Some(terms) = query_terms {
            let mut text_ids: Option<BTreeSet<String>> = None;
            let term_groups: Vec<Vec<String>> = match request.text_mode {
                MemoryTextMode::Any => vec![terms.iter().cloned().collect()],
                MemoryTextMode::All => terms.iter().cloned().map(|term| vec![term]).collect(),
            };
            for group in term_groups {
                let query = IndexQuery::FullText {
                    tenant: tenant_id.clone(),
                    terms: group,
                    mode: FullTextMode::Any,
                    limit: request.max_candidates,
                    snapshot: CommitSeq(snapshot),
                };
                let ids = match search_memory_index(fulltext.as_ref(), &query, context) {
                    Ok(ids) => ids,
                    Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
                };
                if let Err(code) = consume_memory_plan_candidates(
                    &mut total_candidates,
                    ids.len(),
                    request.max_candidates,
                ) {
                    return Ok(MemoryIndexAttempt::Fallback(code));
                }
                text_ids = Some(match text_ids {
                    Some(current) => current.intersection(&ids).cloned().collect(),
                    None => ids,
                });
            }
            let ids = text_ids.unwrap_or_default();
            fulltext_candidates = Some(ids.len());
            if selective_shortcut && ids.len() <= selective_candidate_cutoff(request.max_candidates)
            {
                return Ok(MemoryIndexAttempt::Planned(MemoryCandidatePlan {
                    ids,
                    fulltext_generation: fulltext.descriptor().generation.0,
                    fulltext_watermark,
                    temporal_generation: temporal.descriptor().generation.0,
                    temporal_watermark,
                    fulltext_candidates,
                    attribute_candidates,
                    temporal_candidates,
                }));
            }
            selections.push(ids);
        }

        let mut attribute_ids: Option<BTreeSet<String>> = None;
        if let Some(agent_id) = &request.agent_id {
            let ids = match exact_memory_candidates(
                temporal.as_ref(),
                tenant_id.clone(),
                "agent_id",
                agent_id,
                context,
            ) {
                Ok(ids) => ids,
                Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
            };
            if let Err(code) = consume_memory_plan_candidates(
                &mut total_candidates,
                ids.len(),
                request.max_candidates,
            ) {
                return Ok(MemoryIndexAttempt::Fallback(code));
            }
            attribute_ids = Some(ids);
        }
        if !request.kinds.is_empty() {
            let mut kind_ids = BTreeSet::new();
            for kind in &request.kinds {
                let ids = match exact_memory_candidates(
                    temporal.as_ref(),
                    tenant_id.clone(),
                    "kind",
                    memory_kind_name(*kind),
                    context,
                ) {
                    Ok(ids) => ids,
                    Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
                };
                if let Err(code) = consume_memory_plan_candidates(
                    &mut total_candidates,
                    ids.len(),
                    request.max_candidates,
                ) {
                    return Ok(MemoryIndexAttempt::Fallback(code));
                }
                kind_ids.extend(ids);
                if kind_ids.len() > request.max_candidates {
                    return Ok(MemoryIndexAttempt::Fallback(
                        "MEMORY_INDEX_CANDIDATE_BUDGET".into(),
                    ));
                }
            }
            attribute_ids = Some(match attribute_ids {
                Some(current) => current.intersection(&kind_ids).cloned().collect(),
                None => kind_ids,
            });
        }
        if let Some(ids) = attribute_ids {
            attribute_candidates = Some(ids.len());
            selections.push(ids);
        }

        if request.event_from.is_some() || request.event_to.is_some() {
            let query = IndexQuery::Range {
                tenant: tenant_id,
                field: "event_time".into(),
                lower: request.event_from.map(ordered_time).transpose()?,
                upper: request.event_to.map(ordered_time).transpose()?,
                include_lower: true,
                include_upper: false,
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            };
            let ids = match search_memory_index(temporal.as_ref(), &query, context) {
                Ok(ids) => ids,
                Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
            };
            if let Err(code) = consume_memory_plan_candidates(
                &mut total_candidates,
                ids.len(),
                request.max_candidates,
            ) {
                return Ok(MemoryIndexAttempt::Fallback(code));
            }
            temporal_candidates = Some(ids.len());
            selections.push(ids);
        }

        selections.sort_by_key(BTreeSet::len);
        let mut selections = selections.into_iter();
        let Some(mut ids) = selections.next() else {
            return Ok(MemoryIndexAttempt::NotApplicable);
        };
        for selection in selections {
            ids = ids.intersection(&selection).cloned().collect();
        }
        Ok(MemoryIndexAttempt::Planned(MemoryCandidatePlan {
            ids,
            fulltext_generation: fulltext.descriptor().generation.0,
            fulltext_watermark,
            temporal_generation: temporal.descriptor().generation.0,
            temporal_watermark,
            fulltext_candidates,
            attribute_candidates,
            temporal_candidates,
        }))
    }
}

fn selective_candidate_cutoff(max_candidates: usize) -> usize {
    (max_candidates / 100).clamp(1, 1_024)
}

fn exact_memory_candidates(
    index: &dyn Index,
    tenant: TenantId,
    field: &str,
    value: &str,
    context: MemoryIndexQueryContext,
) -> std::result::Result<BTreeSet<String>, String> {
    let query = IndexQuery::Exact {
        tenant,
        field: field.into(),
        value: value.into(),
        snapshot: CommitSeq(context.snapshot),
    };
    search_memory_index(index, &query, context)
}

fn search_memory_index(
    index: &dyn Index,
    query: &IndexQuery,
    context: MemoryIndexQueryContext,
) -> std::result::Result<BTreeSet<String>, String> {
    let remaining = context.deadline.saturating_sub(context.started.elapsed());
    if remaining.is_zero() {
        return Err("DEADLINE_EXCEEDED".into());
    }
    let mut budget = ResourceBudget::new(
        context.max_candidates,
        8 * 1024 * 1024,
        Deadline::after(remaining),
    );
    let candidates = index
        .search(query, &mut budget)
        .map_err(|error| error.code)?;
    if candidates.domain != Domain::Memory {
        return Err("MEMORY_INDEX_WRONG_DOMAIN".into());
    }
    if candidates.ids.len() >= context.max_candidates {
        return Err("MEMORY_INDEX_POSSIBLY_TRUNCATED".into());
    }
    candidates
        .ids
        .iter()
        .map(|id| Ok(id.as_str().to_owned()))
        .collect()
}

fn consume_memory_plan_candidates(
    total: &mut usize,
    count: usize,
    maximum: usize,
) -> std::result::Result<(), String> {
    *total = total
        .checked_add(count)
        .ok_or_else(|| "MEMORY_INDEX_CANDIDATE_OVERFLOW".to_owned())?;
    if *total > maximum {
        return Err("MEMORY_INDEX_CANDIDATE_BUDGET".into());
    }
    Ok(())
}

fn ordered_time(value: i64) -> Result<cognivium_index_api::OrderedScalar> {
    Ok(cognivium_index_api::OrderedScalar::Number(
        cognivium_index_api::OrderedNumber::parse(&value.to_string()).map_err(index_error)?,
    ))
}

fn memory_kind_name(kind: MemoryKind) -> &'static str {
    match kind {
        MemoryKind::Working => "working",
        MemoryKind::Episodic => "episodic",
        MemoryKind::Procedural => "procedural",
        MemoryKind::Reflective => "reflective",
    }
}

pub(super) fn memory_index_delta(
    memory: &MemoryRecord,
    seq: u64,
    operation: DeltaOperation,
) -> Result<IndexDelta> {
    let kind = memory_kind_name(memory.kind);
    let fields = BTreeMap::from([
        ("agent_id".into(), memory.agent_id.clone()),
        ("kind".into(), kind.into()),
        ("valid_from".into(), i64::MIN.to_string()),
    ]);
    let mut ordered_fields = BTreeMap::from([(
        "valid_from".into(),
        cognivium_index_api::OrderedScalar::Number(
            cognivium_index_api::OrderedNumber::parse(&i64::MIN.to_string())
                .map_err(index_error)?,
        ),
    )]);
    if let Some(event_time) = memory.event_time {
        ordered_fields.insert(
            "event_time".into(),
            cognivium_index_api::OrderedScalar::Number(
                cognivium_index_api::OrderedNumber::parse(&event_time.to_string())
                    .map_err(index_error)?,
            ),
        );
    }
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&memory.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&memory.id).map_err(index_error)?,
        operation,
        fields,
        ordered_fields,
        text: Some(memory.text.clone()),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    })
}

pub(in crate::engine) fn build_memory_fallback(
    state: &State,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    logical_id: &str,
) -> Result<Arc<dyn MutableIndex>> {
    let (provider_id, capabilities) = match logical_id {
        "memory-fulltext" => {
            let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
            let capabilities = registry
                .provider(&provider_id)
                .map_err(index_error)?
                .capabilities();
            (provider_id, capabilities)
        }
        "memory-temporal" => {
            let provider_id = ProviderId::parse("builtin.scalar").map_err(index_error)?;
            let capabilities = registry
                .provider(&provider_id)
                .map_err(index_error)?
                .capabilities();
            (provider_id, capabilities)
        }
        _ => return Err(Error::InvalidInput("unknown memory logical index".into())),
    };
    let descriptor = IndexDescriptor {
        id: IndexId::parse(logical_id).map_err(index_error)?,
        provider: provider_id,
        domain: Domain::Memory,
        capabilities,
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    build_shadow_index(state, registry, index_memory, descriptor, b"{}")?
        .into_non_persistent()
        .map(|(index, _)| index)
        .map_err(index_error)
}

#[cfg(test)]
mod governed_seed_tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    use cognivium_common::{Digest, StableError};
    use cognivium_index_api::{
        CapabilitySet, ConsistencyCapability, IndexStatistics, IndexWatermark, QueryCapability,
    };
    use cognivium_types::{FilterProvenance, IdSet};

    use super::*;

    #[derive(Debug)]
    struct SeedIndex {
        descriptor: IndexDescriptor,
        watermark: AtomicU64,
        searches: AtomicUsize,
        advance_during_search: AtomicBool,
        fail_budget: AtomicBool,
    }

    impl SeedIndex {
        fn new(snapshot: u64) -> Self {
            Self {
                descriptor: IndexDescriptor {
                    id: IndexId::parse("memory-temporal").unwrap(),
                    provider: ProviderId::parse("fixture.memory.seed").unwrap(),
                    domain: Domain::Memory,
                    capabilities: CapabilitySet {
                        queries: BTreeSet::from([QueryCapability::Exact]),
                        consistency: ConsistencyCapability::DeltaAware,
                        supports_pre_filter: false,
                        supports_delete: true,
                    },
                    format: FormatVersion { major: 1, minor: 0 },
                    generation: Generation(7),
                    config_digest: Digest::blake3(b"{}"),
                },
                watermark: AtomicU64::new(snapshot),
                searches: AtomicUsize::new(0),
                advance_during_search: AtomicBool::new(false),
                fail_budget: AtomicBool::new(false),
            }
        }
    }

    impl Index for SeedIndex {
        fn descriptor(&self) -> &IndexDescriptor {
            &self.descriptor
        }

        fn watermark(&self) -> IndexWatermark {
            let seq = CommitSeq(self.watermark.load(Ordering::SeqCst));
            IndexWatermark {
                base_seq: seq,
                delta_seq: seq,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            }
        }

        fn search(
            &self,
            query: &IndexQuery,
            budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<CandidateSet> {
            self.searches.fetch_add(1, Ordering::SeqCst);
            if self.fail_budget.load(Ordering::SeqCst) {
                return Err(StableError::new("BUDGET_EXCEEDED", "fixture I/O budget"));
            }
            budget.consume_candidates(1)?;
            let IndexQuery::Exact { snapshot, .. } = query else {
                return Err(StableError::new("FIXTURE_QUERY", "expected exact query"));
            };
            let mut ids = IdSet::default();
            ids.insert(ResourceId::parse("memory-one").unwrap());
            if self.advance_during_search.load(Ordering::SeqCst) {
                self.watermark.fetch_add(1, Ordering::SeqCst);
            }
            Ok(CandidateSet {
                domain: Domain::Memory,
                snapshot: *snapshot,
                ids,
                scores: Vec::new(),
                filter_provenance: FilterProvenance::default(),
                authoritative_acl_checked: false,
            })
        }

        fn statistics(&self) -> cognivium_common::Result<IndexStatistics> {
            Ok(IndexStatistics {
                entries: 1,
                bytes: 1,
                watermark: self.watermark(),
            })
        }

        fn verify(&self) -> cognivium_common::Result<()> {
            Ok(())
        }

        fn resident_memory_bytes(&self) -> cognivium_common::Result<u64> {
            Ok(0)
        }
    }

    fn request() -> MemorySearchRequest {
        MemorySearchRequest {
            agent_id: Some("agent-one".into()),
            max_candidates: 2,
            ..MemorySearchRequest::default()
        }
    }

    #[test]
    fn governed_seed_reserves_before_provider_and_releases_exactly() {
        let index = SeedIndex::new(11);
        let admitted = GOVERNED_SEED_FIXED_BYTES + 2 * GOVERNED_SEED_BYTES_PER_CANDIDATE;
        let short = SharedMemoryBudget::new(admitted - 1);
        let error = plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request(),
            None,
            11,
            Deadline::after(Duration::from_secs(1)),
            &short,
        )
        .err()
        .unwrap();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. }
                if code == "MEMORY_INDEX_CANDIDATE_MEMORY"
        ));
        assert_eq!(index.searches.load(Ordering::SeqCst), 0);
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(admitted);
        let plan = match plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request(),
            None,
            11,
            Deadline::after(Duration::from_secs(1)),
            &exact,
        )
        .unwrap()
        {
            GovernedMemorySeedAttempt::Planned(plan) => plan,
            _ => panic!("expected governed Memory seed"),
        };
        assert_eq!(plan.candidates.ids.len(), 1);
        assert_eq!(
            exact.usage().used,
            GOVERNED_SEED_FIXED_BYTES + GOVERNED_SEED_BYTES_PER_CANDIDATE
        );
        drop(plan);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn governed_seed_detects_post_query_watermark_race() {
        let index = SeedIndex::new(19);
        index.advance_during_search.store(true, Ordering::SeqCst);
        let memory = SharedMemoryBudget::new(
            GOVERNED_SEED_FIXED_BYTES + 2 * GOVERNED_SEED_BYTES_PER_CANDIDATE,
        );
        let attempt = plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request(),
            None,
            19,
            Deadline::after(Duration::from_secs(1)),
            &memory,
        )
        .unwrap();
        assert!(matches!(
            attempt,
            GovernedMemorySeedAttempt::Fallback(ref code)
                if code == "MEMORY_INDEX_WATERMARK_RACE"
        ));
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn governed_seed_reports_multi_kind_degradation_without_provider_work() {
        let index = SeedIndex::new(23);
        let memory = SharedMemoryBudget::new(1);
        let request = MemorySearchRequest {
            kinds: vec![MemoryKind::Episodic, MemoryKind::Reflective],
            ..MemorySearchRequest::default()
        };
        let attempt = plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request,
            None,
            23,
            Deadline::after(Duration::from_secs(1)),
            &memory,
        )
        .unwrap();
        assert!(matches!(
            attempt,
            GovernedMemorySeedAttempt::Fallback(ref code)
                if code == "MEMORY_INDEX_MULTI_KIND_UNSUPPORTED"
        ));
        assert_eq!(index.searches.load(Ordering::SeqCst), 0);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn governed_seed_treats_exact_candidate_limit_as_truncated() {
        let index = SeedIndex::new(29);
        let memory =
            SharedMemoryBudget::new(GOVERNED_SEED_FIXED_BYTES + GOVERNED_SEED_BYTES_PER_CANDIDATE);
        let request = MemorySearchRequest {
            agent_id: Some("agent-one".into()),
            max_candidates: 1,
            ..MemorySearchRequest::default()
        };
        let attempt = plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request,
            None,
            29,
            Deadline::after(Duration::from_secs(1)),
            &memory,
        )
        .unwrap();
        assert!(matches!(
            attempt,
            GovernedMemorySeedAttempt::Fallback(ref code)
                if code == "MEMORY_INDEX_POSSIBLY_TRUNCATED"
        ));
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn governed_seed_does_not_hide_provider_resource_failure_with_scan() {
        let index = SeedIndex::new(31);
        index.fail_budget.store(true, Ordering::SeqCst);
        let memory = SharedMemoryBudget::new(
            GOVERNED_SEED_FIXED_BYTES + 2 * GOVERNED_SEED_BYTES_PER_CANDIDATE,
        );
        let error = plan_governed_memory_seed(
            None,
            Some(&index),
            "tenant-one",
            &request(),
            None,
            31,
            Deadline::after(Duration::from_secs(1)),
            &memory,
        )
        .err()
        .unwrap();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "BUDGET_EXCEEDED"
        ));
        assert_eq!(memory.usage().used, 0);
    }
}
