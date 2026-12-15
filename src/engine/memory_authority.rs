//! Shared Memory authority planning and governed encrypted reads.
//!
//! Mutation planning is pure over an authenticated State. Governed reads keep
//! every cloned row charged until their public response owner is dropped.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::mem::size_of;
use std::time::Duration;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget, StableError};
use cognivium_index_api::{AnalyzedToken, Analyzer};
use cognivium_types::ProviderId;

use super::*;
use crate::engine::authority::AuthorityReadSnapshot;
use crate::engine::indexes::{GovernedMemorySeedKind, GovernedMemorySeedPlan};

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
pub(super) const MAX_MEMORY_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const LIST_DEADLINE: Duration = Duration::from_millis(1_000);

pub(super) struct MemoryMutationPlan {
    pub(super) operation: IntegrationOperation,
    pub(super) id: String,
    pub(super) version: u64,
    pub(super) action: &'static str,
    pub(super) event_type: &'static str,
}

pub(super) fn plan_upsert(
    state: &State,
    tenant: &str,
    id: String,
    request: &MemoryWriteRequest,
    commit_seq: u64,
) -> Result<MemoryMutationPlan> {
    for provenance_id in &request.provenance_ids {
        if state
            .resource
            .provenance
            .get(provenance_id)
            .is_none_or(|item| item.tenant_id != tenant)
        {
            return Err(Error::InvalidInput(
                "memory provenance reference does not exist in tenant".into(),
            ));
        }
    }
    if state
        .resource
        .memories
        .get(&id)
        .is_some_and(|item| item.tenant_id != tenant)
    {
        return Err(Error::NotFound);
    }
    let existing = state
        .resource
        .memories
        .get(&id)
        .filter(|item| item.tenant_id == tenant);
    let version = match (existing, request.expected_version) {
        (None, None) => 1,
        (Some(item), Some(expected)) if !item.deleted && item.version == expected => expected
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("memory version exhausted".into()))?,
        (None, Some(_)) => return Err(Error::NotFound),
        _ => return Err(Error::Conflict("memory expected_version mismatch".into())),
    };
    let memory = MemoryRecord {
        id: id.clone(),
        tenant_id: tenant.to_owned(),
        kind: request.kind,
        agent_id: request.agent_id.clone(),
        content: request.content.clone(),
        text: request.text.clone(),
        source_digest: request.source_digest.clone(),
        provenance_ids: request.provenance_ids.clone(),
        event_time: request.event_time,
        expires_at: request.expires_at,
        version,
        system_from: commit_seq,
        system_to: None,
        deleted: false,
        derivation: None,
    };
    Ok(MemoryMutationPlan {
        operation: IntegrationOperation::UpsertMemory { memory },
        id,
        version,
        action: "memory.upsert",
        event_type: "memory.changed",
    })
}

pub(super) fn plan_delete(
    state: &State,
    tenant: &str,
    id: &str,
    request: &DeleteRequest,
    commit_seq: u64,
) -> Result<MemoryMutationPlan> {
    let current = state
        .resource
        .memories
        .get(id)
        .filter(|item| item.tenant_id == tenant && !item.deleted)
        .cloned()
        .ok_or(Error::NotFound)?;
    if current.version != request.expected_version {
        return Err(Error::Conflict("memory expected_version mismatch".into()));
    }
    let version = current
        .version
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("memory version exhausted".into()))?;
    let memory = MemoryRecord {
        version,
        system_from: commit_seq,
        system_to: None,
        deleted: true,
        ..current
    };
    Ok(MemoryMutationPlan {
        operation: IntegrationOperation::DeleteMemory { memory },
        id: id.to_owned(),
        version,
        action: "memory.delete",
        event_type: "memory.deleted",
    })
}

pub(super) fn list(
    state: &State,
    tenant: &str,
    agent_id: Option<&str>,
    effective_at: TimestampMillis,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryList> {
    let deadline = Deadline::after(LIST_DEADLINE);
    let selected = |item: &&MemoryRecord| {
        item.tenant_id == tenant
            && !item.deleted
            && item.expires_at.is_none_or(|expiry| effective_at < expiry)
            && agent_id.is_none_or(|expected| item.agent_id == expected)
    };
    let mut count = 0_usize;
    let mut row_bytes = 0_usize;
    for item in state.resource.memories.values().filter(selected) {
        check_deadline(deadline)?;
        count = checked_add(count, 1)?;
        row_bytes = checked_add(row_bytes, memory_state_memory::record_clone_bytes(item)?)?;
    }
    let container_bytes = container_upper_bytes::<MemoryRecord>(count)?;
    let response_bytes = checked_add(row_bytes, container_bytes)?;
    let owner = reserve_response(memory, response_bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(count)
        .map_err(|_| allocation_error())?;
    validate_container::<MemoryRecord>(records.capacity(), container_bytes)?;
    for item in state.resource.memories.values().filter(selected) {
        check_deadline(deadline)?;
        records.push(item.clone());
    }
    if records.len() != count {
        return Err(corrupt_message(
            "Memory list changed while its response was being cloned",
        ));
    }
    records.sort_unstable_by(|left, right| left.id.cmp(&right.id));
    check_deadline(deadline)?;
    Ok(EncryptedMemoryList::new(records, owner))
}

pub(super) fn search(
    state: &State,
    tenant: &str,
    request: &MemorySearchRequest,
    effective_at: TimestampMillis,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    fallback_reason: Option<String>,
) -> Result<EncryptedMemorySearchResponse> {
    request.validate().map_err(resource_error)?;
    check_deadline(deadline)?;
    let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
    if snapshot > state.commit_seq {
        return Err(Error::InvalidInput(
            "memory snapshot exceeds the durable head".into(),
        ));
    }
    let (analyzer, query_terms, _query_owner) = governed_query_terms(request, memory)?;

    let (mut candidates, _candidate_owner, examined) = authority_versions(
        state,
        tenant,
        snapshot,
        request.max_candidates,
        deadline,
        memory,
    )?;
    let mut expired_filtered = 0_usize;
    let mut checked = 0_usize;
    let mut filter_error = None;
    candidates.retain(|record| {
        if filter_error.is_some() {
            return false;
        }
        checked = checked.saturating_add(1);
        if checked & 63 == 0 && deadline.check().is_err() {
            filter_error = Some(Error::DeadlineExceeded);
            return true;
        }
        if record.deleted {
            return false;
        }
        if record
            .expires_at
            .is_some_and(|expiry| effective_at >= expiry)
        {
            expired_filtered = expired_filtered.saturating_add(1);
            return false;
        }
        if request
            .agent_id
            .as_ref()
            .is_some_and(|agent| &record.agent_id != agent)
            || (!request.kinds.is_empty() && !request.kinds.contains(&record.kind))
            || !event_matches(record.event_time, request.event_from, request.event_to)
        {
            return false;
        }
        match query_terms.as_ref() {
            None => true,
            Some(query_terms) => match governed_terms(&analyzer, &record.text, memory) {
                Ok((document_terms, _owner)) => terms_match(query_terms, &document_terms, request),
                Err(error) => {
                    filter_error = Some(error);
                    false
                }
            },
        }
    });
    if let Some(error) = filter_error {
        return Err(error);
    }
    check_deadline(deadline)?;
    candidates.sort_unstable_by(memory_order);
    let authority_matched = candidates.len();
    candidates.truncate(request.limit);

    let mut row_bytes = 0_usize;
    for record in &candidates {
        row_bytes = checked_add(row_bytes, memory_state_memory::record_clone_bytes(record)?)?;
    }
    let container_bytes = container_upper_bytes::<MemoryRecord>(candidates.len())?;
    let trace_bytes = if request.trace { 512 } else { 0 };
    let response_bytes = checked_add(checked_add(row_bytes, container_bytes)?, trace_bytes)?;
    let owner = reserve_response(memory, response_bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(candidates.len())
        .map_err(|_| allocation_error())?;
    validate_container::<MemoryRecord>(records.capacity(), container_bytes)?;
    records.extend(candidates.into_iter().cloned());
    check_deadline(deadline)?;
    Ok(EncryptedMemorySearchResponse::new(
        MemorySearchResponse {
            snapshot_seq: snapshot,
            effective_at,
            records,
            trace: request.trace.then(|| MemorySearchTrace {
                access_operator: "authority_version_scan".into(),
                fulltext_generation: None,
                fulltext_watermark: None,
                temporal_generation: None,
                temporal_watermark: None,
                fulltext_candidates: None,
                attribute_candidates: None,
                temporal_candidates: None,
                intersection_candidates: None,
                authority_examined: examined,
                authority_matched,
                expired_filtered,
                fallback_reason,
            }),
        },
        owner,
    ))
}

pub(super) fn governed_query_terms(
    request: &MemorySearchRequest,
    memory: &SharedMemoryBudget,
) -> Result<(
    UnicodeAnalyzer,
    Option<Vec<AnalyzedToken>>,
    Option<MemoryReservation>,
)> {
    let analyzer = UnicodeAnalyzer::standard(
        ProviderId::parse("builtin.analyzer.unicode").map_err(index_error)?,
    )
    .map_err(index_error)?;
    let (query_terms, query_owner) = request
        .text
        .as_deref()
        .map(|text| governed_terms(&analyzer, text, memory))
        .transpose()?
        .unzip();
    if query_terms.as_ref().is_some_and(Vec::is_empty) {
        return Err(Error::InvalidInput(
            "memory search text produces no searchable terms".into(),
        ));
    }
    Ok((analyzer, query_terms, query_owner))
}

/// Materializes one current-snapshot index seed exclusively through bounded
/// authenticated authority points. The index only proposes IDs; every public
/// predicate is rechecked against the durable Memory record.
#[allow(clippy::too_many_arguments)]
pub(super) fn search_seeded(
    authority: &dyn AuthorityReadSnapshot,
    tenant: &str,
    request: &MemorySearchRequest,
    snapshot: u64,
    effective_at: TimestampMillis,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    analyzer: &UnicodeAnalyzer,
    query_terms: Option<&[AnalyzedToken]>,
    seed: &GovernedMemorySeedPlan,
) -> Result<EncryptedMemorySearchResponse> {
    const MAXIMUM_MEMORY_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
    const MAXIMUM_AUTHORITY_IO_BYTES: u64 = 64 * 1024 * 1024;

    request.validate().map_err(resource_error)?;
    check_deadline(deadline)?;
    let work_candidates = request
        .max_candidates
        .checked_mul(2)
        .ok_or_else(memory_size_error)?;
    let mut work = cognivium_common::ResourceBudget::new(
        work_candidates,
        MAXIMUM_AUTHORITY_IO_BYTES,
        deadline,
    );
    let ranked_bytes = container_upper_bytes::<RankedMemory>(request.limit)?;
    let _ranked_memory = memory
        .reserve(ranked_bytes)
        .map_err(response_memory_error)?;
    let mut ranked = BinaryHeap::new();
    ranked
        .try_reserve(request.limit)
        .map_err(|_| allocation_error())?;
    let mut authority_examined = 0_usize;
    let mut authority_matched = 0_usize;
    let mut expired_filtered = 0_usize;

    for id in seed.candidates.ids.iter() {
        check_deadline(deadline)?;
        authority_examined = checked_add(authority_examined, 1)?;
        let (record, owner) = match authority.memory_bounded(
            tenant,
            id.as_str(),
            MAXIMUM_MEMORY_PAYLOAD_BYTES,
            &mut work,
            memory,
        ) {
            Ok(record) => record,
            Err(Error::NotFound) => continue,
            Err(error) => return Err(error),
        };
        if record.tenant_id != tenant || record.deleted {
            continue;
        }
        if record
            .expires_at
            .is_some_and(|expiry| effective_at >= expiry)
        {
            expired_filtered = checked_add(expired_filtered, 1)?;
            continue;
        }
        if request
            .agent_id
            .as_ref()
            .is_some_and(|agent| &record.agent_id != agent)
            || (!request.kinds.is_empty() && !request.kinds.contains(&record.kind))
            || !event_matches(record.event_time, request.event_from, request.event_to)
        {
            continue;
        }
        if let Some(query_terms) = query_terms {
            let (document_terms, _document_owner) = governed_terms(analyzer, &record.text, memory)?;
            if !terms_match(query_terms, &document_terms, request) {
                continue;
            }
        }
        authority_matched = checked_add(authority_matched, 1)?;
        ranked.push(RankedMemory {
            record,
            _decoder_memory: owner,
        });
        if ranked.len() > request.limit {
            ranked.pop();
        }
    }
    check_deadline(deadline)?;
    let mut ranked = ranked.into_vec();
    ranked.sort_unstable_by(|left, right| memory_record_order(&left.record, &right.record));

    let mut row_bytes = 0_usize;
    for item in &ranked {
        row_bytes = checked_add(
            row_bytes,
            memory_state_memory::record_clone_bytes(&item.record)?,
        )?;
    }
    let container_bytes = container_upper_bytes::<MemoryRecord>(ranked.len())?;
    let trace_bytes = if request.trace { 512 } else { 0 };
    let response_bytes = checked_add(checked_add(row_bytes, container_bytes)?, trace_bytes)?;
    // Acquire the final owner before decoder owners are released. Moving the
    // records then transfers ownership without an uncharged interval.
    let response_owner = reserve_response(memory, response_bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(ranked.len())
        .map_err(|_| allocation_error())?;
    validate_container::<MemoryRecord>(records.capacity(), container_bytes)?;
    records.extend(ranked.drain(..).map(|item| item.record));
    check_deadline(deadline)?;

    let candidate_count = seed.candidates.ids.len();
    let (fulltext_generation, fulltext_watermark, fulltext_candidates) =
        if seed.kind == GovernedMemorySeedKind::Fulltext {
            (
                Some(seed.generation),
                Some(seed.watermark),
                Some(candidate_count),
            )
        } else {
            (None, None, None)
        };
    let (temporal_generation, temporal_watermark) = if seed.kind != GovernedMemorySeedKind::Fulltext
    {
        (Some(seed.generation), Some(seed.watermark))
    } else {
        (None, None)
    };
    let attribute_candidates =
        (seed.kind == GovernedMemorySeedKind::Attribute).then_some(candidate_count);
    let temporal_candidates =
        (seed.kind == GovernedMemorySeedKind::Temporal).then_some(candidate_count);
    Ok(EncryptedMemorySearchResponse::new(
        MemorySearchResponse {
            snapshot_seq: snapshot,
            effective_at,
            records,
            trace: request.trace.then(|| MemorySearchTrace {
                access_operator: "memory_index_seed".into(),
                fulltext_generation,
                fulltext_watermark,
                temporal_generation,
                temporal_watermark,
                fulltext_candidates,
                attribute_candidates,
                temporal_candidates,
                intersection_candidates: None,
                authority_examined,
                authority_matched,
                expired_filtered,
                fallback_reason: None,
            }),
        },
        response_owner,
    ))
}

struct RankedMemory {
    record: MemoryRecord,
    _decoder_memory: MemoryReservation,
}

impl PartialEq for RankedMemory {
    fn eq(&self, other: &Self) -> bool {
        memory_record_order(&self.record, &other.record) == Ordering::Equal
    }
}

impl Eq for RankedMemory {}

impl PartialOrd for RankedMemory {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedMemory {
    fn cmp(&self, other: &Self) -> Ordering {
        memory_record_order(&self.record, &other.record)
    }
}

fn authority_versions<'a>(
    state: &'a State,
    tenant: &str,
    snapshot: u64,
    maximum_candidates: usize,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<(Vec<&'a MemoryRecord>, MemoryReservation, usize)> {
    let mut visible = 0_usize;
    let examined = visit_authority_versions(
        state,
        tenant,
        snapshot,
        maximum_candidates,
        || check_deadline(deadline),
        |_| {
            visible = checked_add(visible, 1)?;
            Ok(())
        },
    )?;
    check_deadline(deadline)?;
    let scratch_bytes = container_upper_bytes::<&MemoryRecord>(visible)?;
    let scratch_budget = memory.child(scratch_bytes.max(1));
    let owner = scratch_budget
        .reserve(scratch_bytes)
        .map_err(response_memory_error)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(visible)
        .map_err(|_| allocation_error())?;
    validate_container::<&MemoryRecord>(records.capacity(), scratch_bytes)?;
    visit_authority_versions(
        state,
        tenant,
        snapshot,
        maximum_candidates,
        || check_deadline(deadline),
        |record| {
            records.push(record);
            Ok(())
        },
    )?;
    if records.len() != visible {
        return Err(corrupt_message(
            "Memory history changed while its snapshot was being captured",
        ));
    }
    records.sort_unstable_by(|left, right| {
        (&left.id, left.version, left.system_from).cmp(&(
            &right.id,
            right.version,
            right.system_from,
        ))
    });
    for pair in records.windows(2) {
        if pair[0].id == pair[1].id {
            return Err(Error::Corruption {
                offset: 0,
                reason: format!(
                    "memory {} has overlapping versions at snapshot {snapshot}",
                    pair[0].id
                ),
            });
        }
    }
    Ok((records, owner, examined))
}

pub(super) fn visit_authority_versions<'a>(
    state: &'a State,
    tenant: &str,
    snapshot: u64,
    maximum_candidates: usize,
    mut check: impl FnMut() -> Result<()>,
    mut visible: impl FnMut(&'a MemoryRecord) -> Result<()>,
) -> Result<usize> {
    let mut examined = 0_usize;
    for record in &state.resource.memory_versions {
        if record.tenant_id != tenant {
            continue;
        }
        examined = checked_add(examined, 1)?;
        if examined > maximum_candidates {
            return Err(memory_candidate_budget());
        }
        if examined & 63 == 0 {
            check()?;
        }
        if record.system_from <= snapshot && record.system_to.is_none_or(|end| snapshot < end) {
            visible(record)?;
        }
    }
    check()?;
    Ok(examined)
}

pub(super) fn governed_terms(
    analyzer: &UnicodeAnalyzer,
    text: &str,
    memory: &SharedMemoryBudget,
) -> Result<(Vec<AnalyzedToken>, MemoryReservation)> {
    let estimate = analyzer.analyze_memory(text).map_err(index_error)?;
    let peak = cognivium_index_api::memory::to_usize(estimate.peak_bytes).map_err(index_error)?;
    let request = memory.child(peak.max(1));
    let mut owner = request.reserve(peak).map_err(response_memory_error)?;
    let mut terms = analyzer.analyze(text).map_err(index_error)?;
    terms.sort_unstable_by(|left, right| left.term.cmp(&right.term));
    terms.dedup_by(|left, right| left.term == right.term);
    let retained = analyzed_terms_retained_bytes(&terms)?;
    if retained > peak {
        return Err(memory_contract_error());
    }
    owner
        .shrink(peak - retained)
        .map_err(|_| memory_contract_error())?;
    Ok((terms, owner))
}

fn analyzed_terms_retained_bytes(terms: &Vec<AnalyzedToken>) -> Result<usize> {
    let mut bytes = allocation_bytes(
        terms
            .capacity()
            .checked_mul(size_of::<AnalyzedToken>())
            .ok_or_else(memory_size_error)?,
    )?;
    for token in terms {
        bytes = checked_add(bytes, allocation_bytes(token.term.capacity())?)?;
    }
    Ok(bytes)
}

fn terms_match(
    query: &[AnalyzedToken],
    document: &[AnalyzedToken],
    request: &MemorySearchRequest,
) -> bool {
    let contains = |term: &AnalyzedToken| {
        document
            .binary_search_by(|candidate| candidate.term.cmp(&term.term))
            .is_ok()
    };
    match request.text_mode {
        MemoryTextMode::Any => query.iter().any(contains),
        MemoryTextMode::All => query.iter().all(contains),
    }
}

fn memory_order(left: &&MemoryRecord, right: &&MemoryRecord) -> std::cmp::Ordering {
    memory_record_order(left, right)
}

fn memory_record_order(left: &MemoryRecord, right: &MemoryRecord) -> Ordering {
    match (left.event_time, right.event_time) {
        (Some(left), Some(right)) => right.cmp(&left),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
    .then_with(|| left.id.cmp(&right.id))
    .then_with(|| left.version.cmp(&right.version))
}

pub(super) fn event_matches(
    event_time: Option<TimestampMillis>,
    from: Option<TimestampMillis>,
    to: Option<TimestampMillis>,
) -> bool {
    if from.is_none() && to.is_none() {
        return true;
    }
    event_time.is_some_and(|event| {
        from.is_none_or(|start| start <= event) && to.is_none_or(|end| event < end)
    })
}

fn reserve_response(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    if bytes > MAX_MEMORY_RESPONSE_BYTES {
        return Err(response_limit_error());
    }
    memory
        .child(MAX_MEMORY_RESPONSE_BYTES)
        .reserve(bytes)
        .map_err(response_memory_error)
}

fn container_upper_bytes<T>(count: usize) -> Result<usize> {
    allocation_bytes(
        count
            .checked_mul(size_of::<T>())
            .and_then(|value| value.checked_mul(CONTAINER_SLOT_MULTIPLIER))
            .ok_or_else(memory_size_error)?,
    )
}

fn container_retained_bytes<T>(capacity: usize) -> Result<usize> {
    allocation_bytes(
        capacity
            .checked_mul(size_of::<T>())
            .ok_or_else(memory_size_error)?,
    )
}

fn validate_container<T>(capacity: usize, upper: usize) -> Result<()> {
    if container_retained_bytes::<T>(capacity)? > upper {
        Err(memory_contract_error())
    } else {
        Ok(())
    }
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        bytes
            .checked_add(ALLOCATION_OVERHEAD_BYTES)
            .ok_or_else(memory_size_error)
    }
}

fn checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(memory_size_error)
}

fn check_deadline(deadline: Deadline) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

fn memory_candidate_budget() -> Error {
    Error::Backpressure {
        code: "MEMORY_CANDIDATE_BUDGET".into(),
        message: "memory authority scan exceeded max_candidates".into(),
    }
}

fn response_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_RESPONSE_MEMORY".into(),
        message: format!("Memory response memory is exhausted: {}", error.message),
    }
}

fn response_limit_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_RESPONSE_MEMORY".into(),
        message: "Memory response exceeds the 64 MiB operation limit".into(),
    }
}

fn allocation_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_RESPONSE_MEMORY".into(),
        message: "Memory response allocation failed".into(),
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_RESPONSE_MEMORY".into(),
        message: "Memory response size exceeds address space".into(),
    }
}

fn memory_contract_error() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "Memory response allocation exceeded its admitted upper bound".into(),
    }
}

#[cfg(test)]
mod seeded_response_tests {
    use cognivium_types::{CandidateSet, FilterProvenance, IdSet, ResourceId};

    use super::*;
    use crate::engine::authority::AuthorityRepository;

    const SEED_OWNER_BYTES: usize = 4 * 1024;

    fn write_request() -> MemoryWriteRequest {
        MemoryWriteRequest {
            id: Some("seeded-response-memory".into()),
            kind: MemoryKind::Episodic,
            agent_id: "seeded-response-agent".into(),
            content: serde_json::json!({"bounded": true}),
            text: "seeded response transfer".into(),
            source_digest: Some("sha256:seeded-response".into()),
            provenance_ids: Vec::new(),
            event_time: Some(100),
            expires_at: None,
            expected_version: None,
        }
    }

    fn search_request() -> MemorySearchRequest {
        MemorySearchRequest {
            agent_id: Some("seeded-response-agent".into()),
            effective_at: Some(1_000),
            limit: 1,
            max_candidates: 2,
            trace: true,
            ..MemorySearchRequest::default()
        }
    }

    fn seed(memory: &SharedMemoryBudget, snapshot: u64) -> GovernedMemorySeedPlan {
        let mut ids = IdSet::default();
        ids.insert(ResourceId::parse("seeded-response-memory").unwrap());
        GovernedMemorySeedPlan {
            candidates: CandidateSet {
                domain: cognivium_types::Domain::Memory,
                snapshot: cognivium_types::CommitSeq(snapshot),
                ids,
                scores: Vec::new(),
                filter_provenance: FilterProvenance::default(),
                authoritative_acl_checked: false,
            },
            kind: GovernedMemorySeedKind::Attribute,
            generation: 2,
            watermark: snapshot,
            _candidate_memory: memory.reserve(SEED_OWNER_BYTES).unwrap(),
        }
    }

    #[test]
    fn seeded_response_transfer_has_an_exact_one_byte_admission_boundary() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let write = database
            .upsert_memory(
                "tenant-seeded-response",
                "seeded-response-create",
                &write_request(),
            )
            .unwrap();
        let snapshot = write.commit_seq;
        let authority =
            AuthorityRepository::capture_authority(&database.storage, snapshot, snapshot).unwrap();
        let request = search_request();
        let deadline = Deadline::after(Duration::from_secs(5));

        let calibration = SharedMemoryBudget::new(16 * 1024 * 1024);
        let plan = seed(&calibration, snapshot);
        let (analyzer, terms, _terms_owner) = governed_query_terms(&request, &calibration).unwrap();
        let response = search_seeded(
            authority.as_ref(),
            "tenant-seeded-response",
            &request,
            snapshot,
            1_000,
            deadline,
            &calibration,
            &analyzer,
            terms.as_deref(),
            &plan,
        )
        .unwrap();
        assert_eq!(response.records.len(), 1);
        let exact_peak = calibration.usage().peak;
        drop((response, plan));
        assert_eq!(calibration.usage().used, 0);

        let short = SharedMemoryBudget::new(exact_peak - 1);
        let plan = seed(&short, snapshot);
        let (analyzer, terms, _terms_owner) = governed_query_terms(&request, &short).unwrap();
        let error = search_seeded(
            authority.as_ref(),
            "tenant-seeded-response",
            &request,
            snapshot,
            1_000,
            Deadline::after(Duration::from_secs(5)),
            &short,
            &analyzer,
            terms.as_deref(),
            &plan,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "MEMORY_RESPONSE_MEMORY"
        ));
        drop(plan);
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(exact_peak);
        let plan = seed(&exact, snapshot);
        let (analyzer, terms, _terms_owner) = governed_query_terms(&request, &exact).unwrap();
        let response = search_seeded(
            authority.as_ref(),
            "tenant-seeded-response",
            &request,
            snapshot,
            1_000,
            Deadline::after(Duration::from_secs(5)),
            &exact,
            &analyzer,
            terms.as_deref(),
            &plan,
        )
        .unwrap();
        drop((response, plan));
        assert_eq!(exact.usage().used, 0);
    }
}
