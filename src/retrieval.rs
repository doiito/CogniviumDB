use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::{FullTextMode, Index, IndexQuery, QueryCapability};
use cognivium_ranking::{RankedChannel, RrfLimits, reciprocal_rank_fusion};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};
use uuid::Uuid;

use crate::engine::now_millis;
use crate::error::{Error, Result};
use crate::model::*;

#[cfg(test)]
mod fallback_tests;
mod index_work;
mod keys;
mod matcher;
mod top;
pub(crate) use index_work::IndexWorkBudget;
pub(crate) use keys::ClaimSource;

#[derive(Debug, Default)]
struct Candidate {
    score: f32,
    channels: HashSet<String>,
}

#[derive(Debug)]
pub(crate) struct SparseRetrievalChannel {
    pub(crate) ranked_ids: Vec<String>,
    pub(crate) generation: u64,
    pub(crate) watermark: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct RetrievalIndexes<'a> {
    pub(crate) text: Option<&'a dyn Index>,
    pub(crate) vector: Option<&'a dyn Index>,
    pub(crate) graph: Option<&'a dyn Index>,
}

pub(crate) fn validate_request(
    tenant: &str,
    request: &RetrievalRequest,
    maximum_text_bytes: usize,
    maximum_embedding_dimensions: usize,
) -> Result<()> {
    if tenant.trim().is_empty()
        || tenant.len() > 4_096
        || request.query.trim().is_empty()
        || request.query.len() > maximum_text_bytes
        || request.query_vector.len() > maximum_embedding_dimensions
        || request.query_vector.iter().any(|value| !value.is_finite())
        || request.max_hops > 8
        || request.max_candidates == 0
        || request.max_candidates > 100_000
        || request.max_index_work == 0
        || request.max_index_work > RetrievalRequest::MAX_INDEX_WORK
        || request.max_evidence > 10_000
        || request.max_scan_work == 0
        || request.max_scan_work > RetrievalRequest::MAX_SCAN_WORK
        || request.max_materialized_bytes == 0
        || request.max_materialized_bytes > RetrievalRequest::MAX_MATERIALIZED_BYTES
        || request.deadline_ms == 0
        || request.deadline_ms > RetrievalRequest::MAX_DEADLINE_MS
    {
        return Err(Error::InvalidInput(
            "retrieval budget is outside allowed bounds".into(),
        ));
    }
    Ok(())
}

type ConflictLoader<'a> =
    dyn FnMut(&HashSet<&str>, usize) -> Result<(Vec<ContradictionRelation>, bool)> + 'a;
type EvidenceLoader<'a> = dyn FnMut(&[String]) -> Result<Vec<Evidence>> + 'a;

#[allow(clippy::too_many_arguments)]
pub(crate) fn retrieve_visible(
    durable_head: u64,
    source: &mut dyn ClaimSource,
    indexes: RetrievalIndexes<'_>,
    sparse: Option<&SparseRetrievalChannel>,
    tenant: &str,
    request: &RetrievalRequest,
    index_work: &mut IndexWorkBudget,
    deadline: Deadline,
    started: Instant,
    load_conflicts: &mut ConflictLoader<'_>,
    load_evidence: &mut EvidenceLoader<'_>,
) -> Result<EvidenceBundle> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let snapshot = request.snapshot_seq.unwrap_or(durable_head);
    if snapshot > durable_head {
        return Err(Error::InvalidInput(
            "snapshot is newer than durable head".into(),
        ));
    }
    let valid_time = request.valid_time.unwrap_or_else(now_millis);
    let query_terms = analyze(&request.query);
    let mut candidates: HashMap<String, Candidate> = HashMap::new();
    let mut degradation = Vec::new();
    let index_filter_complete = !query_terms.is_empty()
        && indexes.text.is_some()
        && (request.query_vector.is_empty() || indexes.vector.is_some());
    let can_use_keys = snapshot == durable_head
        && index_filter_complete
        && indexes.supports_keys(request, snapshot);
    let indexed_ids = if snapshot == durable_head && index_filter_complete {
        match index_candidates(
            indexes,
            tenant,
            request,
            &query_terms,
            snapshot,
            index_work,
            deadline,
        ) {
            Ok(mut ids) => {
                if let Some(sparse) = sparse {
                    ids.extend(sparse.ranked_ids.iter().cloned());
                }
                Some(ids)
            }
            Err(error) => {
                degradation.push(format!("index fallback: {error}"));
                None
            }
        }
    } else if snapshot != durable_head {
        degradation.push("historical snapshot uses exact retrieval".into());
        None
    } else {
        degradation.push("full-text or vector index unavailable; exact retrieval used".into());
        None
    };

    let mut keys = indexed_ids
        .as_ref()
        .filter(|_| can_use_keys)
        .and_then(|ids| {
            keys::Keys::plan(
                indexes,
                tenant,
                request,
                ids,
                snapshot,
                index_work,
                deadline,
                source.memory(),
            )
        });
    if !source.load(keys.as_ref().map(|plan| plan.ids.as_slice()))? {
        keys = None;
        source.load(None)?;
    }
    let mut visible = source.visible();
    let mut matcher = matcher::Matcher::default();
    let mut text = top::Top::default();
    let mut vector = top::Top::default();
    let mut exact = BTreeSet::new();
    let k = request.max_candidates;
    for claim in &visible {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if claim.subject == request.query || claim.object.resource_id() == Some(&request.query) {
            exact.insert(claim.id.as_str());
            if exact.len() > k {
                exact.pop_last();
            }
        }
        if indexed_ids
            .as_ref()
            .is_some_and(|ids| !ids.contains(&claim.id))
        {
            continue;
        }
        if let Some(score) = matcher.score(claim, &request.query, &query_terms) {
            text.offer(&claim.id, score, k);
        }
        if !request.query_vector.is_empty()
            && let Some(score) = cosine(&request.query_vector, &claim.embedding)
        {
            vector.offer(&claim.id, score, k);
        }
    }
    let text_ranked = text.finish();
    let vector_ranked = vector.finish();
    let entity_exact_ids = exact.into_iter().map(str::to_owned).collect::<Vec<_>>();
    // The first bounded fusion supplies stable graph seeds. Graph traversal
    // is an independent rank channel; it does not inherit or mutate these
    // scores.
    merge_ranked_channels(
        &mut candidates,
        &text_ranked,
        &vector_ranked,
        sparse.map(|channel| channel.ranked_ids.as_slice()),
        None,
        request.max_candidates,
    )?;
    add_entity_exact(&mut candidates, &entity_exact_ids);
    truncate_candidates(&mut candidates, request.max_candidates);
    let graph_seeds = ranked_candidate_ids(&candidates, request.max_candidates);
    let graph = if snapshot == durable_head && indexes.graph_ready(snapshot) {
        let graph_index = indexes.graph.expect("checked graph index");
        match indexed_graph_ranked(
            graph_index,
            tenant,
            snapshot,
            valid_time,
            request,
            &graph_seeds,
            index_work,
            deadline,
        ) {
            Ok(pair) => Some(pair),
            Err(error) => {
                degradation.push(format!("graph index fallback: {error}"));
                None
            }
        }
    } else {
        if snapshot == durable_head && request.max_hops > 0 {
            degradation.push("graph index capability or watermark unavailable".into());
        }
        None
    };
    if let Some(plan) = keys {
        drop(visible);
        match &graph {
            Some((ids, _)) => plan.complete_graph(source, ids)?,
            None if request.max_hops > 0 => {
                drop(plan);
                source.load(None)?;
            }
            None => {}
        }
        visible = source.visible();
    }
    let mut visible_by_id = HashMap::with_capacity(visible.len());
    for claim in &visible {
        if visible_by_id.insert(claim.id.as_str(), *claim).is_some() {
            return Err(Error::Conflict(
                "retrieval authority contains overlapping Claim versions".into(),
            ));
        }
    }
    let (graph_ranked, graph_access_operator, graph_adjacency_visits) =
        if let Some((ranked, visits)) = graph {
            (ranked, "CsrCscGraphExpand".into(), visits)
        } else {
            (
                authority_graph_ranked(
                    &visible,
                    &visible_by_id,
                    &graph_seeds,
                    request.max_hops,
                    request.max_candidates,
                    deadline,
                )?,
                "AuthorityGraphExpand".into(),
                None,
            )
        };
    candidates.clear();
    merge_ranked_channels(
        &mut candidates,
        &text_ranked,
        &vector_ranked,
        sparse.map(|channel| channel.ranked_ids.as_slice()),
        Some(graph_ranked.as_slice()),
        request.max_candidates,
    )?;
    add_entity_exact(&mut candidates, &entity_exact_ids);
    truncate_candidates(&mut candidates, request.max_candidates);
    if !request.query_vector.is_empty() && vector_ranked.is_empty() {
        degradation.push("no compatible vector dimension; vector channel skipped".into());
    }
    let seed_count = candidates.len();
    let expanded = graph_ranked.len();
    let truncated = candidates.len() >= request.max_candidates;
    let mut ranked: Vec<_> = candidates
        .into_iter()
        .filter_map(|(id, candidate)| {
            visible_by_id.get(id.as_str()).map(|claim| {
                let mut channels: Vec<_> = candidate.channels.into_iter().collect();
                channels.sort();
                RankedFact {
                    claim: (*claim).clone(),
                    score: candidate.score,
                    channels,
                }
            })
        })
        .collect();
    ranked.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.claim.id.cmp(&b.claim.id))
    });
    ranked.truncate(request.max_candidates);

    let ranked_ids = ranked
        .iter()
        .map(|item| item.claim.id.as_str())
        .collect::<HashSet<_>>();
    let (mut conflict_relations, loader_truncated) = load_conflicts(&ranked_ids, 101)?;
    conflict_relations.retain(|relation| {
        relation.tenant_id == tenant
            && relation.system_from <= snapshot
            && relation.system_to.is_none_or(|end| snapshot < end)
            && relation.status == ContradictionStatus::Open
            && (ranked_ids.contains(relation.left_claim_id.as_str())
                || ranked_ids.contains(relation.right_claim_id.as_str()))
    });
    conflict_relations.sort_by(|left, right| left.id.cmp(&right.id));
    let conflicts_truncated = loader_truncated || conflict_relations.len() > 100;
    conflict_relations.truncate(100);
    let mut selected_set = HashSet::new();
    let mut selected_ids = Vec::new();
    for id in ranked
        .iter()
        .flat_map(|item| item.claim.evidence_ids.iter())
        .chain(
            conflict_relations
                .iter()
                .flat_map(|relation| relation.evidence_links.iter().map(|link| &link.evidence_id)),
        )
    {
        if selected_ids.len() == request.max_evidence {
            break;
        }
        if selected_set.insert(id.as_str()) {
            selected_ids.push(id.clone());
        }
    }
    let mut evidence = load_evidence(&selected_ids)?;
    evidence.retain(|item| item.tenant_id == tenant && item.commit_seq <= snapshot);
    evidence.sort_by(|a, b| a.id.cmp(&b.id));
    let evidence_set: HashSet<_> = evidence.iter().map(|item| item.id.as_str()).collect();
    let missing_evidence = ranked
        .iter()
        .filter(|item| {
            !item
                .claim
                .evidence_ids
                .iter()
                .any(|id| evidence_set.contains(id.as_str()))
        })
        .map(|item| item.claim.id.clone())
        .collect();
    let conflicts = find_conflicts(&ranked);
    let elapsed_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);

    Ok(EvidenceBundle {
        snapshot_seq: snapshot,
        valid_time,
        facts: ranked,
        evidence,
        conflicts,
        conflict_relations,
        missing_evidence,
        truncated: truncated || conflicts_truncated,
        degradation,
        trace: RetrievalTrace {
            trace_id: Uuid::now_v7().to_string(),
            snapshot_seq: snapshot,
            text_candidates: text_ranked.len(),
            vector_candidates: vector_ranked.len(),
            sparse_candidates: sparse.map_or(0, |channel| channel.ranked_ids.len()),
            expanded_candidates: expanded,
            filtered_candidates: seed_count,
            elapsed_micros,
            text_index_generation: indexes
                .text
                .map_or(0, |index| index.descriptor().generation.0),
            vector_index_generation: indexes
                .vector
                .map_or(0, |index| index.descriptor().generation.0),
            sparse_index_generation: sparse.map(|channel| channel.generation),
            sparse_index_watermark: sparse.map(|channel| channel.watermark),
            graph_index_generation: indexes
                .graph
                .map_or(0, |index| index.descriptor().generation.0),
            graph_access_operator: Some(graph_access_operator),
            graph_adjacency_visits,
            index_degradation_reason: None,
        },
        _result_memory: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn indexed_graph_ranked(
    graph_index: &dyn Index,
    tenant: &str,
    snapshot: u64,
    valid_time: i64,
    request: &RetrievalRequest,
    seeds: &[String],
    index_work: &mut IndexWorkBudget,
    deadline: Deadline,
) -> std::result::Result<(Vec<String>, Option<u64>), cognivium_common::StableError> {
    if request.max_hops == 0 || seeds.is_empty() {
        return Ok((Vec::new(), Some(0)));
    }
    let seeds = seeds
        .iter()
        .map(|id| ResourceId::parse(id.clone()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let result = index_work.execute(
        64 * 1024 * 1024,
        deadline.min(Deadline::after(Duration::from_secs(1))),
        |budget| {
            graph_index.search(
                &IndexQuery::GraphExpand {
                    tenant: TenantId::parse(tenant)?,
                    seeds,
                    relationship_types: BTreeSet::new(),
                    max_hops: request.max_hops,
                    limit: request.max_candidates,
                    valid_at: valid_time,
                    snapshot: CommitSeq(snapshot),
                },
                budget,
            )
        },
    )?;
    if result.domain != graph_index.descriptor().domain
        || result.snapshot != CommitSeq(snapshot)
        || result.authoritative_acl_checked
    {
        return Err(cognivium_common::StableError::new(
            "INVALID_CANDIDATE_SET",
            "graph candidate metadata is invalid",
        ));
    }
    result.validate()?;
    let adjacency_visits = result
        .filter_provenance
        .filters
        .iter()
        .find_map(|value| value.strip_prefix("adjacency_visits:"))
        .and_then(|value| value.parse().ok());
    Ok((
        result
            .scores
            .into_iter()
            .map(|scored| scored.id.as_str().to_owned())
            .collect(),
        adjacency_visits,
    ))
}

fn index_candidates(
    indexes: RetrievalIndexes<'_>,
    tenant: &str,
    request: &RetrievalRequest,
    query_terms: &HashSet<String>,
    snapshot: u64,
    index_work: &mut IndexWorkBudget,
    deadline: Deadline,
) -> std::result::Result<HashSet<String>, cognivium_common::StableError> {
    index_work.execute(
        64 * 1024 * 1024,
        deadline.min(Deadline::after(Duration::from_secs(1))),
        |budget| search_index_candidates(indexes, tenant, request, query_terms, snapshot, budget),
    )
}

fn search_index_candidates(
    indexes: RetrievalIndexes<'_>,
    tenant: &str,
    request: &RetrievalRequest,
    query_terms: &HashSet<String>,
    snapshot: u64,
    budget: &mut ResourceBudget,
) -> std::result::Result<HashSet<String>, cognivium_common::StableError> {
    let tenant = TenantId::parse(tenant)?;
    let mut ids = HashSet::new();
    if !query_terms.is_empty() {
        let text_index = indexes.text.ok_or_else(|| {
            cognivium_common::StableError::new(
                "INDEX_UNAVAILABLE",
                "full-text index is unavailable",
            )
        })?;
        let mut terms: Vec<_> = query_terms.iter().cloned().collect();
        terms.sort();
        let result = text_index.search(
            &IndexQuery::FullText {
                tenant: tenant.clone(),
                terms,
                mode: FullTextMode::Any,
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            },
            budget,
        )?;
        validate_candidate_set(text_index, &result, snapshot)?;
        ids.extend(result.ids.iter().map(|id| id.as_str().to_owned()));
    }
    if !request.query_vector.is_empty() {
        let vector_index = indexes.vector.ok_or_else(|| {
            cognivium_common::StableError::new("INDEX_UNAVAILABLE", "vector index is unavailable")
        })?;
        let result = vector_index.search(
            &IndexQuery::VectorKnn {
                tenant,
                vector: request.query_vector.clone(),
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            },
            budget,
        )?;
        validate_candidate_set(vector_index, &result, snapshot)?;
        ids.extend(result.ids.iter().map(|id| id.as_str().to_owned()));
    }
    Ok(ids)
}

fn validate_candidate_set(
    index: &dyn Index,
    result: &CandidateSet,
    snapshot: u64,
) -> std::result::Result<(), cognivium_common::StableError> {
    if result.domain != index.descriptor().domain
        || result.snapshot != CommitSeq(snapshot)
        || result.authoritative_acl_checked
    {
        return Err(cognivium_common::StableError::new(
            "INVALID_CANDIDATE_SET",
            "index candidate metadata is invalid",
        ));
    }
    result.validate()
}

fn merge_ranked_channels(
    candidates: &mut HashMap<String, Candidate>,
    text_ranked: &[(String, f32)],
    vector_ranked: &[(String, f32)],
    sparse_ranked: Option<&[String]>,
    graph_ranked: Option<&[String]>,
    maximum_items: usize,
) -> Result<()> {
    let text_ids = text_ranked
        .iter()
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    let vector_ids = vector_ranked
        .iter()
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    let mut channels = Vec::with_capacity(4);
    if !text_ids.is_empty() {
        channels.push(RankedChannel {
            name: "fulltext",
            weight: 1.0,
            items: text_ids.as_slice(),
        });
    }
    if !vector_ids.is_empty() {
        channels.push(RankedChannel {
            name: "vector_exact",
            weight: 1.0,
            items: vector_ids.as_slice(),
        });
    }
    if let Some(sparse_ids) = sparse_ranked.filter(|items| !items.is_empty()) {
        channels.push(RankedChannel {
            name: "learned_sparse",
            weight: 1.0,
            items: sparse_ids,
        });
    }
    if let Some(graph_ids) = graph_ranked.filter(|items| !items.is_empty()) {
        channels.push(RankedChannel {
            name: "graph_proximity",
            weight: 1.0,
            items: graph_ids,
        });
    }
    if channels.is_empty() {
        return Ok(());
    }
    let maximum_items = u32::try_from(maximum_items)
        .map_err(|_| Error::InvalidInput("retrieval candidate limit exceeds u32".into()))?;
    let maximum_unique_candidates = maximum_items
        .checked_mul(4)
        .ok_or_else(|| Error::InvalidInput("retrieval fusion candidate limit overflows".into()))?;
    let fused = reciprocal_rank_fusion(
        &channels,
        RrfLimits {
            rank_constant: 60,
            maximum_channels: 4,
            maximum_items_per_channel: maximum_items,
            maximum_unique_candidates,
        },
    )
    .map_err(|error| Error::CodedConflict {
        code: error.code,
        message: error.message,
    })?;
    for result in fused.into_iter().take(maximum_items as usize) {
        let candidate = candidates.entry(result.id).or_default();
        candidate.score = result.score;
        candidate
            .channels
            .extend(result.contributions.into_iter().map(|item| item.channel));
    }
    Ok(())
}

fn add_entity_exact(candidates: &mut HashMap<String, Candidate>, ids: &[String]) {
    for id in ids {
        let entry = candidates.entry(id.clone()).or_default();
        entry.score += 1.0;
        entry.channels.insert("entity_exact".into());
    }
}

fn ranked_candidate_ids(
    candidates: &HashMap<String, Candidate>,
    maximum_items: usize,
) -> Vec<String> {
    let mut ranked = candidates
        .iter()
        .map(|(id, candidate)| (id.clone(), candidate.score))
        .collect::<Vec<_>>();
    ranked.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    ranked.truncate(maximum_items);
    ranked.into_iter().map(|(id, _)| id).collect()
}

fn truncate_candidates(candidates: &mut HashMap<String, Candidate>, maximum_items: usize) {
    if candidates.len() <= maximum_items {
        return;
    }
    let retained = ranked_candidate_ids(candidates, maximum_items)
        .into_iter()
        .collect::<HashSet<_>>();
    candidates.retain(|id, _| retained.contains(id));
}

fn authority_graph_ranked(
    visible: &[&Claim],
    by_id: &HashMap<&str, &Claim>,
    seeds: &[String],
    max_hops: u8,
    max_candidates: usize,
    deadline: Deadline,
) -> Result<Vec<String>> {
    if max_hops == 0 || max_candidates == 0 || seeds.is_empty() {
        return Ok(Vec::new());
    }
    // Hops are capped at eight. A level needs only the current entities
    // and its smallest unvisited IDs, not a second full adjacency index.
    let mut frontier = seeds.iter().map(String::as_str).collect::<Vec<_>>();
    let mut visited = frontier.iter().copied().collect::<HashSet<_>>();
    let mut ranked = Vec::new();
    for _ in 0..max_hops {
        if frontier.is_empty() || ranked.len() == max_candidates {
            break;
        }
        let mut entities = HashSet::new();
        for id in &frontier {
            if let Some(claim) = by_id.get(id) {
                entities.insert(claim.subject.as_str());
                entities.extend(claim.object.resource_id());
            }
        }
        if entities.is_empty() {
            break;
        }
        let remaining = max_candidates - ranked.len();
        let mut next = BTreeSet::new();
        for (i, claim) in visible.iter().enumerate() {
            if i % 256 == 0 {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            }
            let id = claim.id.as_str();
            if (entities.contains(claim.subject.as_str())
                || claim
                    .object
                    .resource_id()
                    .is_some_and(|object| entities.contains(object)))
                && !visited.contains(id)
            {
                next.insert(id);
                if next.len() > remaining {
                    next.pop_last();
                }
            }
        }
        frontier.clear();
        frontier.extend(next);
        visited.extend(frontier.iter().copied());
        ranked.extend(frontier.iter().map(|id| (*id).to_owned()));
    }
    Ok(ranked)
}

fn find_conflicts(ranked: &[RankedFact]) -> Vec<String> {
    let mut seen: HashMap<(&str, &str), &TypedValue> = HashMap::new();
    let mut conflicts = Vec::new();
    for fact in ranked {
        let key = (fact.claim.subject.as_str(), fact.claim.predicate.as_str());
        if let Some(existing) = seen.insert(key, &fact.claim.object)
            && existing != &fact.claim.object
        {
            conflicts.push(format!("{}:{}", key.0, key.1));
        }
    }
    conflicts.sort();
    conflicts.dedup();
    conflicts
}

pub fn analyze(text: &str) -> HashSet<String> {
    matcher::analyze(text)
}
fn is_cjk(ch: char) -> bool {
    matches!(ch as u32, 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF)
}

fn cosine(a: &[f32], b: &[f32]) -> Option<f32> {
    if a.len() != b.len() || a.is_empty() {
        return None;
    }
    let (mut dot, mut aa, mut bb) = (0.0_f32, 0.0_f32, 0.0_f32);
    for (left, right) in a.iter().zip(b) {
        dot += left * right;
        aa += left * left;
        bb += right * right;
    }
    let denominator = aa.sqrt() * bb.sqrt();
    (denominator > f32::EPSILON).then_some(dot / denominator)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analyzer_supports_contiguous_chinese_and_latin() {
        let terms = analyze("知识数据库 Agent-OS");
        assert!(terms.contains("知识"));
        assert!(terms.contains("数据库"));
        assert!(terms.contains("agent-os"));
    }

    #[test]
    fn cosine_is_exact_and_rejects_zero_vector() {
        assert_eq!(cosine(&[1.0, 0.0], &[1.0, 0.0]), Some(1.0));
        assert_eq!(cosine(&[0.0], &[1.0]), None);
    }

    #[test]
    fn retrieval_mode_is_strict_by_default_and_rejects_unknown_values() {
        let request: RetrievalRequest = serde_json::from_str(r#"{"query":"q"}"#).unwrap();
        assert_eq!(request.mode, RetrievalMode::Strict);
        assert_eq!(
            request.max_index_work,
            RetrievalRequest::DEFAULT_MAX_INDEX_WORK
        );
        assert_eq!(
            request.max_scan_work,
            RetrievalRequest::DEFAULT_MAX_SCAN_WORK
        );
        assert_eq!(
            request.max_materialized_bytes,
            RetrievalRequest::DEFAULT_MAX_MATERIALIZED_BYTES
        );
        assert_eq!(request.deadline_ms, RetrievalRequest::DEFAULT_DEADLINE_MS);
        let request: RetrievalRequest =
            serde_json::from_str(r#"{"query":"q","mode":"best_effort"}"#).unwrap();
        assert_eq!(request.mode, RetrievalMode::BestEffort);
        assert!(
            serde_json::from_str::<RetrievalRequest>(r#"{"query":"q","mode":"silent"}"#).is_err()
        );
    }

    #[test]
    fn retrieval_fusion_is_independent_of_raw_channel_score_scales() {
        let low_scale_text = vec![("a".into(), 0.000_001), ("b".into(), 0.0)];
        let high_scale_text = vec![("a".into(), 1_000_000.0), ("b".into(), -99.0)];
        let low_scale_vector = vec![("b".into(), -1.0), ("a".into(), -2.0)];
        let high_scale_vector = vec![("b".into(), 10_000.0), ("a".into(), f32::NAN)];
        let sparse = vec!["c".into(), "a".into()];
        let graph = vec!["d".into(), "a".into()];
        let mut low_scale = HashMap::new();
        let mut high_scale = HashMap::new();
        merge_ranked_channels(
            &mut low_scale,
            &low_scale_text,
            &low_scale_vector,
            Some(&sparse),
            Some(&graph),
            4,
        )
        .unwrap();
        merge_ranked_channels(
            &mut high_scale,
            &high_scale_text,
            &high_scale_vector,
            Some(&sparse),
            Some(&graph),
            4,
        )
        .unwrap();
        let snapshot = |values: HashMap<String, Candidate>| {
            let mut values = values
                .into_iter()
                .map(|(id, candidate)| {
                    let mut channels = candidate.channels.into_iter().collect::<Vec<_>>();
                    channels.sort();
                    (id, candidate.score.to_bits(), channels)
                })
                .collect::<Vec<_>>();
            values.sort();
            values
        };
        let low_scale = snapshot(low_scale);
        assert_eq!(low_scale, snapshot(high_scale));
        assert!(
            low_scale.iter().any(|(id, _, channels)| {
                id == "c" && channels == &["learned_sparse".to_owned()]
            })
        );
        assert!(
            low_scale.iter().any(|(id, _, channels)| {
                id == "d" && channels == &["graph_proximity".to_owned()]
            })
        );
    }

    #[test]
    fn fusion_truncates_before_populating_the_candidate_map() {
        let text = vec![("a".into(), 1.0), ("b".into(), 0.5)];
        let vector = vec![("c".into(), 1.0), ("d".into(), 0.5)];
        let sparse = vec!["e".into(), "f".into()];
        let graph = vec!["g".into(), "h".into()];
        let mut candidates = HashMap::new();
        merge_ranked_channels(
            &mut candidates,
            &text,
            &vector,
            Some(&sparse),
            Some(&graph),
            2,
        )
        .unwrap();
        assert_eq!(candidates.len(), 2);
    }
}
