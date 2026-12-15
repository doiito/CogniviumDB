//! Ordinary Evidence joins from a fixed, bounded durable authority snapshot.
use super::*;
use crate::engine::retrieval_authority::AdmittedSources;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, SharedResourceBudget};
use cognivium_storage_api::TypeScanOptions;

const BATCH_ROWS: usize = 256;

/// Historical planning may overestimate business predicates after body retirement.
/// Actual filtering/projection reads the pinned disk-authoritative Evidence.
pub(super) fn metadata_predicate_upper_bound(
    evidence: &state::EvidenceMetadata,
    predicate: &BoundPredicate,
) -> bool {
    let value = match predicate.field.as_str() {
        "artifact_uri" | "content_hash" | "locator" => return true,
        "id" => Some(evidence.id.clone().into()),
        "artifact_id" => evidence
            .artifact_ref
            .as_ref()
            .map(|r| r.artifact_id.clone().into()),
        "artifact_version" => evidence
            .artifact_ref
            .as_ref()
            .map(|r| r.artifact_version.into()),
        "artifact_system_from" => evidence
            .artifact_ref
            .as_ref()
            .map(|r| r.artifact_system_from.into()),
        "trust" => Some(evidence.trust.into()),
        "commit_seq" => Some(evidence.commit_seq.into()),
        _ => None,
    };
    predicate_matches(value.as_ref(), predicate)
}

pub(super) struct Prepared {
    candidates: AdmittedSources<(String, u64)>,
    claims: AdmittedSources<Claim>,
    authority: Box<dyn authority::AuthorityReadSnapshot>,
    memory: SharedMemoryBudget,
    options: TypeScanOptions,
    maximum_payload_bytes: usize,
    scanned_rows: usize,
}

pub(super) fn prepare(
    database: &Database,
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    context: QueryExecutionContext<'_>,
) -> Result<Prepared> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(query_budget_exceeded)?;
    if query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Evidence
        || relationship.kind != RelationshipKind::EvidencedBy
        || relationship.min_hops != 1
        || relationship.max_hops != 1
    {
        return Err(Error::InvalidInput(
            "Evidence join requires one outgoing Claim hop".into(),
        ));
    }
    if state.commit_seq < query.snapshot {
        return Err(Error::Conflict(
            "Evidence query snapshot is ahead of State".into(),
        ));
    }
    let deadline = Deadline::at(
        context
            .started
            .checked_add(context.deadline)
            .ok_or_else(query_budget_exceeded)?,
    );
    let maximum_payload_bytes = database.config.resources.query_result_memory_hard_bytes;
    let memory = database
        .query_result_memory
        .bounded_child(maximum_payload_bytes)?;
    let mut candidates = AdmittedSources::new(&memory)?;
    let mut claims = AdmittedSources::new(&memory)?;
    let mut scanned_rows = 0;
    let mut points = 0usize;
    for value in state.knowledge.evidence.values() {
        deadline.check().map_err(authority_error)?;
        if value.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, context.limits.max_scan_rows)?;
        if value.commit_seq > query.snapshot {
            continue;
        }
        let owner = memory
            .reserve(evidence_memory::candidate_bytes(&value.id)?)
            .map_err(memory_error)?;
        candidates.push((value.id.clone(), value.commit_seq), owner)?;
        points = points.checked_add(1).ok_or_else(query_budget_exceeded)?;
    }
    for claim in &state.knowledge.claim_versions {
        deadline.check().map_err(authority_error)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, context.limits.max_scan_rows)?;
        if !claim.visible_at(query.snapshot, query.valid_time)
            || !query
                .predicates
                .iter()
                .filter(|p| p.alias == query.primary_alias)
                .all(|p| claim_predicate_matches(claim, p))
        {
            continue;
        }
        let owner = memory
            .reserve(evidence_memory::claim_bytes(claim)?)
            .map_err(memory_error)?;
        claims.push(claim.clone(), owner)?;
        points = points
            .checked_add(claim.evidence_ids.len())
            .ok_or_else(query_budget_exceeded)?;
    }
    let io = u64::try_from(points)
        .ok()
        .and_then(|n| n.checked_mul(maximum_payload_bytes as u64))
        .ok_or_else(query_budget_exceeded)?;
    let work = SharedResourceBudget::new(
        ResourceBudget::new(
            points.checked_mul(9).ok_or_else(query_budget_exceeded)?,
            io,
            deadline,
        ),
        &memory,
    )
    .map_err(authority_error)?;
    let authority = authority::AuthorityRepository::capture_authority(
        &database.storage,
        state.commit_seq,
        query.snapshot,
    )?;
    Ok(Prepared {
        candidates,
        claims,
        authority,
        memory,
        options: TypeScanOptions { deadline, work },
        maximum_payload_bytes,
        scanned_rows,
    })
}

pub(super) fn execute(
    prepared: Prepared,
    tenant: &str,
    query: &BoundQuery,
    context: QueryExecutionContext<'_>,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(query_budget_exceeded)?;
    let candidates: Vec<_> = prepared.candidates.values().collect();
    let mut eligible = BTreeMap::new();
    for batch in candidates.chunks(BATCH_ROWS) {
        // Candidate fees cover the transient ID copies and this bounded backing.
        let ids = copy_ids(
            batch.iter().map(|candidate| candidate.0.as_str()),
            batch.len(),
        )?;
        prepared.visit(tenant, &ids, &mut |slot, value| {
            let (id, commit) = batch[slot];
            let value = validate(value, tenant, id, *commit, query.snapshot)?;
            if query
                .predicates
                .iter()
                .filter(|p| p.alias == relationship.alias)
                .all(|p| evidence_predicate_matches(value, p))
            {
                if eligible.len() >= context.limits.max_join_build_rows {
                    return Err(query_budget_exceeded());
                }
                eligible.insert(id.as_str(), *commit);
            }
            Ok(true)
        })?;
    }
    let join_build_rows = eligible.len();
    let mut claims: Vec<_> = prepared.claims.values().collect();
    claims.sort_by(|left, right| left.id.cmp(&right.id));
    let mut collector = result_memory::QueryRowCollector::new(
        query,
        context.limits.max_sort_rows,
        context.result_memory,
    )?;
    let mut join_probe_rows = 0usize;
    for claim in claims {
        let mut links: Vec<_> = claim.evidence_ids.iter().collect();
        links.sort();
        links.dedup();
        for batch in links.chunks(BATCH_ROWS) {
            let mut ids = Vec::new();
            ids.try_reserve_exact(batch.len())
                .map_err(|_| query_budget_exceeded())?;
            for id in batch {
                join_probe_rows = join_probe_rows
                    .checked_add(1)
                    .ok_or_else(query_budget_exceeded)?;
                if eligible.contains_key(id.as_str()) {
                    ids.push((*id).clone());
                }
            }
            prepared.visit(tenant, &ids, &mut |slot, value| {
                let id = &ids[slot];
                let value = validate(value, tenant, id, eligible[id.as_str()], query.snapshot)?;
                if !claim.evidence_ids.contains(id) {
                    return Err(changed());
                }
                if query.aggregate_count {
                    collector.increment_count()?;
                } else {
                    let logical_id = format!("{}\0{}", claim.id, value.id);
                    collector.push_pair(&logical_id, claim, value, || {
                        project_evidence_row(claim, value, query)
                    })?;
                }
                Ok(true)
            })?;
        }
    }
    let (rows, result_memory) = collector.finish()?;
    let (rows, sort_rows) = finalize_query_rows(rows, query, context.limits.max_sort_rows)?;
    prepared.options.deadline.check().map_err(authority_error)?;
    Ok(QueryExecution {
        rows,
        result_memory,
        scanned_rows: prepared.scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

impl Prepared {
    fn visit(
        &self,
        tenant: &str,
        ids: &[String],
        visitor: &mut authority::AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        self.authority.visit_evidence_batch_bounded(
            tenant,
            ids,
            self.maximum_payload_bytes,
            &self.options,
            &self.memory,
            visitor,
        )
    }
}

fn copy_ids<'a>(ids: impl Iterator<Item = &'a str>, count: usize) -> Result<Vec<String>> {
    let mut result = Vec::new();
    result
        .try_reserve_exact(count)
        .map_err(|_| query_budget_exceeded())?;
    result.extend(ids.map(str::to_owned));
    Ok(result)
}

fn validate<'a>(
    value: Option<&'a Evidence>,
    tenant: &str,
    id: &str,
    commit: u64,
    snapshot: u64,
) -> Result<&'a Evidence> {
    let value = value.ok_or_else(changed)?;
    if value.tenant_id != tenant
        || value.id != id
        || value.commit_seq != commit
        || commit > snapshot
    {
        return Err(changed());
    }
    Ok(value)
}

fn changed() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "durable Evidence differs from its captured identity".into(),
    }
}
fn authority_error(error: cognivium_common::StableError) -> Error {
    authority::authority_read_error(error)
}
fn memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "QUERY_RESULT_MEMORY".into(),
        message: error.message,
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn historical_metadata_statistics_are_exact_or_conservative_for_all_operators() {
        let body = Evidence {
            id: "e1".into(),
            tenant_id: "tenant-a".into(),
            artifact_uri: "uri".into(),
            content_hash: "hash".into(),
            locator: "位置".into(),
            trust: 0.8,
            commit_seq: 1,
            artifact_ref: None,
        };
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let mut directory = state::EvidenceDirectory::new(&parent).unwrap();
        let record = state::test_evidence_record(body.clone());
        let apply = directory.prepare_apply(0, &record).unwrap().unwrap();
        directory.finish(apply).unwrap();
        let metadata = directory.get("e1").unwrap();
        for field in [
            "id",
            "trust",
            "commit_seq",
            "artifact_id",
            "artifact_version",
            "artifact_system_from",
            "artifact_uri",
            "content_hash",
            "locator",
        ] {
            for operator in [
                PredicateOperator::Equal,
                PredicateOperator::In,
                PredicateOperator::StartsWith,
                PredicateOperator::LessThan,
                PredicateOperator::LessThanOrEqual,
                PredicateOperator::GreaterThan,
                PredicateOperator::GreaterThanOrEqual,
            ] {
                for value in [
                    serde_json::json!(0.5),
                    serde_json::json!("位置"),
                    serde_json::json!(["e1", "位置"]),
                ] {
                    let predicate = BoundPredicate {
                        alias: "e".into(),
                        field: field.into(),
                        operator,
                        value,
                    };
                    let exact = evidence_predicate_matches(&body, &predicate);
                    let estimate = metadata_predicate_upper_bound(metadata, &predicate);
                    if ["artifact_uri", "content_hash", "locator"].contains(&field) {
                        assert!(estimate);
                    } else {
                        assert_eq!(estimate, exact, "{predicate:?}");
                    }
                }
            }
        }
        drop(directory);
        assert_eq!(parent.usage().used, 0);
    }
}
