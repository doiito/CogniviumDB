use super::*;
use cognivium_policy::ObjectKind;
mod relationship;

pub(super) fn relationship_requirements<'a>(
    query: &BoundQuery,
    authorization: &'a cognivium_query::QueryAuthorizationPlan,
) -> Result<(
    &'a cognivium_query::QueryAuthorizationTarget,
    &'a cognivium_query::QueryAuthorizationTarget,
)> {
    relationship::requirements(query, authorization)
}

const CANDIDATE_BATCH: usize = cognivium_authenticated_map::MAXIMUM_BATCH_KEYS;
const MAX_CANDIDATE_ID_BYTES: usize = 256;

struct CandidateIdentity {
    target: ObjectLabelTarget,
    system_from: u64,
}

struct CandidateGate<'database, 'context, 'plan> {
    database: &'database Database,
    context: &'context mut SecurityQueryContext,
    requirement: &'plan cognivium_query::QueryAuthorizationTarget,
    fields: Vec<&'plan str>,
}

impl CandidateGate<'_, '_, '_> {
    fn decide_batch(&mut self, candidates: &[(usize, CandidateIdentity)]) -> Result<Vec<bool>> {
        decide_candidate_targets(
            self.database,
            self.context,
            self.requirement,
            &self.fields,
            candidates,
        )
    }
}

fn decide_candidate_targets(
    database: &Database,
    context: &mut SecurityQueryContext,
    requirement: &cognivium_query::QueryAuthorizationTarget,
    fields: &[&str],
    candidates: &[(usize, CandidateIdentity)],
) -> Result<Vec<bool>> {
    let targets = candidate_targets(candidates)?;
    decide_targets(database, context, requirement, fields, &targets)
}

fn candidate_targets(candidates: &[(usize, CandidateIdentity)]) -> Result<Vec<ObjectLabelTarget>> {
    let mut targets = Vec::new();
    targets
        .try_reserve_exact(candidates.len())
        .map_err(|_| Error::Backpressure {
            code: "SECURITY_QUERY_BUDGET".into(),
            message: "query authorization target batch allocation failed".into(),
        })?;
    targets.extend(
        candidates
            .iter()
            .map(|(_, identity)| identity.target.clone()),
    );
    Ok(targets)
}

pub(super) fn decide_targets(
    database: &Database,
    context: &mut SecurityQueryContext,
    requirement: &cognivium_query::QueryAuthorizationTarget,
    fields: &[&str],
    targets: &[ObjectLabelTarget],
) -> Result<Vec<bool>> {
    if requirement.requires_entire_object() {
        database.decide_query_entire_objects_batch(context, targets)
    } else {
        database.decide_query_object_fields_batch(context, targets, fields)
    }
}

impl Database {
    /// Executes the authority-only, non-relationship Query Language subset
    /// through the caller's fixed security context. The returned rows remain
    /// opaque until their original witness is revalidated with `value`.
    pub fn query_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        request: &QueryRequest,
    ) -> Result<AuthorizedQueryResponse> {
        let (response, basis) = self.execute_governed_query(context, request, None)?;
        if let Some(basis) = basis {
            self.commit_atomic_query_audit(context, &basis, &response)?;
        }
        Ok(response)
    }

    pub(in crate::engine) fn query_with_security_context_for_pages(
        &self,
        context: &mut SecurityQueryContext,
        request: &QueryRequest,
        page_rows: usize,
    ) -> Result<(
        AuthorizedQueryResponse,
        Option<query_audit::QueryAuditBasis>,
    )> {
        self.execute_governed_query(context, request, Some(page_rows))
    }

    fn execute_governed_query(
        &self,
        context: &mut SecurityQueryContext,
        request: &QueryRequest,
        page_rows: Option<usize>,
    ) -> Result<(
        AuthorizedQueryResponse,
        Option<query_audit::QueryAuditBasis>,
    )> {
        validate_query_request("governed", request)?;
        let hook = context.constrain_query(self, request.max_rows)?;
        let requested_deadline = Duration::from_millis(request.deadline_ms);
        let (tenant, snapshot, deadline) =
            context.governed_query_scope(self, hook.maximum_rows, requested_deadline)?;
        let secured = planning::prepare_secured(
            self,
            snapshot,
            request,
            hook.maximum_rows,
            hook.primary_id_prefix.as_deref(),
        )?;
        let planning::SecuredPlannedQuery {
            planned,
            authorization,
        } = secured;
        let planning::PlannedQuery {
            query,
            physical: _,
            mut trace,
            claim_index: _,
            resource_index: _,
        } = planned;
        context.bind_hook_plan_trace(&mut trace);
        let started = Instant::now();
        let limits = QueryExecutionLimits {
            max_scan_rows: request.max_scan_rows,
            max_join_build_rows: request.max_join_build_rows,
            max_path_frontier: request.max_path_frontier,
            max_expanded_edges: request.max_expanded_edges,
            max_sort_rows: request.max_sort_rows,
        };
        let execution = if query.relationship.is_some() {
            relationship::execute_relationship(
                self,
                context,
                &tenant,
                &query,
                &authorization,
                started,
                deadline,
                limits,
            )?
        } else {
            let requirement = authorization
                .targets()
                .first()
                .filter(|target| {
                    authorization.targets().len() == 1
                        && target.alias() == query.primary_alias
                        && target.entity() == query.entity
                })
                .ok_or_else(|| {
                    Error::InvalidInput("governed query authorization plan is invalid".into())
                })?;
            let fields = requirement.fields().iter().map(String::as_str).collect();
            let gate = CandidateGate {
                database: self,
                context,
                requirement,
                fields,
            };
            execute(self, &tenant, &query, started, deadline, limits, gate)?
        };
        let result_memory = execution.result_memory;
        let rows = execution.rows;
        trace.actual_rows = Some(rows.len());
        trace.filtered_rows = Some(execution.scanned_rows.saturating_sub(rows.len()));
        trace.actual_access_operator = execution.actual_access_operator;
        trace.candidate_rows = None;
        trace.candidate_rows_by_path.clear();
        trace.scanned_rows = Some(execution.scanned_rows);
        trace.join_build_rows = None;
        trace.join_probe_rows = None;
        trace.path_frontier_rows = None;
        trace.expanded_edges = None;
        trace.sort_rows = Some(execution.sort_rows);
        trace.storage_typed_scan = None;
        trace.elapsed_micros = None;
        trace.claim_index_generation = 0;
        trace.claim_vector_index_generation = 0;
        trace.resource_index_generation = 0;
        trace.index_watermarks.clear();
        trace.degraded = false;
        trace.degradation_reason = None;
        let response = self.govern_query_response(
            QueryResponse {
                mode: query.explain,
                snapshot_seq: query.snapshot,
                valid_time: query.valid_time,
                rows,
                plan: trace,
                _result_memory: None,
            },
            result_memory,
        )?;
        let response = context.finish_governed_query(self, response)?;
        let basis = hook
            .audit_stamp
            .map(|stamp| {
                self.prepare_query_audit_basis(
                    context,
                    request,
                    &authorization,
                    &response,
                    stamp,
                    page_rows,
                )
            })
            .transpose()?;
        Ok((response, basis))
    }
}

fn execute(
    database: &Database,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
    mut gate: CandidateGate<'_, '_, '_>,
) -> Result<QueryExecution> {
    let candidate_count = {
        let state = database.state.read().map_err(lock_error)?;
        if state.commit_seq < query.snapshot {
            return Err(Error::Conflict(
                "query authority state is behind its fixed snapshot".into(),
            ));
        }
        match query.entity {
            EntityKind::Claim => state.knowledge.claim_versions.len(),
            EntityKind::Resource => state.resource.resource_versions.len(),
            EntityKind::Evidence => {
                return Err(Error::InvalidInput(
                    "Evidence requires a governed relationship executor".into(),
                ));
            }
        }
    };
    // One bounded batch is retained across a short state read and the
    // following authorization calls. Charge both its entries and owned IDs
    // to the original security context before allocating either one.
    let _candidate_scratch = (candidate_count > 0)
        .then(|| {
            gate.context.reserve_governed_query_scratch(
                CANDIDATE_BATCH
                    * (std::mem::size_of::<(usize, CandidateIdentity)>()
                        + std::mem::size_of::<ObjectLabelTarget>()
                        + MAX_CANDIDATE_ID_BYTES * 2
                        + std::mem::size_of::<bool>()),
            )
        })
        .transpose()?;
    let maximum_ordered_rows = result_memory::effective_ordered_rows(
        limits.max_sort_rows,
        limits.max_scan_rows,
        candidate_count,
    );
    let mut collector = result_memory::QueryRowCollector::new(
        query,
        maximum_ordered_rows,
        &database.query_result_memory,
    )?;
    let mut admitted_scan_rows = 0_usize;
    let mut visible_rows = 0_usize;
    for start in (0..candidate_count).step_by(CANDIDATE_BATCH) {
        query_deadline(started, deadline)?;
        let candidates = candidate_batch(
            database,
            tenant,
            query,
            start,
            candidate_count.min(start.saturating_add(CANDIDATE_BATCH)),
        )?;
        let decisions = gate.decide_batch(&candidates)?;
        for ((ordinal, identity), allowed) in candidates.into_iter().zip(decisions) {
            query_deadline(started, deadline)?;
            if !allowed {
                continue;
            }
            consume_query_scan(&mut admitted_scan_rows, limits.max_scan_rows)?;
            let state = database.state.read().map_err(lock_error)?;
            match query.entity {
                EntityKind::Claim => {
                    let claim = state
                        .knowledge
                        .claim_versions
                        .get(ordinal)
                        .ok_or_else(candidate_changed)?;
                    if claim.tenant_id != tenant
                        || claim.id != identity.target.id
                        || claim.system_from != identity.system_from
                    {
                        return Err(candidate_changed());
                    }
                    if !claim.visible_at(query.snapshot, query.valid_time) {
                        continue;
                    }
                    visible_rows = visible_rows.saturating_add(1);
                    if !query
                        .predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                    {
                        continue;
                    }
                    collector.push_source(&claim.id, claim, || {
                        project_claim(claim, query).map_err(Error::Serialization)
                    })?;
                }
                EntityKind::Resource => {
                    let resource = state
                        .resource
                        .resource_versions
                        .get(ordinal)
                        .ok_or_else(candidate_changed)?;
                    if resource.tenant_id != tenant
                        || resource.id != identity.target.id
                        || resource.system_from != identity.system_from
                        || ObjectLabelTarget::for_resource(&resource.id, &resource.payload).kind
                            != identity.target.kind
                    {
                        return Err(candidate_changed());
                    }
                    if resource.system_from > query.snapshot
                        || resource.system_to.is_some_and(|end| query.snapshot >= end)
                        || resource.deleted
                        || !resource_valid_at(resource, query.valid_time)
                    {
                        continue;
                    }
                    visible_rows = visible_rows.saturating_add(1);
                    if !query
                        .predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                    {
                        continue;
                    }
                    collector.push_source(&resource.id, resource, || {
                        project_resource(resource, query).map_err(Error::Serialization)
                    })?;
                }
                EntityKind::Evidence => unreachable!("evidence was rejected before execution"),
            }
        }
    }
    let (rows, result_memory) = collector.finish()?;
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory,
        scanned_rows: visible_rows,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(match query.entity {
            EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
            EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
            EntityKind::Evidence => unreachable!("evidence was rejected before execution"),
        }),
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

fn candidate_batch(
    database: &Database,
    tenant: &str,
    query: &BoundQuery,
    start: usize,
    end: usize,
) -> Result<Vec<(usize, CandidateIdentity)>> {
    let state = database.state.read().map_err(lock_error)?;
    if state.commit_seq < query.snapshot {
        return Err(Error::Conflict(
            "query authority state is behind its fixed snapshot".into(),
        ));
    }
    let mut candidates = Vec::with_capacity(end - start);
    for ordinal in start..end {
        if let Some(identity) = candidate_identity(&state, tenant, query, ordinal)? {
            candidates.push((ordinal, identity));
        }
    }
    Ok(candidates)
}

fn candidate_identity(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    ordinal: usize,
) -> Result<Option<CandidateIdentity>> {
    let identity = match query.entity {
        EntityKind::Claim => {
            let claim = state
                .knowledge
                .claim_versions
                .get(ordinal)
                .ok_or_else(candidate_changed)?;
            if claim.tenant_id != tenant
                || claim.system_from > query.snapshot
                || claim.system_to.is_some_and(|end| query.snapshot >= end)
            {
                return Ok(None);
            }
            validate_candidate_id(&claim.id)?;
            CandidateIdentity {
                target: ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: claim.id.clone(),
                },
                system_from: claim.system_from,
            }
        }
        EntityKind::Resource => {
            let resource = state
                .resource
                .resource_versions
                .get(ordinal)
                .ok_or_else(candidate_changed)?;
            if resource.tenant_id != tenant
                || resource.system_from > query.snapshot
                || resource.system_to.is_some_and(|end| query.snapshot >= end)
                || resource.deleted
            {
                return Ok(None);
            }
            validate_candidate_id(&resource.id)?;
            CandidateIdentity {
                target: ObjectLabelTarget::for_resource(&resource.id, &resource.payload),
                system_from: resource.system_from,
            }
        }
        EntityKind::Evidence => {
            return Err(Error::InvalidInput(
                "Evidence requires a governed relationship executor".into(),
            ));
        }
    };
    Ok(Some(identity))
}

fn candidate_changed() -> Error {
    Error::Conflict("query candidate changed during authorization".into())
}

fn validate_candidate_id(id: &str) -> Result<()> {
    if id.len() > MAX_CANDIDATE_ID_BYTES {
        // Business resources may carry longer IDs than the authenticated
        // label format can represent. Refuse the governed query without
        // allocating or exposing that ID; the database itself is not corrupt.
        return Err(Error::Forbidden);
    }
    Ok(())
}
