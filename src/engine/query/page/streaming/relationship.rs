use super::*;
use crate::engine::query_context::DerivedRelationshipCandidate;

mod evidence;

#[derive(Clone)]
pub(super) struct Authorization {
    source: cognivium_query::QueryAuthorizationTarget,
    target: cognivium_query::QueryAuthorizationTarget,
    kind: RelationshipKind,
}

impl Authorization {
    pub(super) fn new(
        query: &BoundQuery,
        plan: &cognivium_query::QueryAuthorizationPlan,
    ) -> Result<Self> {
        let relation = query
            .relationship
            .as_ref()
            .ok_or_else(|| Error::InvalidInput("relationship streaming plan is missing".into()))?;
        let (source, target) =
            super::super::super::secured::relationship_requirements(query, plan)?;
        Ok(Self {
            source: source.clone(),
            target: target.clone(),
            kind: relation.kind,
        })
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct Cursor {
    source_after: Option<String>,
    source_exhausted: bool,
    active: Option<ActiveSource>,
    target_after: Option<String>,
    expanded_edges: usize,
}

#[derive(Clone, Debug)]
struct ActiveSource {
    id: String,
    system_from: u64,
    target: ActiveTarget,
}

#[derive(Clone, Debug)]
enum ActiveTarget {
    Resource(String),
    Evidence,
}

struct TargetCandidate {
    resource: ResourceObject,
    target: ObjectLabelTarget,
}

enum SourceStep {
    Active,
    Exhausted,
}

pub(super) fn eligible(query: &BoundQuery) -> bool {
    let Some(relation) = query.relationship.as_ref() else {
        return false;
    };
    query.entity == EntityKind::Claim
        && matches!(
            (relation.entity, relation.kind),
            (
                EntityKind::Resource,
                RelationshipKind::Subject | RelationshipKind::Object
            ) | (EntityKind::Evidence, RelationshipKind::EvidencedBy)
        )
        && relation.min_hops == 1
        && relation.max_hops == 1
        && !query.aggregate_count
        && query.order_by.is_empty()
        && query.explain != ExplainMode::Explain
}

pub(super) fn uses_resource_target_directory(authorization: &Authorization) -> bool {
    matches!(
        authorization.kind,
        RelationshipKind::Subject | RelationshipKind::Object
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_page(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    authorization: &Authorization,
    page_started: Instant,
    progress: &mut Progress,
    cursor: &mut Cursor,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<bool, StepFailure> {
    loop {
        query_deadline(page_started, session.deadline).map_err(execution_failure)?;
        if collector.len() >= session.page_rows || progress.emitted >= session.query.limit {
            return Ok(false);
        }
        if cursor.active.is_none() {
            match activate_source(
                database,
                session,
                security,
                authorization,
                page_started,
                progress,
                cursor,
            )? {
                SourceStep::Active => {}
                SourceStep::Exhausted => return Ok(true),
            }
        }
        let target_exhausted = match authorization.kind {
            RelationshipKind::Subject | RelationshipKind::Object => scan_resource_target_batch(
                database,
                session,
                security,
                authorization,
                page_started,
                progress,
                cursor,
                collector,
            )?,
            RelationshipKind::EvidencedBy => evidence::scan_target_batch(
                database,
                session,
                security,
                authorization,
                page_started,
                progress,
                cursor,
                collector,
            )?,
            RelationshipKind::Related => {
                return Err(authority_failure(Error::Conflict(
                    "RELATED reached the relationship streaming executor".into(),
                )));
            }
        };
        if target_exhausted {
            finish_source(cursor)?;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn activate_source(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    authorization: &Authorization,
    page_started: Instant,
    progress: &mut Progress,
    cursor: &mut Cursor,
) -> std::result::Result<SourceStep, StepFailure> {
    if cursor.source_exhausted {
        return Ok(SourceStep::Exhausted);
    }
    loop {
        query_deadline(page_started, session.deadline).map_err(execution_failure)?;
        let mut batch = collect_ordered_identity_batch(
            database,
            session,
            OrderedIdentityDomain::Claim,
            cursor.source_after.as_deref(),
            1,
        )?;
        let exhausted = batch.exhausted;
        let Some(candidate_id) = batch.ids.first().cloned() else {
            return Ok(SourceStep::Exhausted);
        };
        progress.ordered_identity_candidates = progress
            .ordered_identity_candidates
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        let kinds = authorize_identity_batch(
            database,
            session,
            security,
            &authorization.source,
            EntityKind::Claim,
            progress,
            &mut batch,
        )?;
        if batch.ids.is_empty() {
            cursor.source_after = Some(candidate_id);
            if exhausted {
                return Ok(SourceStep::Exhausted);
            }
            continue;
        }
        record_authority_batch(progress, batch.ids.len())?;
        let deadline = Deadline::after(session.deadline.saturating_sub(page_started.elapsed()));
        let claims = session
            .authority
            .claims_by_ids(&session.tenant, &batch.ids, deadline)
            .map_err(authority_failure)?;
        if claims.len() != 1 || kinds.as_slice() != [ObjectKind::Claim] {
            return Err(authority_failure(Error::Corruption {
                offset: 0,
                reason: "relationship source authority batch lost alignment".into(),
            }));
        }
        let Some(claim) = claims.into_iter().next().flatten() else {
            cursor.source_after = Some(candidate_id);
            if exhausted {
                return Ok(SourceStep::Exhausted);
            }
            continue;
        };
        if claim.tenant_id != session.tenant || claim.id != candidate_id {
            return Err(candidate_changed("relationship source identity changed"));
        }
        if !claim.visible_at(session.query.snapshot, session.query.valid_time)
            || !session
                .query
                .predicates
                .iter()
                .filter(|predicate| predicate.alias == session.query.primary_alias)
                .all(|predicate| claim_predicate_matches(&claim, predicate))
        {
            cursor.source_after = Some(candidate_id);
            if exhausted {
                return Ok(SourceStep::Exhausted);
            }
            continue;
        }
        let target = match authorization.kind {
            RelationshipKind::Subject => Some(ActiveTarget::Resource(claim.subject.clone())),
            RelationshipKind::Object => claim
                .object
                .resource_id()
                .map(str::to_owned)
                .map(ActiveTarget::Resource),
            RelationshipKind::EvidencedBy => Some(ActiveTarget::Evidence),
            RelationshipKind::Related => None,
        };
        let Some(target) = target else {
            cursor.source_after = Some(candidate_id);
            if exhausted {
                return Ok(SourceStep::Exhausted);
            }
            continue;
        };
        if let ActiveTarget::Resource(link) = &target
            && (link.is_empty() || link.len() > MAX_AUTHORIZED_ID_BYTES)
        {
            return Err(authority_failure(Error::InvalidInput(
                "relationship streaming link exceeds the identity bound".into(),
            )));
        }
        cursor.active = Some(ActiveSource {
            id: claim.id,
            system_from: claim.system_from,
            target,
        });
        cursor.source_exhausted = exhausted;
        cursor.target_after = None;
        return Ok(SourceStep::Active);
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_resource_target_batch(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    authorization: &Authorization,
    page_started: Instant,
    progress: &mut Progress,
    cursor: &mut Cursor,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<bool, StepFailure> {
    let output_remaining = session.page_rows.saturating_sub(collector.len());
    let limit_remaining = session.query.limit.saturating_sub(progress.emitted);
    let scan_remaining = session.max_scan_rows.saturating_sub(progress.scanned);
    let maximum = AUTHORITY_BATCH_ROWS
        .min(output_remaining)
        .min(limit_remaining)
        .min(scan_remaining.saturating_add(1));
    if maximum == 0 {
        return Err(execution_failure(query_budget_exceeded()));
    }
    let active_link = cursor
        .active
        .as_ref()
        .ok_or_else(|| {
            authority_failure(Error::Conflict(
                "relationship target scan lacks an active source".into(),
            ))
        })?
        .resource_link()?;
    let mut batch = if session.relationship_targets.is_some() {
        collect_relationship_target_batch(
            database,
            session,
            active_link,
            cursor.target_after.as_deref(),
            maximum,
        )?
    } else {
        collect_ordered_identity_batch(
            database,
            session,
            OrderedIdentityDomain::Resource,
            cursor.target_after.as_deref(),
            maximum,
        )?
    };
    let exhausted = batch.exhausted;
    if batch.ids.is_empty() {
        return Ok(exhausted);
    }
    for id in &batch.ids {
        cursor.target_after = Some(id.clone());
        progress.ordered_identity_candidates = progress
            .ordered_identity_candidates
            .checked_add(1)
            .ok_or_else(counter_failure)?;
    }
    let kinds = authorize_identity_batch(
        database,
        session,
        security,
        &authorization.target,
        EntityKind::Resource,
        progress,
        &mut batch,
    )?;
    if batch.ids.is_empty() {
        return Ok(exhausted);
    }
    record_authority_batch(progress, batch.ids.len())?;
    let deadline = Deadline::after(session.deadline.saturating_sub(page_started.elapsed()));
    let resources = session
        .authority
        .resources_by_ids(&session.tenant, &batch.ids, deadline)
        .map_err(authority_failure)?;
    if resources.len() != batch.ids.len() || kinds.len() != batch.ids.len() {
        return Err(authority_failure(Error::Corruption {
            offset: 0,
            reason: "relationship target authority batch lost alignment".into(),
        }));
    }
    let active = cursor.active.as_ref().ok_or_else(|| {
        authority_failure(Error::Conflict(
            "relationship target scan lacks an active source".into(),
        ))
    })?;
    let target_alias = &session
        .query
        .relationship
        .as_ref()
        .ok_or_else(|| authority_failure(Error::Conflict("relationship plan changed".into())))?
        .alias;
    let mut matches = Vec::new();
    matches.try_reserve_exact(batch.ids.len()).map_err(|_| {
        execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "relationship target batch allocation failed".into(),
        })
    })?;
    for ((id, kind), resource) in batch.ids.iter().zip(kinds).zip(resources) {
        let Some(resource) = resource else { continue };
        let target = ObjectLabelTarget::for_resource(&resource.id, &resource.payload);
        if resource.tenant_id != session.tenant || resource.id != *id || target.kind != kind {
            return Err(candidate_changed("relationship target identity changed"));
        }
        if resource.system_from > session.query.snapshot
            || resource
                .system_to
                .is_some_and(|end| session.query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(&resource, session.query.valid_time)
            || !session
                .query
                .predicates
                .iter()
                .filter(|predicate| predicate.alias == *target_alias)
                .all(|predicate| resource_predicate_matches(&resource, predicate))
            || !resource_matches_link(&resource, active_link)
        {
            continue;
        }
        matches.push(TargetCandidate { resource, target });
    }
    if matches.is_empty() {
        return Ok(exhausted);
    }
    cursor.expanded_edges = cursor
        .expanded_edges
        .checked_add(matches.len())
        .ok_or_else(counter_failure)?;
    if cursor.expanded_edges > session.max_expanded_edges {
        return Err(execution_failure(query_budget_exceeded()));
    }
    authorize_and_emit(
        database,
        session,
        security,
        authorization.kind,
        page_started,
        progress,
        active,
        &matches,
        collector,
    )?;
    Ok(exhausted)
}

#[allow(clippy::too_many_arguments)]
fn authorize_and_emit(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    kind: RelationshipKind,
    page_started: Instant,
    progress: &mut Progress,
    active: &ActiveSource,
    targets: &[TargetCandidate],
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<(), StepFailure> {
    record_authority_batch(progress, 1)?;
    let deadline = Deadline::after(session.deadline.saturating_sub(page_started.elapsed()));
    let source_ids = [active.id.clone()];
    let claims = session
        .authority
        .claims_by_ids(&session.tenant, &source_ids, deadline)
        .map_err(authority_failure)?;
    let claim = claims
        .into_iter()
        .next()
        .flatten()
        .ok_or_else(|| candidate_changed("relationship source disappeared"))?;
    if !source_matches(&claim, session, active) {
        return Err(candidate_changed(
            "relationship source changed after authorization",
        ));
    }
    let source = ObjectLabelTarget {
        kind: ObjectKind::Claim,
        id: active.id.clone(),
    };
    let active_link = active.resource_link()?;
    let mut edge_candidates = Vec::new();
    edge_candidates
        .try_reserve_exact(targets.len())
        .map_err(|_| {
            execution_failure(Error::Backpressure {
                code: "SECURITY_QUERY_BUDGET".into(),
                message: "relationship edge batch allocation failed".into(),
            })
        })?;
    edge_candidates.extend(targets.iter().map(|target| DerivedRelationshipCandidate {
        kind,
        source: &source,
        source_from: active.system_from,
        target: &target.target,
        target_from: target.resource.system_from,
    }));
    let decisions = {
        let mut context = security.context.lock().map_err(|_| {
            authority_failure(Error::Conflict(
                "relationship streaming security context lock poisoned".into(),
            ))
        })?;
        let scratch_bytes = targets
            .len()
            .checked_mul(
                std::mem::size_of::<DerivedRelationshipCandidate<'_>>()
                    + std::mem::size_of::<bool>()
                    + 3 * MAX_AUTHORIZED_ID_BYTES,
            )
            .ok_or_else(counter_failure)?;
        let _scratch = context
            .reserve_governed_query_scratch(scratch_bytes)
            .map_err(authority_failure)?;
        context
            .decide_derived_relationships(database, &edge_candidates)
            .map_err(authority_failure)?
    };
    for (target, allowed) in targets.iter().zip(decisions) {
        query_deadline(page_started, session.deadline).map_err(execution_failure)?;
        if !allowed {
            continue;
        }
        if !source_matches(&claim, session, active)
            || !target_matches(&target.resource, session, &target.target, active_link)
        {
            return Err(candidate_changed(
                "relationship endpoints changed after edge authorization",
            ));
        }
        if progress.skipped < session.query.skip {
            progress.skipped = progress
                .skipped
                .checked_add(1)
                .ok_or_else(counter_failure)?;
            continue;
        }
        let logical_id = format!("{}\0{}", claim.id, target.resource.id);
        collector
            .push_pair(&logical_id, &claim, &target.resource, || {
                project_relationship_row(&claim, &target.resource, &session.query)
            })
            .map_err(row_failure)?;
        progress.emitted = progress
            .emitted
            .checked_add(1)
            .ok_or_else(counter_failure)?;
    }
    Ok(())
}

fn finish_source(cursor: &mut Cursor) -> std::result::Result<(), StepFailure> {
    let active = cursor.active.take().ok_or_else(|| {
        authority_failure(Error::Conflict(
            "relationship source completion lacks an active source".into(),
        ))
    })?;
    cursor.source_after = Some(active.id);
    cursor.target_after = None;
    Ok(())
}

fn source_matches(claim: &Claim, session: &StreamingSession, active: &ActiveSource) -> bool {
    claim.tenant_id == session.tenant
        && claim.id == active.id
        && claim.system_from == active.system_from
        && claim.visible_at(session.query.snapshot, session.query.valid_time)
        && session
            .query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == session.query.primary_alias)
            .all(|predicate| claim_predicate_matches(claim, predicate))
        && match session
            .query
            .relationship
            .as_ref()
            .map(|relation| relation.kind)
        {
            Some(RelationshipKind::Subject) => active
                .resource_link()
                .is_ok_and(|link| claim.subject == link),
            Some(RelationshipKind::Object) => active
                .resource_link()
                .is_ok_and(|link| claim.object.resource_id() == Some(link)),
            Some(RelationshipKind::EvidencedBy) => {
                matches!(active.target, ActiveTarget::Evidence)
            }
            Some(RelationshipKind::Related) | None => false,
        }
}

impl ActiveSource {
    fn resource_link(&self) -> std::result::Result<&str, StepFailure> {
        match &self.target {
            ActiveTarget::Resource(link) => Ok(link),
            ActiveTarget::Evidence => Err(authority_failure(Error::Conflict(
                "Evidence relationship reached the Resource target executor".into(),
            ))),
        }
    }
}

fn target_matches(
    resource: &ResourceObject,
    session: &StreamingSession,
    target: &ObjectLabelTarget,
    link: &str,
) -> bool {
    let Some(alias) = session
        .query
        .relationship
        .as_ref()
        .map(|relation| relation.alias.as_str())
    else {
        return false;
    };
    resource.tenant_id == session.tenant
        && resource.id == target.id
        && ObjectLabelTarget::for_resource(&resource.id, &resource.payload).kind == target.kind
        && resource.system_from <= session.query.snapshot
        && resource
            .system_to
            .is_none_or(|end| session.query.snapshot < end)
        && !resource.deleted
        && resource_valid_at(resource, session.query.valid_time)
        && session
            .query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == alias)
            .all(|predicate| resource_predicate_matches(resource, predicate))
        && resource_matches_link(resource, link)
}

fn resource_matches_link(resource: &ResourceObject, link: &str) -> bool {
    resource.id == link
        || matches!(
            &resource.payload,
            ResourcePayload::Entity { canonical_id, .. } if canonical_id == link
        )
}

fn record_authority_batch(
    progress: &mut Progress,
    rows: usize,
) -> std::result::Result<(), StepFailure> {
    progress.authority_point_batch_calls = progress
        .authority_point_batch_calls
        .checked_add(1)
        .ok_or_else(counter_failure)?;
    progress.authority_point_reads = progress
        .authority_point_reads
        .checked_add(rows)
        .ok_or_else(counter_failure)?;
    Ok(())
}

fn candidate_changed(message: &str) -> StepFailure {
    authority_failure(Error::Conflict(message.into()))
}
