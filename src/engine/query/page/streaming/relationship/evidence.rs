use super::*;
use crate::engine::query_context::{GovernedEvidenceRead, MAXIMUM_DERIVED_RELATIONSHIP_BATCH};

struct EvidenceTarget {
    commit: u64,
    target: ObjectLabelTarget,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_target_batch(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    authorization: &Authorization,
    page_started: Instant,
    progress: &mut Progress,
    cursor: &mut Cursor,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<bool, StepFailure> {
    let active = cursor.active.as_ref().ok_or_else(|| {
        authority_failure(Error::Conflict(
            "Evidence target scan lacks an active source".into(),
        ))
    })?;
    if !matches!(active.target, ActiveTarget::Evidence) {
        return Err(authority_failure(Error::Conflict(
            "Evidence target scan received a Resource source".into(),
        )));
    }
    let output_remaining = session.page_rows.saturating_sub(collector.len());
    let limit_remaining = session.query.limit.saturating_sub(progress.emitted);
    let scan_remaining = session.max_scan_rows.saturating_sub(progress.scanned);
    let maximum = AUTHORITY_BATCH_ROWS
        .min(MAXIMUM_DERIVED_RELATIONSHIP_BATCH)
        .min(output_remaining)
        .min(limit_remaining)
        .min(scan_remaining.saturating_add(1));
    if maximum == 0 {
        return Err(execution_failure(query_budget_exceeded()));
    }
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
        .ok_or_else(|| candidate_changed("Evidence relationship source disappeared"))?;
    if !source_matches(&claim, session, active) {
        return Err(candidate_changed(
            "Evidence relationship source changed before link traversal",
        ));
    }

    let mut batch = collect_link_batch(database, &claim, cursor.target_after.as_deref(), maximum)?;
    let exhausted = batch.exhausted;
    if batch.ids.is_empty() {
        return Ok(true);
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
        EntityKind::Evidence,
        progress,
        &mut batch,
    )?;
    if batch.ids.is_empty() {
        return Ok(exhausted);
    }
    read_authorized_targets(
        database,
        session,
        security,
        page_started,
        progress,
        active,
        &claim,
        &batch.ids,
        &kinds,
        &mut cursor.expanded_edges,
        collector,
    )?;
    query_deadline(page_started, session.deadline).map_err(execution_failure)?;
    Ok(exhausted)
}

fn collect_link_batch(
    database: &Database,
    claim: &Claim,
    after: Option<&str>,
    maximum: usize,
) -> std::result::Result<IdentityBatch, StepFailure> {
    let bytes = maximum
        .checked_mul(
            mem::size_of::<String>()
                .checked_add(MAX_AUTHORIZED_ID_BYTES)
                .and_then(|value| value.checked_add(IDENTITY_ALLOCATION_OVERHEAD))
                .ok_or_else(counter_failure)?,
        )
        .ok_or_else(counter_failure)?;
    let memory = database
        .query_result_memory
        .retain_bytes(bytes)
        .map_err(execution_failure)?;
    let (ids, exhausted) = select_link_ids(claim, after, maximum)?;
    Ok(IdentityBatch {
        ids,
        exhausted,
        _memory: memory,
    })
}

fn select_link_ids(
    claim: &Claim,
    after: Option<&str>,
    maximum: usize,
) -> std::result::Result<(Vec<String>, bool), StepFailure> {
    let mut ids = Vec::<String>::new();
    ids.try_reserve_exact(maximum).map_err(|_| {
        execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "Evidence link batch allocation failed".into(),
        })
    })?;
    for id in &claim.evidence_ids {
        if id.is_empty() || id.len() > MAX_AUTHORIZED_ID_BYTES {
            return Err(authority_failure(Error::InvalidInput(
                "Evidence relationship link exceeds the identity bound".into(),
            )));
        }
        if after.is_some_and(|after| id.as_str() <= after) {
            continue;
        }
        let Err(position) = ids.binary_search(id) else {
            continue;
        };
        if ids.len() < maximum {
            ids.insert(position, id.clone());
        } else if position < maximum {
            ids.pop();
            ids.insert(position, id.clone());
        }
    }
    let exhausted = ids.last().is_none_or(|last| {
        !claim
            .evidence_ids
            .iter()
            .any(|id| id.as_str() > last.as_str())
    });
    Ok((ids, exhausted))
}

#[allow(clippy::too_many_arguments)]
fn read_authorized_targets(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    page_started: Instant,
    progress: &mut Progress,
    active: &ActiveSource,
    claim: &Claim,
    ids: &[String],
    kinds: &[ObjectKind],
    expanded_edges: &mut usize,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<(), StepFailure> {
    if ids.len() != kinds.len() || ids.len() > MAXIMUM_DERIVED_RELATIONSHIP_BATCH {
        return Err(candidate_changed(
            "Evidence target metadata batch lost alignment",
        ));
    }
    let mut context = security.context.lock().map_err(|_| {
        authority_failure(Error::Conflict(
            "Evidence streaming context lock poisoned".into(),
        ))
    })?;
    let scratch = ids
        .len()
        .checked_mul(
            mem::size_of::<EvidenceTarget>()
                + mem::size_of::<DerivedRelationshipCandidate<'_>>()
                + mem::size_of::<bool>()
                + mem::size_of::<String>()
                + mem::size_of::<u64>()
                + 2 * MAX_AUTHORIZED_ID_BYTES
                + 128,
        )
        .and_then(|n| {
            n.checked_add(MAX_AUTHORIZED_ID_BYTES + mem::size_of::<ObjectLabelTarget>() + 128)
        })
        .ok_or_else(counter_failure)?;
    // Metadata, IDs and all Vec backing drop before this aggregate owner.
    let _scratch = context
        .reserve_governed_query_scratch(scratch)
        .map_err(authority_failure)?;
    let source = ObjectLabelTarget {
        kind: ObjectKind::Claim,
        id: active.id.clone(),
    };
    let mut targets = Vec::new();
    targets
        .try_reserve_exact(ids.len())
        .map_err(|_| counter_failure())?;
    {
        let state = database
            .state
            .read()
            .map_err(lock_error)
            .map_err(authority_failure)?;
        if state.commit_seq < session.query.snapshot {
            return Err(candidate_changed(
                "Evidence metadata is behind its fixed snapshot",
            ));
        }
        for (id, kind) in ids.iter().zip(kinds) {
            if *kind != ObjectKind::Evidence {
                return Err(candidate_changed("Evidence authorization kind changed"));
            }
            let Some(metadata) = state.knowledge.evidence.get(id).filter(|value| {
                value.tenant_id == session.tenant
                    && value.id == *id
                    && value.commit_seq <= session.query.snapshot
            }) else {
                continue;
            };
            targets.push(EvidenceTarget {
                target: ObjectLabelTarget {
                    kind: ObjectKind::Evidence,
                    id: id.clone(),
                },
                commit: metadata.commit_seq,
            });
        }
    }
    let mut edges = Vec::new();
    edges
        .try_reserve_exact(targets.len())
        .map_err(|_| counter_failure())?;
    edges.extend(targets.iter().map(|target| DerivedRelationshipCandidate {
        kind: RelationshipKind::EvidencedBy,
        source: &source,
        source_from: active.system_from,
        target: &target.target,
        target_from: target.commit,
    }));
    let decisions = context
        .decide_derived_relationships(database, &edges)
        .map_err(authority_failure)?;
    if decisions.len() != targets.len() {
        return Err(candidate_changed("Evidence edge decisions lost alignment"));
    }
    drop(edges);
    let mut admitted = Vec::new();
    let mut commits = Vec::new();
    admitted
        .try_reserve_exact(targets.len())
        .map_err(|_| counter_failure())?;
    commits
        .try_reserve_exact(targets.len())
        .map_err(|_| counter_failure())?;
    for (target, allowed) in targets.into_iter().zip(decisions) {
        if allowed {
            admitted.push(target.target.id);
            commits.push(target.commit);
        }
    }
    if admitted.is_empty() {
        return Ok(());
    }
    record_authority_batch(progress, admitted.len())?;
    let deadline = Deadline::at(
        page_started
            .checked_add(session.deadline)
            .ok_or_else(counter_failure)?,
    );
    let read = GovernedEvidenceRead {
        snapshot: Some((session.query.snapshot, session.authority.as_ref())),
        tenant: &session.tenant,
        ids: &admitted,
        deadline,
    };
    let mut emission = Emission {
        session,
        page_started,
        progress,
        active,
        claim,
        expanded_edges,
        collector,
    };
    let mut callback_stage = None;
    context
        .visit_governed_evidence_from(database, read, &mut |slot, evidence| match emission.row(
            &admitted[slot],
            commits[slot],
            evidence,
        ) {
            Ok(()) => Ok(true),
            Err(failure) => {
                callback_stage = Some(failure.stage);
                Err(failure.error)
            }
        })
        .map_err(|error| StepFailure {
            error,
            stage: callback_stage.unwrap_or(QueryFailureStage::AuthorityResolve),
        })
}

struct Emission<'a> {
    session: &'a StreamingSession,
    page_started: Instant,
    progress: &'a mut Progress,
    active: &'a ActiveSource,
    claim: &'a Claim,
    expanded_edges: &'a mut usize,
    collector: &'a mut result_memory::QueryPageRowCollector,
}

impl Emission<'_> {
    fn row(
        &mut self,
        id: &str,
        commit: u64,
        evidence: Option<&Evidence>,
    ) -> std::result::Result<(), StepFailure> {
        query_deadline(self.page_started, self.session.deadline).map_err(execution_failure)?;
        let evidence =
            evidence.ok_or_else(|| candidate_changed("authorized Evidence body disappeared"))?;
        if evidence.id != id
            || evidence.tenant_id != self.session.tenant
            || evidence.commit_seq != commit
        {
            return Err(candidate_changed(
                "Evidence body differs from its authorized identity",
            ));
        }
        let target_alias = self
            .session
            .query
            .relationship
            .as_ref()
            .ok_or_else(|| candidate_changed("Evidence relationship plan changed"))?
            .alias
            .as_str();
        if !evidence_matches(evidence, self.session, id, target_alias) {
            return Ok(());
        }
        if !source_matches(self.claim, self.session, self.active)
            || !self.claim.evidence_ids.contains(&evidence.id)
        {
            return Err(candidate_changed(
                "Evidence source changed after authorization",
            ));
        }
        *self.expanded_edges = self
            .expanded_edges
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        if *self.expanded_edges > self.session.max_expanded_edges {
            return Err(execution_failure(query_budget_exceeded()));
        }
        if self.progress.skipped < self.session.query.skip {
            self.progress.skipped = self
                .progress
                .skipped
                .checked_add(1)
                .ok_or_else(counter_failure)?;
            return Ok(());
        }
        let logical_id = format!("{}\0{}", self.claim.id, evidence.id);
        self.collector
            .push_pair(&logical_id, self.claim, evidence, || {
                project_evidence_row(self.claim, evidence, &self.session.query)
            })
            .map_err(row_failure)?;
        self.progress.emitted = self
            .progress
            .emitted
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        Ok(())
    }
}

fn evidence_matches(
    evidence: &Evidence,
    session: &StreamingSession,
    id: &str,
    target_alias: &str,
) -> bool {
    evidence.tenant_id == session.tenant
        && evidence.id == id
        && evidence.commit_seq <= session.query.snapshot
        && session
            .query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == target_alias)
            .all(|predicate| evidence_predicate_matches(evidence, predicate))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(claim: &Claim, after: Option<&str>, maximum: usize) -> (Vec<String>, bool) {
        match select_link_ids(claim, after, maximum) {
            Ok(selected) => selected,
            Err(_) => panic!("valid Evidence links must be selectable"),
        }
    }

    fn claim_with_links(links: &[&str]) -> Claim {
        Claim {
            id: "claim-a".into(),
            tenant_id: "tenant-a".into(),
            subject: "entity:a".into(),
            predicate: "supports".into(),
            object: TypedValue::String("value".into()),
            status: ClaimStatus::Verified,
            valid_from: 0,
            valid_to: None,
            system_from: 7,
            system_to: None,
            evidence_ids: links.iter().map(|value| (*value).to_owned()).collect(),
            confidence: 0.99,
            text: "claim a".into(),
            embedding: Vec::new(),
            observation_id: "observation-a".into(),
            attributes: BTreeMap::new(),
            superseded_by: None,
        }
    }

    #[test]
    fn evidence_links_use_stable_bounded_successor_pages() {
        let claim = claim_with_links(&["evidence-c", "evidence-a", "evidence-b", "evidence-a"]);
        let (first, exhausted) = select(&claim, None, 2);
        assert_eq!(first, ["evidence-a", "evidence-b"]);
        assert!(!exhausted);

        let (second, exhausted) = select(&claim, first.last().map(String::as_str), 2);
        assert_eq!(second, ["evidence-c"]);
        assert!(exhausted);

        let (complete, exhausted) = select(&claim, second.last().map(String::as_str), 2);
        assert!(complete.is_empty());
        assert!(exhausted);
    }

    #[test]
    fn evidence_links_reject_invalid_identity_before_paging() {
        let empty = claim_with_links(&[""]);
        assert!(select_link_ids(&empty, None, 1).is_err());
        let oversized = "x".repeat(MAX_AUTHORIZED_ID_BYTES + 1);
        let oversized = claim_with_links(&[&oversized]);
        assert!(select_link_ids(&oversized, None, 1).is_err());
    }
}
