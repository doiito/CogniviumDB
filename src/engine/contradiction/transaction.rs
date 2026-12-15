use super::*;

pub(in crate::engine) fn validate_durable_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ApplyContradiction {
        expected_relation_system_from,
        relation,
        claim_expectations,
        claim_transitions,
    } = &record.operation
    else {
        return Ok(());
    };
    validation::validate_relation(relation, true)?;
    validation::validate_claim_refs(claim_expectations, true)?;
    validation::validate_claim_transitions(claim_transitions, relation)?;
    let (action, event, outcome) = match relation.status {
        ContradictionStatus::Open => (
            "contradiction.open",
            "contradiction.opened",
            relation.reason_code.as_str(),
        ),
        ContradictionStatus::Resolved => (
            "contradiction.resolve",
            "contradiction.resolved",
            relation
                .resolution
                .as_ref()
                .ok_or_else(|| corrupt_message("resolved contradiction has no resolution"))?
                .reason_code
                .as_str(),
        ),
    };
    let expected_objects = vec![
        relation.id.clone(),
        relation.left_claim_id.clone(),
        relation.right_claim_id.clone(),
    ];
    let expected_relation_shape = match relation.status {
        ContradictionStatus::Open => relation.opened_commit_seq == record.commit_seq,
        ContradictionStatus::Resolved => {
            expected_relation_system_from.is_some()
                && relation.resolved_commit_seq == Some(record.commit_seq)
        }
    };
    let hook_format_valid = record.audit.hook.is_none()
        && matches!(
            (record.format_version, record.outbox.hook.as_ref()),
            (1, None) | (4, Some(_))
        );
    if !hook_format_valid
        || !expected_relation_shape
        || relation.tenant_id != record.tenant_id
        || relation.system_from != record.commit_seq
        || claim_expectations[0].claim_id != relation.left_claim_id
        || claim_expectations[1].claim_id != relation.right_claim_id
        || expected_relation_system_from == &Some(0)
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != action
        || record.audit.subject.trim().is_empty()
        || record.audit.subject.len() > 1_024
        || record.audit.object_ids != expected_objects
        || record.audit.outcome != outcome
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != event
        || record.outbox.aggregate_id != relation.id
    {
        return Err(corrupt_message(
            "contradiction durable audit/outbox envelope is inconsistent",
        ));
    }
    Ok(())
}

pub(in crate::engine) fn apply_durable(state: &mut State, record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ApplyContradiction {
        expected_relation_system_from,
        relation,
        claim_expectations,
        claim_transitions,
    } = &record.operation
    else {
        return Ok(());
    };
    validate_durable_envelope(record)?;
    let previous = state.knowledge.contradictions.get(&relation.id).cloned();
    validate_relation_predecessor(previous.as_ref(), *expected_relation_system_from, relation)?;
    let claims = endpoint_claims(state, &record.tenant_id, claim_expectations, true)?;
    validate_claim_pair(claims[0], claims[1], true)?;
    validate_evidence_links(state, &record.tenant_id, relation, &claims, true)?;
    let expected = expected_transitions(state, relation, &claims, previous.as_ref())?;
    if &expected != claim_transitions {
        return Err(corrupt_message(
            "contradiction durable Claim transition plan is inconsistent",
        ));
    }
    let previous_ordinal = validate_relation_history(state, previous.as_ref(), relation)?;
    state
        .knowledge
        .contradiction_versions
        .try_reserve_exact(1)
        .map_err(|_| corrupt_message("contradiction history allocation failed"))?;
    claim_batch_transition::apply_explicit_durable(
        state,
        &record.tenant_id,
        record.commit_seq,
        claim_transitions,
        false,
    )?;
    if let Some(previous) = previous {
        let ordinal = previous_ordinal.expect("validated contradiction history predecessor");
        state.knowledge.contradiction_versions[ordinal].system_to = Some(record.commit_seq);
        if previous.status == ContradictionStatus::Open {
            remove_open_endpoint(state, &previous.left_claim_id, &previous.id);
            remove_open_endpoint(state, &previous.right_claim_id, &previous.id);
        }
    }
    if relation.status == ContradictionStatus::Open {
        insert_open_endpoint(state, &relation.left_claim_id, &relation.id);
        insert_open_endpoint(state, &relation.right_claim_id, &relation.id);
    }
    state
        .knowledge
        .append_contradiction_version(relation.as_ref().clone())?;
    state
        .knowledge
        .contradictions
        .insert(relation.id.clone(), relation.as_ref().clone());
    Ok(())
}

pub(in crate::engine) fn validate_open_contradiction_request(
    tenant: &str,
    idempotency_key: &str,
    request: &OpenContradictionRequest,
) -> Result<()> {
    validate_identity(tenant, idempotency_key)?;
    validation::validate_open_borrowed(request)
}

pub(in crate::engine) fn validate_resolve_contradiction_request(
    tenant: &str,
    relation_id: &str,
    idempotency_key: &str,
    request: &ResolveContradictionRequest,
) -> Result<()> {
    validate_identity(tenant, idempotency_key)?;
    if relation_id.trim().is_empty() || relation_id.len() > 128 {
        return Err(Error::InvalidInput(
            "contradiction relation ID is invalid".into(),
        ));
    }
    validation::validate_resolution_borrowed(request)
}

pub(in crate::engine) fn prepare_open_contradiction(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request: &OpenContradictionRequest,
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    validate_open_contradiction_request(tenant, idempotency_key, request)?;
    reject_committed_key(state, tenant, idempotency_key)?;
    let (claims, links) = validation::canonical_open_request(request)?;
    let endpoints = endpoint_claims(state, tenant, &claims, false)?;
    validate_claim_pair(endpoints[0], endpoints[1], false)?;
    let id = format::relation_id(tenant, &claims[0].claim_id, &claims[1].claim_id);
    let previous = state.knowledge.contradictions.get(&id);
    validate_open_predecessor(previous, request.expected_relation_system_from)?;
    let seq = next_sequence(state)?;
    let relation = ContradictionRelation {
        id,
        tenant_id: tenant.into(),
        left_claim_id: claims[0].claim_id.clone(),
        right_claim_id: claims[1].claim_id.clone(),
        status: ContradictionStatus::Open,
        evidence_links: links,
        reason_code: request.reason_code.clone(),
        reason: request.reason.clone(),
        created_commit_seq: previous.map_or(seq, |relation| relation.created_commit_seq),
        opened_commit_seq: seq,
        system_from: seq,
        system_to: None,
        resolution: None,
        resolved_commit_seq: None,
    };
    validation::validate_relation(&relation, false)?;
    validate_evidence_links(state, tenant, &relation, &endpoints, false)?;
    let transitions = expected_transitions(state, &relation, &endpoints, previous)?;
    contradiction_record(
        tenant,
        idempotency_key,
        request.actor.clone(),
        request.expected_relation_system_from,
        relation,
        claims,
        transitions,
        seq,
        admission,
    )
}

pub(in crate::engine) fn prepare_resolve_contradiction(
    state: &State,
    tenant: &str,
    relation_id: &str,
    idempotency_key: &str,
    request: &ResolveContradictionRequest,
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    validate_resolve_contradiction_request(tenant, relation_id, idempotency_key, request)?;
    reject_committed_key(state, tenant, idempotency_key)?;
    let claims = validation::canonical_resolution_request(request)?;
    let previous = state
        .knowledge
        .contradictions
        .get(relation_id)
        .filter(|relation| relation.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    if previous.status != ContradictionStatus::Open
        || previous.system_from != request.expected_relation_system_from
        || claims[0].claim_id != previous.left_claim_id
        || claims[1].claim_id != previous.right_claim_id
    {
        return Err(Error::Conflict(
            "contradiction relation or endpoint version changed".into(),
        ));
    }
    let endpoints = endpoint_claims(state, tenant, &claims, false)?;
    let seq = next_sequence(state)?;
    let mut relation = previous.clone();
    relation.status = ContradictionStatus::Resolved;
    relation.system_from = seq;
    relation.system_to = None;
    relation.resolution = Some(request.resolution.clone());
    relation.resolved_commit_seq = Some(seq);
    validation::validate_relation(&relation, false)?;
    let transitions = expected_transitions(state, &relation, &endpoints, Some(previous))?;
    contradiction_record(
        tenant,
        idempotency_key,
        request.resolution.resolver.id.clone(),
        Some(request.expected_relation_system_from),
        relation,
        claims,
        transitions,
        seq,
        admission,
    )
}

impl Database {
    pub fn open_contradiction(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OpenContradictionRequest,
    ) -> Result<ManagementResponse> {
        validate_open_contradiction_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let record = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let now = now_millis();
            let event = hook_rules::route_contradiction_outbox(
                &state,
                tenant,
                ContradictionStatus::Open,
                deadline,
                now,
            )?;
            let record = prepare_open_contradiction(
                &state,
                tenant,
                idempotency_key,
                request,
                hook_rules::ManagementEventAdmission {
                    committed_at: now,
                    event,
                },
            )?;
            hook_rules::validate_management_outbox_route(&state, &record)?;
            record
        };
        self.commit_contradiction(record)
    }

    pub fn resolve_contradiction(
        &self,
        tenant: &str,
        relation_id: &str,
        idempotency_key: &str,
        request: &ResolveContradictionRequest,
    ) -> Result<ManagementResponse> {
        validate_resolve_contradiction_request(tenant, relation_id, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let record = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let now = now_millis();
            let event = hook_rules::route_contradiction_outbox(
                &state,
                tenant,
                ContradictionStatus::Resolved,
                deadline,
                now,
            )?;
            let record = prepare_resolve_contradiction(
                &state,
                tenant,
                relation_id,
                idempotency_key,
                request,
                hook_rules::ManagementEventAdmission {
                    committed_at: now,
                    event,
                },
            )?;
            hook_rules::validate_management_outbox_route(&state, &record)?;
            record
        };
        self.commit_contradiction(record)
    }

    fn commit_contradiction(&self, record: ManagementRecord) -> Result<ManagementResponse> {
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let seq = record.commit_seq;
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let response = state
            .knowledge
            .management_idempotency
            .get(&(tenant, idempotency_key))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable contradiction response is absent after apply".into(),
            })?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }
}

#[allow(clippy::too_many_arguments)]
fn contradiction_record(
    tenant: &str,
    idempotency_key: &str,
    subject: String,
    expected_relation_system_from: Option<u64>,
    relation: ContradictionRelation,
    claim_expectations: [ContradictionClaimRef; 2],
    claim_transitions: Vec<ContradictionClaimTransition>,
    seq: u64,
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    let hook_rules::ManagementEventAdmission {
        committed_at,
        event,
    } = admission;
    let (action, event_type, outcome) = match relation.status {
        ContradictionStatus::Open => (
            "contradiction.open",
            "contradiction.opened",
            relation.reason_code.clone(),
        ),
        ContradictionStatus::Resolved => {
            let resolution = relation
                .resolution
                .as_ref()
                .ok_or_else(|| Error::InvalidInput("resolution is required".into()))?;
            (
                "contradiction.resolve",
                "contradiction.resolved",
                resolution.reason_code.clone(),
            )
        }
    };
    let object_ids = vec![
        relation.id.clone(),
        relation.left_claim_id.clone(),
        relation.right_claim_id.clone(),
    ];
    let aggregate_id = relation.id.clone();
    Ok(ManagementRecord {
        format_version: if event.is_some() { 4 } else { 1 },
        commit_seq: seq,
        committed_at,
        tenant_id: tenant.into(),
        idempotency_key: idempotency_key.into(),
        operation: ManagementOperation::ApplyContradiction {
            expected_relation_system_from,
            relation: Box::new(relation),
            claim_expectations,
            claim_transitions,
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.into(),
            action: action.into(),
            subject,
            object_ids,
            outcome,
            timestamp: committed_at,
            commit_seq: seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.into(),
            event_type: event_type.into(),
            aggregate_id,
            commit_seq: seq,
            created_at: committed_at,
            hook: event,
        },
    })
}

fn endpoint_claims<'a>(
    state: &'a State,
    tenant: &str,
    expectations: &[ContradictionClaimRef; 2],
    durable: bool,
) -> Result<[&'a Claim; 2]> {
    let get = |expectation: &ContradictionClaimRef| {
        let claim = state
            .knowledge
            .claims
            .get(&expectation.claim_id)
            .filter(|claim| claim.tenant_id == tenant)
            .ok_or_else(|| endpoint_error(durable, "contradiction endpoint Claim is missing"))?;
        if claim.system_from != expectation.expected_system_from || claim.system_to.is_some() {
            return Err(endpoint_error(
                durable,
                "contradiction endpoint Claim version changed",
            ));
        }
        Ok(claim)
    };
    Ok([get(&expectations[0])?, get(&expectations[1])?])
}

fn validate_claim_pair(left: &Claim, right: &Claim, durable: bool) -> Result<()> {
    let valid = left.id < right.id
        && left.tenant_id == right.tenant_id
        && left.subject == right.subject
        && left.predicate == right.predicate
        && left.object != right.object
        && validation::intervals_overlap(left, right)
        && [left.status, right.status]
            .into_iter()
            .all(|status| matches!(status, ClaimStatus::Verified | ClaimStatus::Contested));
    if valid {
        Ok(())
    } else {
        Err(endpoint_error(
            durable,
            "contradiction endpoints are not overlapping incompatible Claims",
        ))
    }
}

fn validate_evidence_links(
    state: &State,
    tenant: &str,
    relation: &ContradictionRelation,
    claims: &[&Claim; 2],
    durable: bool,
) -> Result<()> {
    for link in &relation.evidence_links {
        let target = if link.claim_id == claims[0].id {
            claims[0]
        } else {
            claims[1]
        };
        let peer = if link.claim_id == claims[0].id {
            claims[1]
        } else {
            claims[0]
        };
        let owner = match link.polarity {
            ContradictionEvidencePolarity::Support => target,
            ContradictionEvidencePolarity::Refute => peer,
        };
        let evidence = state
            .knowledge
            .evidence
            .get(&link.evidence_id)
            .filter(|evidence| evidence.tenant_id == tenant);
        if evidence.is_none() || !owner.evidence_ids.contains(&link.evidence_id) {
            return Err(endpoint_error(
                durable,
                "contradiction Evidence link ownership is invalid",
            ));
        }
    }
    Ok(())
}

fn expected_transitions(
    state: &State,
    relation: &ContradictionRelation,
    claims: &[&Claim; 2],
    previous: Option<&ContradictionRelation>,
) -> Result<Vec<ContradictionClaimTransition>> {
    let mut transitions = Vec::new();
    match relation.status {
        ContradictionStatus::Open => {
            for claim in claims {
                if claim.status == ClaimStatus::Verified {
                    transitions.push(transition(claim, ClaimStatus::Contested));
                }
            }
        }
        ContradictionStatus::Resolved => {
            let previous = previous
                .ok_or_else(|| corrupt_message("resolved contradiction has no open predecessor"))?;
            let resolution = relation
                .resolution
                .as_ref()
                .ok_or_else(|| corrupt_message("resolved contradiction has no resolution"))?;
            for claim in claims {
                if has_other_open_relation(state, &claim.id, &previous.id) {
                    continue;
                }
                let target = match resolution.kind {
                    ContradictionResolutionKind::DominantClaim => {
                        if resolution.dominant_claim_id.as_deref() == Some(claim.id.as_str()) {
                            ClaimStatus::Verified
                        } else {
                            ClaimStatus::Rejected
                        }
                    }
                    ContradictionResolutionKind::ContextDependent
                    | ContradictionResolutionKind::FalsePositive => ClaimStatus::Verified,
                };
                if claim.status != target {
                    transitions.push(transition(claim, target));
                }
            }
        }
    }
    transitions.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    Ok(transitions)
}

fn transition(claim: &Claim, new_status: ClaimStatus) -> ContradictionClaimTransition {
    ContradictionClaimTransition {
        claim_id: claim.id.clone(),
        expected_system_from: claim.system_from,
        new_status,
        superseded_by: None,
    }
}

fn has_other_open_relation(state: &State, claim_id: &str, current_relation_id: &str) -> bool {
    state
        .knowledge
        .open_contradictions_by_claim
        .get(claim_id)
        .is_some_and(|relations| {
            relations
                .iter()
                .any(|relation_id| relation_id != current_relation_id)
        })
}

pub(in crate::engine) fn validate_relation_predecessor(
    previous: Option<&ContradictionRelation>,
    expected: Option<u64>,
    next: &ContradictionRelation,
) -> Result<()> {
    match (previous, expected, next.status) {
        (None, None, ContradictionStatus::Open) => Ok(()),
        (Some(previous), Some(expected), ContradictionStatus::Open)
            if previous.status == ContradictionStatus::Resolved
                && previous.system_from == expected
                && next.created_commit_seq == previous.created_commit_seq =>
        {
            Ok(())
        }
        (Some(previous), Some(expected), ContradictionStatus::Resolved)
            if previous.status == ContradictionStatus::Open
                && previous.system_from == expected
                && next.created_commit_seq == previous.created_commit_seq
                && next.opened_commit_seq == previous.opened_commit_seq
                && next.evidence_links == previous.evidence_links
                && next.reason_code == previous.reason_code
                && next.reason == previous.reason =>
        {
            Ok(())
        }
        _ => Err(corrupt_message(
            "contradiction relation predecessor or lifecycle is inconsistent",
        )),
    }
}

fn validate_open_predecessor(
    previous: Option<&ContradictionRelation>,
    expected: Option<u64>,
) -> Result<()> {
    match (previous, expected) {
        (None, None) => Ok(()),
        (Some(previous), Some(expected))
            if previous.status == ContradictionStatus::Resolved
                && previous.system_from == expected =>
        {
            Ok(())
        }
        _ => Err(Error::Conflict(
            "contradiction relation exists or reopen expectation changed".into(),
        )),
    }
}

fn validate_relation_history(
    state: &State,
    previous: Option<&ContradictionRelation>,
    next: &ContradictionRelation,
) -> Result<Option<usize>> {
    state.knowledge.open_contradiction_ordinal(
        &next.tenant_id,
        &next.id,
        previous.map(|version| version.system_from),
    )
}

fn insert_open_endpoint(state: &mut State, claim_id: &str, relation_id: &str) {
    state
        .knowledge
        .open_contradictions_by_claim
        .entry(claim_id.into())
        .or_default()
        .insert(relation_id.into());
}

fn remove_open_endpoint(state: &mut State, claim_id: &str, relation_id: &str) {
    if let Some(relations) = state
        .knowledge
        .open_contradictions_by_claim
        .get_mut(claim_id)
    {
        relations.remove(relation_id);
        if relations.is_empty() {
            state
                .knowledge
                .open_contradictions_by_claim
                .remove(claim_id);
        }
    }
}

fn validate_identity(tenant: &str, idempotency_key: &str) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.is_empty() || idempotency_key.len() > 512 {
        Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ))
    } else {
        Ok(())
    }
}

fn next_sequence(state: &State) -> Result<u64> {
    state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))
}

fn reject_committed_key(state: &State, tenant: &str, idempotency_key: &str) -> Result<()> {
    if state
        .knowledge
        .management_idempotency
        .contains_key(&(tenant.into(), idempotency_key.into()))
    {
        Err(Error::Conflict(
            "committed contradiction must use the replay path".into(),
        ))
    } else {
        Ok(())
    }
}

fn endpoint_error(durable: bool, message: &str) -> Error {
    if durable {
        corrupt_message(message)
    } else {
        Error::Conflict(message.into())
    }
}

#[cfg(test)]
mod ownership_tests;
