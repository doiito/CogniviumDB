use super::*;

pub(super) const MAX_BATCH_TRANSITIONS: usize = 64;
const MAX_CLAIM_ID_BYTES: usize = 4096;
const MAX_ACTOR_BYTES: usize = 1024;
const MAX_REASON_BYTES: usize = 4096;

#[derive(Debug)]
struct PlannedTransition {
    claim_id: String,
    history_index: usize,
    next: Claim,
    before_statistics: Option<StatisticsDocument>,
    after_statistics: Option<StatisticsDocument>,
}

pub(super) fn canonicalize_request(
    request: &ClaimBatchTransitionRequest,
) -> Result<Vec<ClaimBatchTransitionItem>> {
    validate_request_fields(request)?;
    let mut transitions = request.items.clone();
    transitions.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    validate_shape(&transitions, request.new_status, &request.reason, false)?;
    Ok(transitions)
}

fn validate_request_fields(request: &ClaimBatchTransitionRequest) -> Result<()> {
    if request.items.is_empty() || request.items.len() > MAX_BATCH_TRANSITIONS {
        return Err(Error::InvalidInput(format!(
            "claim batch must contain 1..{MAX_BATCH_TRANSITIONS} transitions"
        )));
    }
    if !matches!(
        request.new_status,
        ClaimStatus::Rejected | ClaimStatus::Expired
    ) {
        return Err(Error::InvalidInput(
            "claim batch target must be rejected or expired".into(),
        ));
    }
    if request.actor.trim().is_empty()
        || request.actor.len() > MAX_ACTOR_BYTES
        || request.reason.trim().is_empty()
        || request.reason.len() > MAX_REASON_BYTES
    {
        return Err(Error::InvalidInput(
            "actor and reason are required and exceed their allowed bounds".into(),
        ));
    }
    Ok(())
}

fn validate_borrowed_request(request: &ClaimBatchTransitionRequest) -> Result<()> {
    validate_request_fields(request)?;
    let mut ordered = [&request.items[0]; MAX_BATCH_TRANSITIONS];
    let ordered = &mut ordered[..request.items.len()];
    for (slot, item) in ordered.iter_mut().zip(&request.items) {
        *slot = item;
    }
    ordered.sort_unstable_by(|a, b| a.claim_id.cmp(&b.claim_id));
    validate_shape_iter(
        ordered.len(),
        ordered.iter().copied(),
        request.new_status,
        &request.reason,
        false,
    )
}

pub(super) fn validate_durable_shape(
    transitions: &[ClaimBatchTransitionItem],
    new_status: ClaimStatus,
    reason: &str,
) -> Result<()> {
    validate_shape(transitions, new_status, reason, true)
}

pub(super) fn validate_durable_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ClaimBatchTransition {
        transitions,
        new_status,
        reason,
    } = &record.operation
    else {
        return Ok(());
    };
    validate_durable_shape(transitions, *new_status, reason)?;
    let expected_ids = transitions
        .iter()
        .map(|item| item.claim_id.clone())
        .collect::<Vec<_>>();
    let expected_batch = batch_resource_id(&record.tenant_id, transitions, *new_status)
        .map_err(|error| corrupt_message(error.to_string()))?;
    if record.tenant_id.trim().is_empty()
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "claim.batch_transition"
        || record.audit.subject.trim().is_empty()
        || record.audit.subject.len() > MAX_ACTOR_BYTES
        || record.audit.object_ids != expected_ids
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "claim.batch_transitioned"
        || record.outbox.aggregate_id != expected_batch
    {
        return Err(corrupt_message(
            "claim batch durable audit/outbox envelope is inconsistent",
        ));
    }
    Ok(())
}

fn validate_shape(
    transitions: &[ClaimBatchTransitionItem],
    new_status: ClaimStatus,
    reason: &str,
    durable: bool,
) -> Result<()> {
    validate_shape_iter(
        transitions.len(),
        transitions.iter(),
        new_status,
        reason,
        durable,
    )
}

fn validate_shape_iter<'a>(
    count: usize,
    transitions: impl Iterator<Item = &'a ClaimBatchTransitionItem>,
    new_status: ClaimStatus,
    reason: &str,
    durable: bool,
) -> Result<()> {
    let mut previous: Option<&str> = None;
    let mut invalid = count == 0
        || count > MAX_BATCH_TRANSITIONS
        || !matches!(new_status, ClaimStatus::Rejected | ClaimStatus::Expired)
        || reason.trim().is_empty()
        || reason.len() > MAX_REASON_BYTES;
    if !invalid {
        for item in transitions {
            invalid |= item.claim_id.trim().is_empty()
                || item.claim_id.len() > MAX_CLAIM_ID_BYTES
                || item.expected_system_from == 0
                || previous.is_some_and(|id| id >= item.claim_id.as_str());
            previous = Some(item.claim_id.as_str());
            if invalid {
                break;
            }
        }
    }
    if !invalid {
        return Ok(());
    }
    let message = "claim batch shape, order, target or bounds are invalid";
    if durable {
        Err(corrupt_message(message))
    } else {
        Err(Error::InvalidInput(message.into()))
    }
}

pub(super) fn validate_online_targets(
    state: &State,
    tenant: &str,
    transitions: &[ClaimBatchTransitionItem],
    new_status: ClaimStatus,
    maximum_retention_mutations: usize,
) -> Result<()> {
    let mut evidence_edges = 0_usize;
    for item in transitions {
        let claim = state
            .knowledge
            .claims
            .get(&item.claim_id)
            .filter(|claim| claim.tenant_id == tenant)
            .ok_or(Error::NotFound)?;
        if claim.system_from != item.expected_system_from {
            return Err(Error::Conflict(
                "claim changed after the batch transition was prepared".into(),
            ));
        }
        if claim.system_to.is_some()
            || matches!(
                claim.status,
                ClaimStatus::Rejected | ClaimStatus::Superseded | ClaimStatus::Expired
            )
        {
            return Err(Error::Conflict("claim is already terminal".into()));
        }
        contradiction::ensure_claim_transition_is_unblocked(state, &item.claim_id, new_status)?;
        claim_lifecycle::validate_transition(claim.status, new_status, None).map_err(
            |violation| {
                let message = violation.message(claim.status, new_status);
                if violation == claim_lifecycle::TransitionViolation::IllegalEdge {
                    Error::Conflict(message)
                } else {
                    Error::InvalidInput(message)
                }
            },
        )?;
        evidence_edges = evidence_edges
            .checked_add(claim.evidence_ids.len())
            .ok_or_else(|| Error::Backpressure {
                code: "CLAIM_BATCH_RETENTION_LIMIT".into(),
                message: "claim batch retention expansion overflows".into(),
            })?;
        if evidence_edges > maximum_retention_mutations {
            return Err(Error::Backpressure {
                code: "CLAIM_BATCH_RETENTION_LIMIT".into(),
                message: "claim batch exceeds the per-commit retention mutation limit".into(),
            });
        }
    }
    Ok(())
}

pub(super) fn batch_resource_id(
    tenant: &str,
    transitions: &[ClaimBatchTransitionItem],
    new_status: ClaimStatus,
) -> Result<String> {
    let canonical = serde_json::to_vec(&(tenant, transitions, new_status))?;
    Ok(format!("claim-batch:{}", Digest::blake3(&canonical).value))
}

fn validate_storage_rows(transitions: usize, maximum_rows: usize) -> Result<()> {
    let required = transitions
        // Closure, object and fixed identity per Claim; durable record and
        // the two independent coverage rows are transaction-wide.
        .checked_mul(3)
        .and_then(|rows| rows.checked_add(3))
        .ok_or_else(|| Error::Backpressure {
            code: "CLAIM_BATCH_STORAGE_LIMIT".into(),
            message: "claim batch storage row count overflows".into(),
        })?;
    if required > maximum_rows {
        return Err(Error::Backpressure {
            code: "CLAIM_BATCH_STORAGE_LIMIT".into(),
            message: "claim batch exceeds the atomic storage row limit".into(),
        });
    }
    Ok(())
}

pub(super) fn apply_durable(
    state: &mut State,
    tenant: &str,
    commit_seq: u64,
    transitions: &[ClaimBatchTransitionItem],
    new_status: ClaimStatus,
    reason: &str,
) -> Result<()> {
    validate_durable_shape(transitions, new_status, reason)?;
    let explicit = transitions
        .iter()
        .map(|item| ContradictionClaimTransition {
            claim_id: item.claim_id.clone(),
            expected_system_from: item.expected_system_from,
            new_status,
            superseded_by: None,
        })
        .collect::<Vec<_>>();
    apply_explicit_durable(state, tenant, commit_seq, &explicit, true)
}

pub(super) fn apply_explicit_durable(
    state: &mut State,
    tenant: &str,
    commit_seq: u64,
    transitions: &[ContradictionClaimTransition],
    enforce_open_relation_guard: bool,
) -> Result<()> {
    let mut planned = Vec::new();
    planned
        .try_reserve_exact(transitions.len())
        .map_err(|_| corrupt_message("claim batch plan allocation failed"))?;
    let mut statistics = state.catalog.statistics.clone();
    for item in transitions {
        let current = state
            .knowledge
            .claims
            .get(&item.claim_id)
            .filter(|claim| claim.tenant_id == tenant)
            .cloned()
            .ok_or_else(|| {
                corrupt_message(format!(
                    "batch transition target {} does not exist",
                    item.claim_id
                ))
            })?;
        if current.system_from != item.expected_system_from || current.system_to.is_some() {
            return Err(corrupt_message(format!(
                "batch transition target {} version mismatch",
                item.claim_id
            )));
        }
        if enforce_open_relation_guard {
            contradiction::ensure_claim_transition_is_unblocked(
                state,
                &item.claim_id,
                item.new_status,
            )
            .map_err(|error| corrupt_message(error.to_string()))?;
        }
        claim_lifecycle::validate_transition(
            current.status,
            item.new_status,
            item.superseded_by.as_deref(),
        )
        .map_err(|violation| corrupt_message(violation.message(current.status, item.new_status)))?;
        let history_index = state.knowledge.open_claim_ordinal(
            tenant,
            &item.claim_id,
            item.expected_system_from,
        )?;
        let before_statistics = claim_statistics_document(&current);
        let mut next = current;
        next.status = item.new_status;
        next.system_from = commit_seq;
        next.system_to = None;
        next.superseded_by.clone_from(&item.superseded_by);
        let after_statistics = claim_statistics_document(&next);
        statistics
            .replace(
                tenant,
                StatisticsDomain::Claim,
                before_statistics.as_ref(),
                after_statistics.as_ref(),
            )
            .map_err(integration_corruption)?;
        planned.push(PlannedTransition {
            claim_id: item.claim_id.clone(),
            history_index,
            next,
            before_statistics,
            after_statistics,
        });
    }
    let mut advanced_statistics = statistics.clone();
    advanced_statistics
        .advance(commit_seq)
        .map_err(integration_corruption)?;
    state
        .knowledge
        .claim_versions
        .try_reserve_exact(planned.len())
        .map_err(|_| corrupt_message("claim batch history allocation failed"))?;
    for plan in &planned {
        state.knowledge.claim_versions[plan.history_index].system_to = Some(commit_seq);
    }
    for plan in planned {
        debug_assert_eq!(
            claim_statistics_document(
                state
                    .knowledge
                    .claims
                    .get(&plan.claim_id)
                    .expect("validated batch target")
            ),
            plan.before_statistics
        );
        debug_assert_eq!(claim_statistics_document(&plan.next), plan.after_statistics);
        state.knowledge.append_claim_version(plan.next.clone())?;
        state.knowledge.claims.insert(plan.claim_id, plan.next);
    }
    state.catalog.statistics = statistics;
    Ok(())
}

pub(in crate::engine) fn validate_claim_batch_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ClaimBatchTransitionRequest,
) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.is_empty() || idempotency_key.len() > 512 {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ));
    }
    validate_borrowed_request(request)
}

pub(in crate::engine) fn prepare_claim_batch_transition(
    config: &DatabaseConfig,
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request: &ClaimBatchTransitionRequest,
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    validate_claim_batch_request(tenant, idempotency_key, request)?;
    if state
        .knowledge
        .management_idempotency
        .contains_key(&(tenant.to_owned(), idempotency_key.to_owned()))
    {
        return Err(Error::Conflict(
            "committed claim batch transition must use the replay path".into(),
        ));
    }
    let transitions = canonicalize_request(request)?;
    validate_storage_rows(transitions.len(), config.storage.max_batch_rows)?;
    validate_online_targets(
        state,
        tenant,
        &transitions,
        request.new_status,
        config.retention_runtime.maximum_delta_mutations_per_commit,
    )?;
    let seq = state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
    let batch_id = batch_resource_id(tenant, &transitions, request.new_status)?;
    let hook_rules::ManagementEventAdmission {
        committed_at,
        event,
    } = admission;
    let audit = AuditEvent {
        id: resource_id(tenant, "audit"),
        tenant_id: tenant.to_owned(),
        action: "claim.batch_transition".into(),
        subject: request.actor.clone(),
        object_ids: transitions
            .iter()
            .map(|item| item.claim_id.clone())
            .collect(),
        outcome: format!("{:?}:{}", request.new_status, request.reason).to_lowercase(),
        timestamp: committed_at,
        commit_seq: seq,
        hook: None,
    };
    Ok(ManagementRecord {
        format_version: if event.is_some() { 3 } else { 1 },
        commit_seq: seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        operation: ManagementOperation::ClaimBatchTransition {
            transitions,
            new_status: request.new_status,
            reason: request.reason.clone(),
        },
        audit,
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.batch_transitioned".into(),
            aggregate_id: batch_id,
            commit_seq: seq,
            created_at: committed_at,
            hook: event,
        },
    })
}

impl Database {
    pub fn transition_claims_batch(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ClaimBatchTransitionRequest,
    ) -> Result<ManagementResponse> {
        validate_claim_batch_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let record = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let now = now_millis();
            let event =
                hook_rules::route_claim_batch_transition_outbox(&state, tenant, deadline, now)?;
            let record = prepare_claim_batch_transition(
                &self.config,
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
        let seq = record.commit_seq;
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared_storage = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared_storage, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let response = state
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable claim batch response is absent after apply".into(),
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

#[cfg(test)]
mod borrowed_validation_tests;
