use std::ops::Bound::{Excluded, Included, Unbounded};

use super::*;

/// Authentication material captured before the feedback body is accepted.
///
/// The HTTP layer constructs this value from an authorized principal. Keeping
/// it separate from `MemoryFeedbackWriteRequest` prevents a request body from
/// asserting its own subject, policy generation, or review authority.
#[derive(Debug, Clone)]
pub struct MemoryFeedbackPrincipal {
    actor_subject: String,
    authority: MemoryFeedbackAuthority,
    policy_generation: u64,
    security_context_digest: Digest,
}

impl MemoryFeedbackPrincipal {
    pub fn authenticated(
        actor_subject: &str,
        policy_generation: u64,
        security_context_digest: [u8; 32],
    ) -> Result<Self> {
        Self::new(
            actor_subject,
            MemoryFeedbackAuthority::Authenticated,
            policy_generation,
            security_context_digest,
        )
    }

    pub fn reviewed(
        actor_subject: &str,
        policy_generation: u64,
        security_context_digest: [u8; 32],
    ) -> Result<Self> {
        Self::new(
            actor_subject,
            MemoryFeedbackAuthority::Reviewed,
            policy_generation,
            security_context_digest,
        )
    }

    fn new(
        actor_subject: &str,
        authority: MemoryFeedbackAuthority,
        policy_generation: u64,
        security_context_digest: [u8; 32],
    ) -> Result<Self> {
        validate_actor_subject(actor_subject)?;
        Ok(Self {
            actor_subject: actor_subject.to_owned(),
            authority,
            policy_generation,
            security_context_digest: Digest::from_blake3_bytes(security_context_digest),
        })
    }

    pub(super) const fn authority(&self) -> MemoryFeedbackAuthority {
        self.authority
    }

    pub(super) fn actor_subject(&self) -> &str {
        &self.actor_subject
    }
}

impl Database {
    pub fn record_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryFeedbackWriteRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        validate_actor_subject(&principal.actor_subject)?;

        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        validate_feedback_references(&state, tenant, request)?;
        let actor_key = (
            tenant.to_owned(),
            request.target.clone(),
            principal.actor_subject.clone(),
        );
        if state
            .resource
            .memory_feedback_by_actor
            .contains_key(&actor_key)
        {
            return Err(Error::Conflict(
                "feedback actor already recorded a signal for this target".into(),
            ));
        }
        if feedback_count(&state, tenant, &request.target) >= MAX_MEMORY_FEEDBACK_PER_TARGET {
            return Err(Error::Backpressure {
                code: "MEMORY_FEEDBACK_TARGET_LIMIT".into(),
                message: "feedback target reached its durable record limit".into(),
            });
        }
        let seq = next_sequence(&state)?;
        drop(state);

        let id = resource_id(tenant, "memory-feedback");
        let feedback = MemoryFeedbackRecord {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            target: request.target.clone(),
            actor_kind: request.actor_kind,
            actor_subject: principal.actor_subject.clone(),
            authority: principal.authority,
            policy_generation: principal.policy_generation,
            security_context_digest: principal.security_context_digest.clone(),
            signal: request.signal,
            reason: request.reason.clone(),
            evidence_ids: request.evidence_ids.clone(),
            execution_receipt_id: request.execution_receipt_id.clone(),
            commit_seq: seq,
        };
        self.commit_integration_as(
            tenant,
            idempotency_key,
            IntegrationOperation::RecordMemoryFeedback { feedback },
            "memory.feedback.record",
            "memory.feedback.recorded",
            &id,
            1,
            &principal.actor_subject,
        )
    }

    pub fn memory_feedback(&self, tenant: &str, id: &str) -> Result<MemoryFeedbackRecord> {
        self.state
            .read()
            .map_err(lock_error)?
            .resource
            .memory_feedback
            .get(id)
            .filter(|feedback| feedback.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn search_memory_feedback(
        &self,
        tenant: &str,
        request: &MemoryFeedbackSearchRequest,
    ) -> Result<MemoryFeedbackSearchResponse> {
        request.validate().map_err(resource_error)?;
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let start = (
            tenant.to_owned(),
            request.target.clone(),
            request.after.as_ref().map_or(0, |cursor| cursor.commit_seq),
            request
                .after
                .as_ref()
                .map_or_else(String::new, |cursor| cursor.feedback_id.clone()),
        );
        let state = self.state.read().map_err(lock_error)?;
        let range = if request.after.is_some() {
            state
                .resource
                .memory_feedback_by_target
                .range((Excluded(start), Unbounded))
        } else {
            state
                .resource
                .memory_feedback_by_target
                .range((Included(start), Unbounded))
        };
        let mut records = Vec::with_capacity(request.limit.saturating_add(1));
        for ((entry_tenant, entry_target, _, _), feedback_id) in range {
            if entry_tenant != tenant || entry_target != &request.target {
                break;
            }
            if started.elapsed() >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            let feedback = state
                .resource
                .memory_feedback
                .get(feedback_id)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "memory feedback target index references a missing record".into(),
                })?;
            records.push(feedback.clone());
            if records.len() > request.limit {
                break;
            }
        }
        let has_more = records.len() > request.limit;
        if has_more {
            records.pop();
        }
        let next_after = has_more.then(|| {
            let last = records
                .last()
                .expect("a positive feedback page limit retains one record");
            MemoryFeedbackCursor {
                commit_seq: last.commit_seq,
                feedback_id: last.id.clone(),
            }
        });
        Ok(MemoryFeedbackSearchResponse {
            records,
            next_after,
        })
    }
}

pub(super) fn validate_feedback_transition(
    state: &State,
    tenant: &str,
    seq: u64,
    feedback: &MemoryFeedbackRecord,
) -> Result<()> {
    validate_owned(tenant, &feedback.tenant_id, &feedback.id)?;
    if feedback.commit_seq != seq
        || feedback.id.trim().is_empty()
        || feedback.id.len() > MAX_IDENTIFIER_BYTES
    {
        return Err(corrupt_message(
            "memory feedback identity or sequence is invalid",
        ));
    }
    validate_actor_subject(&feedback.actor_subject).map_err(as_corruption)?;
    validate_security_digest(&feedback.security_context_digest)?;
    let request = MemoryFeedbackWriteRequest {
        target: feedback.target.clone(),
        actor_kind: feedback.actor_kind,
        signal: feedback.signal,
        reason: feedback.reason.clone(),
        evidence_ids: feedback.evidence_ids.clone(),
        execution_receipt_id: feedback.execution_receipt_id.clone(),
    };
    request.validate().map_err(integration_corruption)?;
    validate_feedback_references(state, tenant, &request).map_err(as_corruption)?;
    let actor_key = (
        tenant.to_owned(),
        feedback.target.clone(),
        feedback.actor_subject.clone(),
    );
    let target_key = (
        tenant.to_owned(),
        feedback.target.clone(),
        feedback.commit_seq,
        feedback.id.clone(),
    );
    if state.resource.memory_feedback.contains_key(&feedback.id)
        || state
            .resource
            .memory_feedback_by_actor
            .contains_key(&actor_key)
        || state
            .resource
            .memory_feedback_by_target
            .contains_key(&target_key)
    {
        return Err(corrupt_message(
            "duplicate memory feedback identity or actor",
        ));
    }
    if feedback_count(state, tenant, &feedback.target) >= MAX_MEMORY_FEEDBACK_PER_TARGET {
        return Err(corrupt_message("memory feedback target limit exceeded"));
    }
    Ok(())
}

pub(super) fn apply_feedback_transition(
    state: &mut State,
    feedback: &MemoryFeedbackRecord,
) -> Result<()> {
    let target_key = (
        feedback.tenant_id.clone(),
        feedback.target.clone(),
        feedback.commit_seq,
        feedback.id.clone(),
    );
    let actor_key = (
        feedback.tenant_id.clone(),
        feedback.target.clone(),
        feedback.actor_subject.clone(),
    );
    if state.resource.memory_feedback.contains_key(&feedback.id)
        || state
            .resource
            .memory_feedback_by_target
            .contains_key(&target_key)
        || state
            .resource
            .memory_feedback_by_actor
            .contains_key(&actor_key)
    {
        return Err(corrupt_message(
            "memory feedback projection contains a duplicate",
        ));
    }
    state
        .resource
        .memory_feedback_by_target
        .insert(target_key, feedback.id.clone());
    state
        .resource
        .memory_feedback_by_actor
        .insert(actor_key, feedback.id.clone());
    state
        .resource
        .memory_feedback
        .insert(feedback.id.clone(), feedback.clone());
    Ok(())
}

pub(super) fn visit_feedback_for_memory<'a>(
    state: &'a State,
    tenant: &str,
    source: &MemoryVersionRef,
    mut visitor: impl FnMut(&'a MemoryFeedbackRecord) -> Result<()>,
) -> Result<usize> {
    let target = MemoryFeedbackTarget::Memory {
        memory_id: source.memory_id.clone(),
        version: source.version,
    };
    let start = (tenant.to_owned(), target.clone(), 0, String::new());
    let mut records = 0usize;
    for ((entry_tenant, entry_target, _, _), feedback_id) in state
        .resource
        .memory_feedback_by_target
        .range((Included(start), Unbounded))
    {
        if entry_tenant != tenant || entry_target != &target {
            break;
        }
        let feedback = state
            .resource
            .memory_feedback
            .get(feedback_id)
            .ok_or_else(|| corrupt_message("memory feedback index references a missing record"))?;
        visitor(feedback)?;
        records = records.checked_add(1).ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "memory feedback index count overflow".into(),
        })?;
    }
    Ok(records)
}

fn validate_feedback_references(
    state: &State,
    tenant: &str,
    request: &MemoryFeedbackWriteRequest,
) -> Result<()> {
    validate_feedback_target(state, tenant, &request.target)?;
    for evidence_id in &request.evidence_ids {
        if state
            .knowledge
            .evidence
            .get(evidence_id)
            .is_none_or(|evidence| evidence.tenant_id != tenant)
        {
            return Err(Error::InvalidInput(
                "feedback evidence reference does not exist in tenant".into(),
            ));
        }
    }
    if let Some(receipt_id) = &request.execution_receipt_id {
        let receipt = state
            .resource
            .receipts
            .get(receipt_id)
            .filter(|receipt| receipt.tenant_id == tenant)
            .ok_or_else(|| {
                Error::InvalidInput("feedback execution receipt does not exist in tenant".into())
            })?;
        match request.signal {
            MemoryFeedbackSignal::TaskSucceeded if receipt.status != "succeeded" => {
                return Err(Error::InvalidInput(
                    "task_succeeded feedback requires a succeeded receipt".into(),
                ));
            }
            MemoryFeedbackSignal::TaskFailed if receipt.status != "failed" => {
                return Err(Error::InvalidInput(
                    "task_failed feedback requires a failed receipt".into(),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn validate_feedback_target(
    state: &State,
    tenant: &str,
    target: &MemoryFeedbackTarget,
) -> Result<()> {
    let exists = match target {
        MemoryFeedbackTarget::Memory { memory_id, version } => {
            state.resource.memory_versions.iter().any(|memory| {
                memory.id == *memory_id
                    && memory.tenant_id == tenant
                    && memory.version == *version
                    && !memory.deleted
            })
        }
        MemoryFeedbackTarget::Claim {
            claim_id,
            system_from,
        } => state.knowledge.claim_versions.iter().any(|claim| {
            claim.id == *claim_id && claim.tenant_id == tenant && claim.system_from == *system_from
        }),
        MemoryFeedbackTarget::Evidence {
            evidence_id,
            commit_seq,
        } => state
            .knowledge
            .evidence
            .get(evidence_id)
            .is_some_and(|evidence| {
                evidence.tenant_id == tenant && evidence.commit_seq == *commit_seq
            }),
        MemoryFeedbackTarget::QueryAnswer { snapshot_seq, .. } => *snapshot_seq <= state.commit_seq,
    };
    if exists { Ok(()) } else { Err(Error::NotFound) }
}

fn feedback_count(state: &State, tenant: &str, target: &MemoryFeedbackTarget) -> usize {
    let start = (tenant.to_owned(), target.clone(), 0, String::new());
    state
        .resource
        .memory_feedback_by_target
        .range((Included(start), Unbounded))
        .take_while(|((entry_tenant, entry_target, _, _), _)| {
            entry_tenant == tenant && entry_target == target
        })
        .take(MAX_MEMORY_FEEDBACK_PER_TARGET)
        .count()
}

fn validate_actor_subject(subject: &str) -> Result<()> {
    if subject.is_empty()
        || subject.len() > 512
        || subject.trim() != subject
        || subject.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(Error::InvalidInput(
            "feedback actor subject must contain 1..=512 canonical bytes".into(),
        ));
    }
    Ok(())
}

fn validate_security_digest(digest: &Digest) -> Result<()> {
    let valid = digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if valid {
        Ok(())
    } else {
        Err(corrupt_message(
            "memory feedback security context digest is invalid",
        ))
    }
}
