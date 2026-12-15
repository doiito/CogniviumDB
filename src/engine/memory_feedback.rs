use std::ops::Bound::{Excluded, Included, Unbounded};
use std::{mem::size_of, time::Instant};

use cognivium_common::{MemoryReservation, SharedMemoryBudget, StableError};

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

    pub(super) const fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    pub(super) fn security_context_digest(&self) -> &Digest {
        &self.security_context_digest
    }
}

const FEEDBACK_ALLOCATION_OVERHEAD_BYTES: usize = 64;
const FEEDBACK_CONTAINER_SLOT_MULTIPLIER: usize = 2;
const MAX_FEEDBACK_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const FEEDBACK_PLAN_FIXED_BYTES: usize = 8 * 1024;

/// A feedback mutation whose business identity and references were planned at
/// one immutable State head. The optional owner is present for the encrypted
/// profile and lives through durable admission and commit.
pub(super) struct PlannedMemoryFeedback {
    feedback: MemoryFeedbackRecord,
    id: String,
    audit_subject: String,
    planning_memory: Option<MemoryReservation>,
}

impl PlannedMemoryFeedback {
    fn into_plain_parts(
        self,
    ) -> (
        MemoryFeedbackRecord,
        String,
        String,
        Option<MemoryReservation>,
    ) {
        (
            self.feedback,
            self.id,
            self.audit_subject,
            self.planning_memory,
        )
    }

    pub(super) fn into_integration_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        committed_at: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> (IntegrationRecord, Option<MemoryReservation>) {
        let record = feedback_integration_record(
            tenant,
            idempotency_key,
            self.feedback,
            self.id,
            self.audit_subject,
            committed_at,
            event,
        );
        (record, self.planning_memory)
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
        let deadline = Deadline::after(Duration::from_secs(30));

        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        if let Some(response) = feedback_replay(&state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let seq = next_sequence(&state)?;
        let plan = plan_memory_feedback(&state, tenant, request, principal, seq, None)?;
        drop(state);
        let (feedback, id, audit_subject, _planning_memory) = plan.into_plain_parts();
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            IntegrationOperation::RecordMemoryFeedback { feedback },
            "memory.feedback.record",
            "memory.feedback.recorded",
            &id,
            1,
            &audit_subject,
            None,
            Some(deadline),
        )
        .map(|(response, _)| response)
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
        validate_feedback_cursor(&state, tenant, request)?;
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

pub(super) fn plan_memory_feedback(
    state: &State,
    tenant: &str,
    request: &MemoryFeedbackWriteRequest,
    principal: &MemoryFeedbackPrincipal,
    commit_seq: u64,
    memory: Option<&SharedMemoryBudget>,
) -> Result<PlannedMemoryFeedback> {
    request.validate().map_err(resource_error)?;
    validate_actor_subject(&principal.actor_subject)?;
    let planning_memory = memory
        .map(|memory| {
            let bytes = feedback_plan_upper_bytes(tenant, request, principal)?;
            memory.reserve(bytes).map_err(feedback_memory_error)
        })
        .transpose()?;
    validate_feedback_references(state, tenant, request)?;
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
    if feedback_count(state, tenant, &request.target) >= MAX_MEMORY_FEEDBACK_PER_TARGET {
        return Err(Error::Backpressure {
            code: "MEMORY_FEEDBACK_TARGET_LIMIT".into(),
            message: "feedback target reached its durable record limit".into(),
        });
    }
    let id = resource_id(tenant, "memory-feedback");
    let audit_subject = principal.actor_subject.clone();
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
        commit_seq,
    };
    Ok(PlannedMemoryFeedback {
        feedback,
        id,
        audit_subject,
        planning_memory,
    })
}

pub(super) fn feedback_replay(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagedWriteResponse>> {
    let Some(response) = state
        .resource
        .integration_idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
    else {
        return Ok(None);
    };
    if state
        .resource
        .memory_feedback
        .get(&response.id)
        .is_none_or(|feedback| {
            feedback.tenant_id != tenant || feedback.commit_seq != response.commit_seq
        })
    {
        return Err(Error::Conflict(
            "idempotency key belongs to another integration operation".into(),
        ));
    }
    let mut response = response.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

fn feedback_integration_record(
    tenant: &str,
    idempotency_key: &str,
    feedback: MemoryFeedbackRecord,
    id: String,
    audit_subject: String,
    committed_at: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> IntegrationRecord {
    let commit_seq = feedback.commit_seq;
    IntegrationRecord {
        decoded_memory: None,
        format_version: if event.is_some() { 10 } else { 1 },
        commit_seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: None,
        hook_stamp: None,
        operation: IntegrationOperation::RecordMemoryFeedback { feedback },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "memory.feedback.record".into(),
            subject: audit_subject,
            object_ids: vec![id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "memory.feedback.recorded".into(),
            aggregate_id: id,
            commit_seq,
            created_at: committed_at,
            hook: event,
        }),
    }
}

pub(super) fn validate_feedback_envelope(record: &IntegrationRecord) -> Result<()> {
    super::resources::validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let IntegrationOperation::RecordMemoryFeedback { feedback } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted Memory feedback transaction requires a feedback record".into(),
        ));
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "encrypted Memory feedback transaction requires its business outbox".into(),
        ));
    };
    let hook_format_valid = record.hook_stamp.is_none()
        && record.audit.hook.is_none()
        && matches!(
            (record.format_version, outbox.hook.as_ref()),
            (1, None) | (10, Some(_))
        );
    if !hook_format_valid
        || record.request_digest.is_some()
        || feedback.tenant_id != record.tenant_id
        || feedback.commit_seq != record.commit_seq
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "memory.feedback.record"
        || record.audit.subject != feedback.actor_subject
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&feedback.id)
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "memory.feedback.recorded"
        || outbox.aggregate_id != feedback.id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "encrypted Memory feedback transaction envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

pub(super) fn governed_memory_feedback(
    state: &State,
    tenant: &str,
    id: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryFeedbackRecord> {
    let feedback = state
        .resource
        .memory_feedback
        .get(id)
        .filter(|feedback| feedback.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    let owner = reserve_feedback_response(memory, feedback_record_upper_bytes(feedback)?)?;
    Ok(EncryptedMemoryFeedbackRecord::new(feedback.clone(), owner))
}

pub(super) fn governed_search_memory_feedback(
    state: &State,
    tenant: &str,
    request: &MemoryFeedbackSearchRequest,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryFeedbackSearchResponse> {
    request.validate().map_err(resource_error)?;
    validate_feedback_cursor(state, tenant, request)?;
    let started = Instant::now();
    let deadline = Duration::from_millis(request.deadline_ms);
    let mut count = 0_usize;
    let mut row_bytes = 0_usize;
    let has_more = visit_feedback_page(state, tenant, request, started, deadline, |feedback| {
        count = feedback_checked_add(count, 1)?;
        row_bytes = feedback_checked_add(row_bytes, feedback_record_upper_bytes(feedback)?)?;
        Ok(())
    })?;
    let container_bytes = feedback_allocation_bytes(
        count
            .checked_mul(size_of::<MemoryFeedbackRecord>())
            .and_then(|bytes| bytes.checked_mul(FEEDBACK_CONTAINER_SLOT_MULTIPLIER))
            .ok_or_else(feedback_size_error)?,
    )?;
    let cursor_bytes = if has_more {
        feedback_allocation_bytes(size_of::<MemoryFeedbackCursor>() + MAX_IDENTIFIER_BYTES)?
    } else {
        0
    };
    let response_bytes = feedback_checked_add(
        feedback_checked_add(row_bytes, container_bytes)?,
        cursor_bytes,
    )?;
    let owner = reserve_feedback_response(memory, response_bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(count)
        .map_err(|_| feedback_allocation_error())?;
    let retained = feedback_allocation_bytes(
        records
            .capacity()
            .checked_mul(size_of::<MemoryFeedbackRecord>())
            .ok_or_else(feedback_size_error)?,
    )?;
    if retained > container_bytes {
        return Err(feedback_contract_error());
    }
    visit_feedback_page(state, tenant, request, started, deadline, |feedback| {
        records.push(feedback.clone());
        Ok(())
    })?;
    if records.len() != count {
        return Err(corrupt_message(
            "memory feedback page changed while its response was materialized",
        ));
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
    Ok(EncryptedMemoryFeedbackSearchResponse::new(
        MemoryFeedbackSearchResponse {
            records,
            next_after,
        },
        owner,
    ))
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

fn validate_feedback_cursor(
    state: &State,
    tenant: &str,
    request: &MemoryFeedbackSearchRequest,
) -> Result<()> {
    let Some(cursor) = request.after.as_ref() else {
        return Ok(());
    };
    let valid = state
        .resource
        .memory_feedback
        .get(&cursor.feedback_id)
        .is_some_and(|feedback| {
            feedback.tenant_id == tenant
                && feedback.target == request.target
                && feedback.commit_seq == cursor.commit_seq
        });
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidInput(
            "feedback cursor does not belong to the requested tenant and target".into(),
        ))
    }
}

fn visit_feedback_page(
    state: &State,
    tenant: &str,
    request: &MemoryFeedbackSearchRequest,
    started: Instant,
    deadline: Duration,
    mut visitor: impl FnMut(&MemoryFeedbackRecord) -> Result<()>,
) -> Result<bool> {
    let start = (
        tenant.to_owned(),
        request.target.clone(),
        request.after.as_ref().map_or(0, |cursor| cursor.commit_seq),
        request
            .after
            .as_ref()
            .map_or_else(String::new, |cursor| cursor.feedback_id.clone()),
    );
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
    let mut selected = 0_usize;
    for ((entry_tenant, entry_target, _, _), feedback_id) in range {
        if entry_tenant != tenant || entry_target != &request.target {
            break;
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        if selected == request.limit {
            return Ok(true);
        }
        let feedback = state
            .resource
            .memory_feedback
            .get(feedback_id)
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "memory feedback target index references a missing record".into(),
            })?;
        visitor(feedback)?;
        selected = feedback_checked_add(selected, 1)?;
    }
    Ok(false)
}

fn feedback_plan_upper_bytes(
    tenant: &str,
    request: &MemoryFeedbackWriteRequest,
    principal: &MemoryFeedbackPrincipal,
) -> Result<usize> {
    let mut bytes = FEEDBACK_PLAN_FIXED_BYTES;
    bytes = feedback_checked_add(bytes, feedback_checked_mul(tenant.len(), 8)?)?;
    bytes = feedback_checked_add(bytes, feedback_checked_mul(MAX_IDENTIFIER_BYTES, 4)?)?;
    bytes = feedback_checked_add(bytes, feedback_target_upper_bytes(&request.target)?)?;
    bytes = feedback_checked_add(bytes, feedback_checked_mul(request.reason.len(), 2)?)?;
    bytes = feedback_checked_add(
        bytes,
        request
            .evidence_ids
            .len()
            .checked_mul(size_of::<String>() * FEEDBACK_CONTAINER_SLOT_MULTIPLIER)
            .ok_or_else(feedback_size_error)?,
    )?;
    for id in &request.evidence_ids {
        bytes = feedback_checked_add(bytes, feedback_checked_mul(id.len(), 2)?)?;
    }
    if let Some(id) = request.execution_receipt_id.as_deref() {
        bytes = feedback_checked_add(bytes, feedback_checked_mul(id.len(), 2)?)?;
    }
    bytes = feedback_checked_add(
        bytes,
        feedback_checked_mul(principal.actor_subject.len(), 3)?,
    )?;
    bytes = feedback_checked_add(
        bytes,
        feedback_checked_mul(principal.security_context_digest.algorithm.len(), 2)?,
    )?;
    bytes = feedback_checked_add(
        bytes,
        feedback_checked_mul(principal.security_context_digest.value.len(), 2)?,
    )?;
    Ok(bytes)
}

fn feedback_record_upper_bytes(feedback: &MemoryFeedbackRecord) -> Result<usize> {
    let mut bytes = feedback_allocation_bytes(size_of::<MemoryFeedbackRecord>())?;
    for value in [
        feedback.id.as_str(),
        feedback.tenant_id.as_str(),
        feedback.actor_subject.as_str(),
        feedback.security_context_digest.algorithm.as_str(),
        feedback.security_context_digest.value.as_str(),
        feedback.reason.as_str(),
    ] {
        bytes = feedback_checked_add(bytes, feedback_allocation_bytes(value.len())?)?;
    }
    bytes = feedback_checked_add(bytes, feedback_target_upper_bytes(&feedback.target)?)?;
    bytes = feedback_checked_add(
        bytes,
        feedback_allocation_bytes(
            feedback
                .evidence_ids
                .len()
                .checked_mul(size_of::<String>())
                .ok_or_else(feedback_size_error)?,
        )?,
    )?;
    for id in &feedback.evidence_ids {
        bytes = feedback_checked_add(bytes, feedback_allocation_bytes(id.len())?)?;
    }
    if let Some(id) = feedback.execution_receipt_id.as_deref() {
        bytes = feedback_checked_add(bytes, feedback_allocation_bytes(id.len())?)?;
    }
    Ok(bytes)
}

fn feedback_target_upper_bytes(target: &MemoryFeedbackTarget) -> Result<usize> {
    match target {
        MemoryFeedbackTarget::Memory { memory_id, .. } => {
            feedback_allocation_bytes(memory_id.len())
        }
        MemoryFeedbackTarget::Claim { claim_id, .. } => feedback_allocation_bytes(claim_id.len()),
        MemoryFeedbackTarget::Evidence { evidence_id, .. } => {
            feedback_allocation_bytes(evidence_id.len())
        }
        MemoryFeedbackTarget::QueryAnswer {
            query_digest,
            answer_digest,
            ..
        } => feedback_checked_add(
            feedback_allocation_bytes(query_digest.len())?,
            feedback_allocation_bytes(answer_digest.len())?,
        ),
    }
}

fn reserve_feedback_response(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    if bytes > MAX_FEEDBACK_RESPONSE_BYTES {
        return Err(feedback_memory_limit_error());
    }
    memory
        .child(MAX_FEEDBACK_RESPONSE_BYTES)
        .reserve(bytes)
        .map_err(feedback_response_memory_error)
}

fn feedback_allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        bytes
            .checked_add(FEEDBACK_ALLOCATION_OVERHEAD_BYTES)
            .ok_or_else(feedback_size_error)
    }
}

fn feedback_checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(feedback_size_error)
}

fn feedback_checked_mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(feedback_size_error)
}

fn feedback_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_MEMORY".into(),
        message: format!(
            "Memory feedback transaction memory is exhausted: {}",
            error.message
        ),
    }
}

fn feedback_response_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_RESPONSE_MEMORY".into(),
        message: format!(
            "Memory feedback response memory is exhausted: {}",
            error.message
        ),
    }
}

fn feedback_memory_limit_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_RESPONSE_MEMORY".into(),
        message: "Memory feedback response exceeds the 64 MiB operation limit".into(),
    }
}

fn feedback_allocation_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_RESPONSE_MEMORY".into(),
        message: "Memory feedback response allocation failed".into(),
    }
}

fn feedback_size_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_RESPONSE_MEMORY".into(),
        message: "Memory feedback response size exceeds address space".into(),
    }
}

fn feedback_contract_error() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "Memory feedback response allocation exceeded its admitted upper bound".into(),
    }
}

pub(super) fn validate_actor_subject(subject: &str) -> Result<()> {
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

pub(super) fn validate_security_digest(digest: &Digest) -> Result<()> {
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
