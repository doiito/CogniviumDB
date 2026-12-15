//! Append-only adjudication for immutable Memory feedback.

use std::mem::size_of;
use std::ops::Bound::{Excluded, Included, Unbounded};

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const REQUEST_DIGEST_DOMAIN: &str = "cognivium.memory-feedback.adjudicate.request.v1";
const OPERATION_PLAN_FIXED_BYTES: usize = 32 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;

pub(super) struct PreparedAdjudicationRequest {
    request_digest: String,
    planning_memory: Option<MemoryReservation>,
}

impl PreparedAdjudicationRequest {
    pub(super) fn request_digest(&self) -> &str {
        &self.request_digest
    }
}

pub(super) struct PlannedMemoryFeedbackAdjudication {
    adjudication: MemoryFeedbackAdjudicationRecord,
    request_digest: String,
    planning_memory: Option<MemoryReservation>,
}

impl PlannedMemoryFeedbackAdjudication {
    pub(super) fn into_integration_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        committed_at: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> (IntegrationRecord, Option<MemoryReservation>) {
        let adjudication = self.adjudication;
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: if event.is_some() { 11 } else { 1 },
            commit_seq: adjudication.commit_seq,
            committed_at,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest: Some(self.request_digest),
            hook_stamp: None,
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.to_owned(),
                action: "memory.feedback.adjudicate".into(),
                subject: adjudication.reviewer_subject.clone(),
                object_ids: vec![adjudication.feedback_id.clone(), adjudication.id.clone()],
                outcome: "committed".into(),
                timestamp: committed_at,
                commit_seq: adjudication.commit_seq,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.to_owned(),
                event_type: "memory.feedback.adjudicated".into(),
                aggregate_id: adjudication.feedback_id.clone(),
                commit_seq: adjudication.commit_seq,
                created_at: committed_at,
                hook: event,
            }),
            operation: IntegrationOperation::AdjudicateMemoryFeedback { adjudication },
        };
        (record, self.planning_memory)
    }
}

impl Database {
    pub fn adjudicate_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        let started = Instant::now();
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let prepared = prepare_request(
            tenant,
            idempotency_key,
            feedback_id,
            request,
            principal,
            None,
        )?;
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        if let Some(response) = replay(&state, tenant, idempotency_key, prepared.request_digest())?
        {
            return Ok(response);
        }
        if deadline.remaining().is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let seq = next_sequence(&state)?;
        let plan = plan(
            &state,
            tenant,
            feedback_id,
            request,
            principal,
            prepared,
            seq,
        )?;
        let adjudication_id = plan.adjudication.id.clone();
        let revision = plan.adjudication.revision;
        let request_digest = plan.request_digest;
        let operation = IntegrationOperation::AdjudicateMemoryFeedback {
            adjudication: plan.adjudication,
        };
        drop(state);
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            "memory.feedback.adjudicate",
            "memory.feedback.adjudicated",
            feedback_id,
            revision,
            principal.actor_subject(),
            Some(request_digest),
            Some(deadline),
        )
        .map(|(mut response, _)| {
            // The durable aggregate and Outbox key are the governed feedback,
            // while the mutation response identifies the newly appended event.
            response.id = adjudication_id;
            response.version = revision;
            response
        })
    }

    pub fn memory_feedback_adjudication(
        &self,
        tenant: &str,
        feedback_id: &str,
    ) -> Result<MemoryFeedbackAdjudicationState> {
        let state = self.state.read().map_err(lock_error)?;
        current_state(&state, tenant, feedback_id)
    }

    pub fn search_memory_feedback_adjudications(
        &self,
        tenant: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationSearchRequest,
    ) -> Result<MemoryFeedbackAdjudicationSearchResponse> {
        request.validate().map_err(resource_error)?;
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let state = self.state.read().map_err(lock_error)?;
        validate_feedback_identity(&state, tenant, feedback_id)?;
        validate_cursor(&state, tenant, feedback_id, request.after.as_ref())?;
        let mut records = Vec::with_capacity(request.limit.saturating_add(1));
        let has_more = visit_page(
            &state,
            tenant,
            feedback_id,
            request,
            started,
            deadline,
            |record| {
                records.push(record.clone());
                Ok(())
            },
        )?;
        let next_after = has_more.then(|| MemoryFeedbackAdjudicationCursor {
            revision: records
                .last()
                .expect("a positive adjudication limit retains one row")
                .revision,
        });
        Ok(MemoryFeedbackAdjudicationSearchResponse {
            records,
            next_after,
        })
    }
}

pub(super) fn prepare_request(
    tenant: &str,
    idempotency_key: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationRequest,
    principal: &MemoryFeedbackPrincipal,
    memory: Option<&SharedMemoryBudget>,
) -> Result<PreparedAdjudicationRequest> {
    validate_integration_identity(tenant, idempotency_key)?;
    validate_id(feedback_id, "feedback ID")?;
    request.validate().map_err(resource_error)?;
    if principal.authority() != MemoryFeedbackAuthority::Reviewed {
        return Err(Error::Forbidden);
    }
    memory_feedback::validate_actor_subject(principal.actor_subject())?;
    let planning_memory = memory
        .map(|memory| {
            memory
                .reserve(operation_upper_bytes(
                    tenant,
                    feedback_id,
                    request,
                    principal,
                )?)
                .map_err(operation_memory_error)
        })
        .transpose()?;
    let request_digest = request_digest(tenant, feedback_id, request)?;
    Ok(PreparedAdjudicationRequest {
        request_digest,
        planning_memory,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan(
    state: &State,
    tenant: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationRequest,
    principal: &MemoryFeedbackPrincipal,
    prepared: PreparedAdjudicationRequest,
    commit_seq: u64,
) -> Result<PlannedMemoryFeedbackAdjudication> {
    let feedback = validate_feedback_identity(state, tenant, feedback_id)?;
    if feedback.actor_subject == principal.actor_subject() {
        return Err(Error::Forbidden);
    }
    validate_evidence(state, tenant, &request.evidence_ids)?;
    let current = current_state_for_feedback(state, feedback)?;
    if current.revision != request.expected_revision
        || current.revision_commit_seq != request.expected_revision_commit_seq
    {
        return Err(Error::Conflict(
            "feedback adjudication predecessor differs".into(),
        ));
    }
    if current.disposition == request.disposition {
        return Err(Error::Conflict(
            "feedback adjudication cannot repeat the current disposition".into(),
        ));
    }
    let revision = current
        .revision
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("feedback adjudication revision overflow".into()))?;
    if revision > MAX_MEMORY_FEEDBACK_ADJUDICATIONS as u64 {
        return Err(Error::Backpressure {
            code: "MEMORY_FEEDBACK_ADJUDICATION_LIMIT".into(),
            message: "feedback reached its durable adjudication revision limit".into(),
        });
    }
    let id = resource_id(tenant, "memory-feedback-adjudication");
    if state
        .resource
        .memory_feedback_adjudications
        .contains_key(&id)
    {
        return Err(Error::Conflict(
            "feedback adjudication ID already exists".into(),
        ));
    }
    let adjudication = MemoryFeedbackAdjudicationRecord {
        id,
        tenant_id: tenant.to_owned(),
        feedback_id: feedback_id.to_owned(),
        previous_adjudication_id: current.adjudication_id,
        previous_revision: current.revision,
        previous_revision_commit_seq: current.revision_commit_seq,
        revision,
        disposition: request.disposition,
        reviewer_subject: principal.actor_subject().to_owned(),
        authority: principal.authority(),
        policy_generation: principal.policy_generation(),
        security_context_digest: principal.security_context_digest().clone(),
        reason: request.reason.clone(),
        evidence_ids: request.evidence_ids.clone(),
        commit_seq,
    };
    Ok(PlannedMemoryFeedbackAdjudication {
        adjudication,
        request_digest: prepared.request_digest,
        planning_memory: prepared.planning_memory,
    })
}

pub(super) fn replay(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<Option<ManagedWriteResponse>> {
    let key = (tenant.to_owned(), idempotency_key.to_owned());
    let Some(response) = state.resource.integration_idempotency.get(&key) else {
        if state
            .resource
            .integration_request_digests
            .contains_key(&key)
        {
            return Err(corrupt_message(
                "feedback adjudication digest has no idempotency response",
            ));
        }
        return Ok(None);
    };
    let stored = state
        .resource
        .integration_request_digests
        .get(&key)
        .ok_or_else(|| {
            Error::Conflict(
                "idempotency key belongs to an operation without an exact request digest".into(),
            )
        })?;
    if stored != request_digest
        || state
            .resource
            .memory_feedback_adjudications
            .get(&response.id)
            .is_none_or(|record| record.tenant_id != tenant)
    {
        return Err(Error::Conflict(
            "idempotency key was used with a different request or operation".into(),
        ));
    }
    let mut response = response.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

pub(super) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let IntegrationOperation::AdjudicateMemoryFeedback { adjudication } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted feedback adjudication transaction has the wrong operation".into(),
        ));
    };
    let Some(request_digest) = record.request_digest.as_deref() else {
        return Err(Error::InvalidInput(
            "feedback adjudication transaction requires a request digest".into(),
        ));
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "feedback adjudication transaction requires its business outbox".into(),
        ));
    };
    let hook_format_valid = matches!(
        (record.format_version, outbox.hook.as_ref()),
        (1, None) | (11, Some(_))
    );
    if !hook_format_valid
        || !canonical_digest(request_digest)
        || record.hook_stamp.is_some()
        || adjudication.tenant_id != record.tenant_id
        || adjudication.commit_seq != record.commit_seq
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "memory.feedback.adjudicate"
        || record.audit.subject != adjudication.reviewer_subject
        || record.audit.object_ids != [adjudication.feedback_id.clone(), adjudication.id.clone()]
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.hook.is_some()
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "memory.feedback.adjudicated"
        || outbox.aggregate_id != adjudication.feedback_id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "encrypted feedback adjudication envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_transition(
    state: &State,
    tenant: &str,
    commit_seq: u64,
    adjudication: &MemoryFeedbackAdjudicationRecord,
) -> Result<()> {
    validate_owned(tenant, &adjudication.tenant_id, &adjudication.id)?;
    validate_id(&adjudication.id, "feedback adjudication ID").map_err(as_corruption)?;
    validate_id(&adjudication.feedback_id, "feedback ID").map_err(as_corruption)?;
    memory_feedback::validate_actor_subject(&adjudication.reviewer_subject)
        .map_err(as_corruption)?;
    memory_feedback::validate_security_digest(&adjudication.security_context_digest)?;
    if adjudication.commit_seq != commit_seq
        || adjudication.authority != MemoryFeedbackAuthority::Reviewed
        || adjudication.revision == 0
        || adjudication.revision > MAX_MEMORY_FEEDBACK_ADJUDICATIONS as u64
        || adjudication.revision != adjudication.previous_revision.saturating_add(1)
    {
        return Err(corrupt_message(
            "feedback adjudication identity, authority or revision is invalid",
        ));
    }
    let request = MemoryFeedbackAdjudicationRequest {
        disposition: adjudication.disposition,
        expected_revision: adjudication.previous_revision,
        expected_revision_commit_seq: adjudication.previous_revision_commit_seq,
        reason: adjudication.reason.clone(),
        evidence_ids: adjudication.evidence_ids.clone(),
        deadline_ms: 1,
    };
    request.validate().map_err(integration_corruption)?;
    let feedback = validate_feedback_identity(state, tenant, &adjudication.feedback_id)
        .map_err(as_corruption)?;
    if feedback.actor_subject == adjudication.reviewer_subject {
        return Err(corrupt_message(
            "feedback adjudication reviewer is not independent",
        ));
    }
    validate_evidence(state, tenant, &adjudication.evidence_ids).map_err(as_corruption)?;
    let current = current_state_for_feedback(state, feedback)?;
    if current.revision != adjudication.previous_revision
        || current.revision_commit_seq != adjudication.previous_revision_commit_seq
        || current.adjudication_id != adjudication.previous_adjudication_id
        || current.disposition == adjudication.disposition
    {
        return Err(corrupt_message(
            "feedback adjudication predecessor or disposition is inconsistent",
        ));
    }
    let history_key = (
        tenant.to_owned(),
        adjudication.feedback_id.clone(),
        adjudication.revision,
    );
    if state
        .resource
        .memory_feedback_adjudications
        .contains_key(&adjudication.id)
        || state
            .resource
            .memory_feedback_adjudications_by_feedback
            .contains_key(&history_key)
    {
        return Err(corrupt_message(
            "feedback adjudication projection contains a duplicate",
        ));
    }
    Ok(())
}

pub(super) fn disposition_for<'a>(
    state: &'a State,
    feedback: &MemoryFeedbackRecord,
) -> Result<(
    MemoryFeedbackDisposition,
    Option<&'a MemoryFeedbackAdjudicationRecord>,
)> {
    let key = (feedback.tenant_id.clone(), feedback.id.clone());
    let Some(id) = state.resource.memory_feedback_latest_adjudication.get(&key) else {
        return Ok((MemoryFeedbackDisposition::Active, None));
    };
    let record = state
        .resource
        .memory_feedback_adjudications
        .get(id)
        .filter(|record| {
            record.tenant_id == feedback.tenant_id && record.feedback_id == feedback.id
        })
        .ok_or_else(|| {
            corrupt_message("feedback latest adjudication index references a missing record")
        })?;
    Ok((record.disposition, Some(record)))
}

pub(super) fn governed_current_state(
    state: &State,
    tenant: &str,
    feedback_id: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryFeedbackAdjudicationState> {
    let value = current_state(state, tenant, feedback_id)?;
    let owner = reserve_response(memory, state_upper_bytes(&value)?)?;
    Ok(EncryptedMemoryFeedbackAdjudicationState::new(value, owner))
}

pub(super) fn governed_search(
    state: &State,
    tenant: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationSearchRequest,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryFeedbackAdjudicationSearchResponse> {
    request.validate().map_err(resource_error)?;
    validate_feedback_identity(state, tenant, feedback_id)?;
    validate_cursor(state, tenant, feedback_id, request.after.as_ref())?;
    let started = Instant::now();
    let deadline = Duration::from_millis(request.deadline_ms);
    let mut count = 0_usize;
    let mut bytes = 0_usize;
    let has_more = visit_page(
        state,
        tenant,
        feedback_id,
        request,
        started,
        deadline,
        |record| {
            count = add(count, 1)?;
            bytes = add(
                bytes,
                resource_catalog_memory::adjudication_clone_bytes(record)?,
            )?;
            Ok(())
        },
    )?;
    bytes = add(
        bytes,
        allocation_bytes(mul(
            count,
            size_of::<MemoryFeedbackAdjudicationRecord>() * CONTAINER_SLOT_MULTIPLIER,
        )?)?,
    )?;
    if has_more {
        bytes = add(
            bytes,
            allocation_bytes(size_of::<MemoryFeedbackAdjudicationCursor>())?,
        )?;
    }
    let owner = reserve_response(memory, bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(count)
        .map_err(|_| response_memory_error())?;
    visit_page(
        state,
        tenant,
        feedback_id,
        request,
        started,
        deadline,
        |record| {
            records.push(record.clone());
            Ok(())
        },
    )?;
    if records.len() != count {
        return Err(corrupt_message(
            "feedback adjudication page changed while materialized",
        ));
    }
    let next_after = has_more.then(|| MemoryFeedbackAdjudicationCursor {
        revision: records
            .last()
            .expect("a positive adjudication limit retains one row")
            .revision,
    });
    Ok(EncryptedMemoryFeedbackAdjudicationSearchResponse::new(
        MemoryFeedbackAdjudicationSearchResponse {
            records,
            next_after,
        },
        owner,
    ))
}

fn current_state(
    state: &State,
    tenant: &str,
    feedback_id: &str,
) -> Result<MemoryFeedbackAdjudicationState> {
    let feedback = validate_feedback_identity(state, tenant, feedback_id)?;
    current_state_for_feedback(state, feedback)
}

fn current_state_for_feedback(
    state: &State,
    feedback: &MemoryFeedbackRecord,
) -> Result<MemoryFeedbackAdjudicationState> {
    let (disposition, adjudication) = disposition_for(state, feedback)?;
    Ok(MemoryFeedbackAdjudicationState {
        tenant_id: feedback.tenant_id.clone(),
        feedback_id: feedback.id.clone(),
        disposition,
        revision: adjudication.map_or(0, |record| record.revision),
        revision_commit_seq: adjudication.map_or(feedback.commit_seq, |record| record.commit_seq),
        adjudication_id: adjudication.map(|record| record.id.clone()),
    })
}

fn validate_feedback_identity<'a>(
    state: &'a State,
    tenant: &str,
    feedback_id: &str,
) -> Result<&'a MemoryFeedbackRecord> {
    validate_id(feedback_id, "feedback ID")?;
    state
        .resource
        .memory_feedback
        .get(feedback_id)
        .filter(|feedback| feedback.tenant_id == tenant)
        .ok_or(Error::NotFound)
}

fn validate_evidence(state: &State, tenant: &str, ids: &[String]) -> Result<()> {
    if ids.iter().any(|id| {
        state
            .knowledge
            .evidence
            .get(id)
            .is_none_or(|evidence| evidence.tenant_id != tenant)
    }) {
        return Err(Error::InvalidInput(
            "feedback adjudication evidence does not exist in tenant".into(),
        ));
    }
    Ok(())
}

fn validate_cursor(
    state: &State,
    tenant: &str,
    feedback_id: &str,
    cursor: Option<&MemoryFeedbackAdjudicationCursor>,
) -> Result<()> {
    let Some(cursor) = cursor else {
        return Ok(());
    };
    if state
        .resource
        .memory_feedback_adjudications_by_feedback
        .contains_key(&(tenant.to_owned(), feedback_id.to_owned(), cursor.revision))
    {
        Ok(())
    } else {
        Err(Error::InvalidInput(
            "feedback adjudication cursor does not belong to this feedback".into(),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_page(
    state: &State,
    tenant: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationSearchRequest,
    started: Instant,
    deadline: Duration,
    mut visitor: impl FnMut(&MemoryFeedbackAdjudicationRecord) -> Result<()>,
) -> Result<bool> {
    let start = (
        tenant.to_owned(),
        feedback_id.to_owned(),
        request.after.as_ref().map_or(0, |cursor| cursor.revision),
    );
    let range = if request.after.is_some() {
        state
            .resource
            .memory_feedback_adjudications_by_feedback
            .range((Excluded(start), Unbounded))
    } else {
        state
            .resource
            .memory_feedback_adjudications_by_feedback
            .range((Included(start), Unbounded))
    };
    let mut selected = 0_usize;
    for ((entry_tenant, entry_feedback, _), adjudication_id) in range {
        if entry_tenant != tenant || entry_feedback != feedback_id {
            break;
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        if selected == request.limit {
            return Ok(true);
        }
        let record = state
            .resource
            .memory_feedback_adjudications
            .get(adjudication_id)
            .ok_or_else(|| {
                corrupt_message("feedback adjudication history references a missing record")
            })?;
        visitor(record)?;
        selected = add(selected, 1)?;
    }
    Ok(false)
}

fn request_digest(
    tenant: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationRequest,
) -> Result<String> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(REQUEST_DIGEST_DOMAIN, tenant, feedback_id, request),
    )?;
    Ok(Digest::from_blake3_bytes(writer.finish().0).value)
}

fn operation_upper_bytes(
    tenant: &str,
    feedback_id: &str,
    request: &MemoryFeedbackAdjudicationRequest,
    principal: &MemoryFeedbackPrincipal,
) -> Result<usize> {
    let mut bytes = OPERATION_PLAN_FIXED_BYTES;
    for value in [
        tenant,
        feedback_id,
        request.reason.as_str(),
        principal.actor_subject(),
        principal.security_context_digest().algorithm.as_str(),
        principal.security_context_digest().value.as_str(),
    ] {
        bytes = add(bytes, mul(value.len(), 8)?)?;
    }
    bytes = add(bytes, mul(MAX_IDENTIFIER_BYTES, 8)?)?;
    bytes = add(
        bytes,
        mul(
            request.evidence_ids.len(),
            size_of::<String>() * CONTAINER_SLOT_MULTIPLIER,
        )?,
    )?;
    for id in &request.evidence_ids {
        bytes = add(bytes, mul(id.len(), 8)?)?;
    }
    Ok(bytes)
}

fn state_upper_bytes(value: &MemoryFeedbackAdjudicationState) -> Result<usize> {
    let mut bytes = allocation_bytes(size_of::<MemoryFeedbackAdjudicationState>())?;
    bytes = add(bytes, allocation_bytes(value.tenant_id.len())?)?;
    bytes = add(bytes, allocation_bytes(value.feedback_id.len())?)?;
    if let Some(id) = value.adjudication_id.as_deref() {
        bytes = add(bytes, allocation_bytes(id.len())?)?;
    }
    Ok(bytes)
}

fn reserve_response(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    if bytes > MAX_RESPONSE_BYTES {
        return Err(response_memory_limit_error());
    }
    memory
        .child(MAX_RESPONSE_BYTES)
        .reserve(bytes)
        .map_err(|error| Error::Backpressure {
            code: "MEMORY_FEEDBACK_ADJUDICATION_RESPONSE_MEMORY".into(),
            message: format!(
                "feedback adjudication response memory is exhausted: {}",
                error.message
            ),
        })
}

fn validate_id(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > MAX_IDENTIFIER_BYTES {
        return Err(Error::InvalidInput(format!(
            "{field} is empty or exceeds {MAX_IDENTIFIER_BYTES} bytes"
        )));
    }
    Ok(())
}

fn canonical_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(bytes, ALLOCATION_OVERHEAD_BYTES)
    }
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(size_error)
}

fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(size_error)
}

fn size_error() -> Error {
    Error::InvalidInput("feedback adjudication size exceeds address space".into())
}

fn operation_memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_ADJUDICATION_OPERATION_MEMORY".into(),
        message: format!(
            "feedback adjudication operation memory is exhausted: {}",
            error.message
        ),
    }
}

fn response_memory_limit_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_ADJUDICATION_RESPONSE_MEMORY".into(),
        message: "feedback adjudication response exceeds its governed memory limit".into(),
    }
}

fn response_memory_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_FEEDBACK_ADJUDICATION_RESPONSE_MEMORY".into(),
        message: "feedback adjudication response allocation failed".into(),
    }
}
