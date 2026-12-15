use std::collections::HashSet;
use std::io::{self, Write};
use std::mem::size_of;

use super::memory_consolidation_memory::{MemoryConsolidationAdmission, MemoryConsolidationMemory};
use super::*;

const LESSON_POLICY_ID: &str = "builtin.memory.derive-lesson";
const PROCEDURE_POLICY_ID: &str = "builtin.memory.reinforce-procedure";
const PLAN_FIXED_BYTES: usize = 1024 * 1024;
pub(super) const ONLINE_PREPLAN_BYTES: usize = 64 * 1024;
const DISTINCT_REFERENCE_BYTES: usize = 64;
const OWNED_COPY_FACTOR: usize = 4;
const CONTENT_VALUE_FACTOR: usize = 8;
const JSON_STRING_EXPANSION: usize = 6;
const REPLAY_FIXED_BYTES: usize = 8 * 1024 * 1024;
// Explicit tenant fields plus tenant-bearing generated IDs in the integration,
// consolidation, memory, audit and outbox records. This deliberately exceeds
// the current serialized occurrence count so adding one envelope field cannot
// silently invalidate admission.
const DURABLE_TENANT_OCCURRENCES: usize = 16;

#[derive(Debug, Clone, Copy)]
pub(super) struct ConsolidationInput<'a> {
    pub mode: MemoryConsolidationMode,
    pub source_memories: &'a [MemoryVersionRef],
    pub agent_id: &'a str,
    pub content: &'a serde_json::Value,
    pub text: &'a str,
    pub event_time: Option<TimestampMillis>,
}

impl<'a> From<&'a MemoryConsolidationRequest> for ConsolidationInput<'a> {
    fn from(request: &'a MemoryConsolidationRequest) -> Self {
        Self {
            mode: request.mode,
            source_memories: &request.source_memories,
            agent_id: &request.agent_id,
            content: &request.content,
            text: &request.text,
            event_time: request.event_time,
        }
    }
}

pub(super) struct PlannedPolicyEvaluation<'a> {
    pub sources: Vec<MemoryVersionRef>,
    pub feedback_ids: Vec<String>,
    pub feedback_adjudication_ids: Vec<String>,
    pub execution_receipt_ids: Vec<String>,
    pub evidence_ids: Vec<String>,
    pub target_kind: MemoryKind,
    pub policy_id: &'static str,
    pub policy_version: u32,
    pub admission: Option<MemoryConsolidationAdmission<'a>>,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ConsolidationMemoryProfile {
    Online,
    Replay,
}

pub(super) enum ConsolidationMemory<'a> {
    Budget(&'a MemoryConsolidationMemory, ConsolidationMemoryProfile),
    Admission(MemoryConsolidationAdmission<'a>, ConsolidationMemoryProfile),
}

impl ConsolidationMemory<'_> {
    const fn profile(&self) -> ConsolidationMemoryProfile {
        match self {
            Self::Budget(_, profile) | Self::Admission(_, profile) => *profile,
        }
    }
}

#[derive(Debug, Default)]
struct ScanShape {
    feedback_count: usize,
    feedback_id_bytes: usize,
    adjudication_count: usize,
    adjudication_id_bytes: usize,
    evidence_references: usize,
    evidence_reference_bytes: usize,
    receipt_references: usize,
    receipt_reference_bytes: usize,
    source_id_bytes: usize,
    content_json_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
struct SourceOrder {
    ordinals: [usize; MAX_MEMORY_CONSOLIDATION_SOURCES],
    len: usize,
}

impl SourceOrder {
    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.ordinals[..self.len].iter().copied()
    }
}

#[allow(dead_code)]
pub(super) fn evaluate<'a>(
    state: &State,
    tenant: &str,
    input: ConsolidationInput<'_>,
    evaluated_at: TimestampMillis,
    deadline: Option<(Instant, Duration)>,
    memory: Option<ConsolidationMemory<'a>>,
) -> Result<PlannedPolicyEvaluation<'a>> {
    evaluate_version(
        state,
        tenant,
        input,
        evaluated_at,
        deadline,
        memory,
        memory_consolidation::CONSOLIDATION_POLICY_VERSION,
    )
}

pub(super) fn evaluate_version<'a>(
    state: &State,
    tenant: &str,
    input: ConsolidationInput<'_>,
    evaluated_at: TimestampMillis,
    deadline: Option<(Instant, Duration)>,
    memory: Option<ConsolidationMemory<'a>>,
    policy_version: u32,
) -> Result<PlannedPolicyEvaluation<'a>> {
    if !matches!(policy_version, 1 | 2) {
        return Err(policy_conflict(
            "memory consolidation policy version is unsupported",
        ));
    }
    let order = source_order(input);
    let shape = scan_and_validate(
        state,
        tenant,
        input,
        evaluated_at,
        deadline,
        &order,
        policy_version,
    )?;
    let scratch_bytes = scratch_bytes(&shape)?;
    let profile = memory.as_ref().map(ConsolidationMemory::profile);
    let mut admission = match memory {
        Some(ConsolidationMemory::Budget(memory, _)) => Some(memory.begin(scratch_bytes)?),
        Some(ConsolidationMemory::Admission(mut admission, _)) => {
            admission.grow_to(scratch_bytes)?;
            Some(admission)
        }
        None => None,
    };

    let mut feedback = Vec::new();
    feedback
        .try_reserve_exact(shape.feedback_count)
        .map_err(|error| allocation_error(error, admission.as_ref()))?;
    let mut evidence = HashSet::new();
    evidence
        .try_reserve(shape.evidence_references)
        .map_err(|error| allocation_error(error, admission.as_ref()))?;
    let mut receipts = HashSet::new();
    receipts
        .try_reserve(shape.receipt_references)
        .map_err(|error| allocation_error(error, admission.as_ref()))?;
    for ordinal in order.iter() {
        check_deadline(deadline)?;
        memory_feedback::visit_feedback_for_memory(
            state,
            tenant,
            &input.source_memories[ordinal],
            |item| {
                check_deadline(deadline)?;
                feedback.push(item);
                evidence.extend(item.evidence_ids.iter().map(String::as_str));
                if let Some(receipt) = item.execution_receipt_id.as_deref() {
                    receipts.insert(receipt);
                }
                Ok(())
            },
        )?;
    }
    if feedback.len() != shape.feedback_count {
        return Err(Error::Corruption {
            offset: 0,
            reason: "memory feedback changed while the state read lock was held".into(),
        });
    }

    let evidence_bytes = sum_string_bytes(evidence.iter().copied())?;
    let receipt_bytes = sum_string_bytes(receipts.iter().copied())?;
    let required_bytes = match profile {
        Some(ConsolidationMemoryProfile::Replay) => replay_operation_bytes(
            &shape,
            evidence.len(),
            evidence_bytes,
            receipts.len(),
            receipt_bytes,
            input,
            scratch_bytes,
        )?,
        _ => operation_bytes(
            &shape,
            evidence.len(),
            evidence_bytes,
            receipts.len(),
            receipt_bytes,
            input,
            tenant,
            scratch_bytes,
        )?,
    };
    if let Some(admission) = admission.as_mut() {
        admission.grow_to(required_bytes)?;
    }

    feedback.sort_unstable_by(|left, right| {
        left.commit_seq
            .cmp(&right.commit_seq)
            .then_with(|| left.id.cmp(&right.id))
    });
    let feedback_ids = clone_strings(
        feedback.iter().map(|item| item.id.as_str()),
        feedback.len(),
        admission.as_ref(),
    )?;
    let mut feedback_adjudication_ids = Vec::new();
    feedback_adjudication_ids
        .try_reserve_exact(shape.adjudication_count)
        .map_err(|error| allocation_error(error, admission.as_ref()))?;
    if policy_version >= 2 {
        for item in &feedback {
            if let Some(adjudication) =
                memory_feedback_adjudication::disposition_for(state, item)?.1
            {
                feedback_adjudication_ids.push(clone_string(&adjudication.id, admission.as_ref())?);
            }
        }
    }
    if feedback_adjudication_ids.len() != shape.adjudication_count {
        return Err(Error::Corruption {
            offset: 0,
            reason: "memory feedback adjudication changed while State was read".into(),
        });
    }
    let evidence_count = evidence.len();
    let mut evidence_ids = clone_strings(evidence.into_iter(), evidence_count, admission.as_ref())?;
    evidence_ids.sort_unstable();
    let receipt_count = receipts.len();
    let mut execution_receipt_ids =
        clone_strings(receipts.into_iter(), receipt_count, admission.as_ref())?;
    execution_receipt_ids.sort_unstable();
    let mut sources = Vec::new();
    sources
        .try_reserve_exact(order.len)
        .map_err(|error| allocation_error(error, admission.as_ref()))?;
    for ordinal in order.iter() {
        let source = &input.source_memories[ordinal];
        sources.push(MemoryVersionRef {
            memory_id: clone_string(&source.memory_id, admission.as_ref())?,
            version: source.version,
        });
    }
    if let Some(admission) = admission.as_mut() {
        admission.accept();
    }
    let (target_kind, policy_id) = match input.mode {
        MemoryConsolidationMode::DeriveLesson => (MemoryKind::Reflective, LESSON_POLICY_ID),
        MemoryConsolidationMode::ReinforceProcedure => {
            (MemoryKind::Procedural, PROCEDURE_POLICY_ID)
        }
    };
    Ok(PlannedPolicyEvaluation {
        sources,
        feedback_ids,
        feedback_adjudication_ids,
        execution_receipt_ids,
        evidence_ids,
        target_kind,
        policy_id,
        policy_version,
        admission,
    })
}

fn source_order(input: ConsolidationInput<'_>) -> SourceOrder {
    let mut order = SourceOrder {
        ordinals: [0; MAX_MEMORY_CONSOLIDATION_SOURCES],
        len: input.source_memories.len(),
    };
    for (ordinal, slot) in order.ordinals[..order.len].iter_mut().enumerate() {
        *slot = ordinal;
    }
    order.ordinals[..order.len].sort_unstable_by(|left, right| {
        input.source_memories[*left].cmp(&input.source_memories[*right])
    });
    order
}

fn scan_and_validate(
    state: &State,
    tenant: &str,
    input: ConsolidationInput<'_>,
    evaluated_at: TimestampMillis,
    deadline: Option<(Instant, Duration)>,
    order: &SourceOrder,
    policy_version: u32,
) -> Result<ScanShape> {
    let mut shape = ScanShape::default();
    let mut episodic = true;
    let mut procedural = false;
    let mut negative = false;
    let mut first_independent_actor = None;
    let mut second_independent_actor = false;
    let mut reviewed_positive = false;
    let mut succeeded_receipt = false;
    let mut reviewed_evidence = false;

    for ordinal in order.iter() {
        check_deadline(deadline)?;
        let source = &input.source_memories[ordinal];
        shape.source_id_bytes = add(shape.source_id_bytes, source.memory_id.len())?;
        let memory = state
            .resource
            .memories
            .get(&source.memory_id)
            .filter(|memory| {
                memory.tenant_id == tenant
                    && memory.version == source.version
                    && memory.system_to.is_none()
                    && !memory.deleted
                    && memory.expires_at.is_none_or(|expiry| evaluated_at < expiry)
            })
            .ok_or_else(|| {
                policy_conflict("source memory is missing, stale, deleted or expired")
            })?;
        if memory.agent_id != input.agent_id {
            return Err(policy_conflict(
                "all source memories must belong to the target agent",
            ));
        }
        episodic &= memory.kind == MemoryKind::Episodic;
        procedural |= memory.kind == MemoryKind::Procedural;
        memory_feedback::visit_feedback_for_memory(state, tenant, source, |item| {
            check_deadline(deadline)?;
            shape.feedback_count = add(shape.feedback_count, 1)?;
            shape.feedback_id_bytes = add(shape.feedback_id_bytes, item.id.len())?;
            shape.evidence_references = add(shape.evidence_references, item.evidence_ids.len())?;
            for id in &item.evidence_ids {
                shape.evidence_reference_bytes = add(shape.evidence_reference_bytes, id.len())?;
            }
            if let Some(receipt) = item.execution_receipt_id.as_deref() {
                shape.receipt_references = add(shape.receipt_references, 1)?;
                shape.receipt_reference_bytes = add(shape.receipt_reference_bytes, receipt.len())?;
            }
            let (disposition, adjudication) = if policy_version >= 2 {
                memory_feedback_adjudication::disposition_for(state, item)?
            } else {
                (MemoryFeedbackDisposition::Active, None)
            };
            if let Some(adjudication) = adjudication {
                shape.adjudication_count = add(shape.adjudication_count, 1)?;
                shape.adjudication_id_bytes =
                    add(shape.adjudication_id_bytes, adjudication.id.len())?;
            }
            negative |=
                item.signal.is_negative() && disposition != MemoryFeedbackDisposition::Invalidated;
            if item.signal.is_positive() && disposition == MemoryFeedbackDisposition::Active {
                if item.actor_subject != input.agent_id {
                    match first_independent_actor {
                        None => first_independent_actor = Some(item.actor_subject.as_str()),
                        Some(first) if first != item.actor_subject => {
                            second_independent_actor = true;
                        }
                        Some(_) => {}
                    }
                }
                reviewed_positive |= item.authority == MemoryFeedbackAuthority::Reviewed;
                reviewed_evidence |= item.authority == MemoryFeedbackAuthority::Reviewed
                    && !item.evidence_ids.is_empty();
                succeeded_receipt |= item.signal == MemoryFeedbackSignal::TaskSucceeded
                    && item.execution_receipt_id.as_ref().is_some_and(|id| {
                        state.resource.receipts.get(id).is_some_and(|receipt| {
                            receipt.tenant_id == tenant && receipt.status == "succeeded"
                        })
                    });
            }
            Ok(())
        })?;
    }
    validate_policy(
        input,
        order.len,
        episodic,
        procedural,
        negative,
        first_independent_actor.is_some(),
        second_independent_actor,
        reviewed_positive,
        succeeded_receipt,
        reviewed_evidence,
    )?;
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, input.content)?;
    shape.content_json_bytes = counter.bytes;
    Ok(shape)
}

#[allow(clippy::too_many_arguments)]
fn validate_policy(
    input: ConsolidationInput<'_>,
    source_count: usize,
    episodic: bool,
    procedural: bool,
    negative: bool,
    independent_actor: bool,
    second_independent_actor: bool,
    reviewed_positive: bool,
    succeeded_receipt: bool,
    reviewed_evidence: bool,
) -> Result<()> {
    match input.mode {
        MemoryConsolidationMode::DeriveLesson if source_count < 2 || !episodic => {
            return Err(policy_conflict(
                "derive_lesson requires at least two Episodic sources",
            ));
        }
        MemoryConsolidationMode::ReinforceProcedure if !procedural => {
            return Err(policy_conflict(
                "reinforce_procedure requires a Procedural source",
            ));
        }
        _ => {}
    }
    if negative {
        return Err(policy_conflict(
            "negative source feedback prevents memory consolidation",
        ));
    }
    match input.mode {
        MemoryConsolidationMode::DeriveLesson if !independent_actor => Err(policy_conflict(
            "derive_lesson requires independent positive feedback",
        )),
        MemoryConsolidationMode::ReinforceProcedure if !second_independent_actor => Err(
            policy_conflict("reinforce_procedure requires two independent positive actors"),
        ),
        MemoryConsolidationMode::ReinforceProcedure if !reviewed_positive => Err(policy_conflict(
            "reinforce_procedure requires reviewed positive feedback",
        )),
        MemoryConsolidationMode::ReinforceProcedure if !succeeded_receipt => Err(policy_conflict(
            "reinforce_procedure requires a succeeded task receipt",
        )),
        MemoryConsolidationMode::ReinforceProcedure if !reviewed_evidence => Err(policy_conflict(
            "reinforce_procedure requires reviewed evidence",
        )),
        _ => Ok(()),
    }
}

fn scratch_bytes(shape: &ScanShape) -> Result<usize> {
    let references = add(shape.evidence_references, shape.receipt_references)?;
    let distinct = mul(references, DISTINCT_REFERENCE_BYTES)?;
    let feedback = mul(shape.feedback_count, size_of::<&MemoryFeedbackRecord>())?;
    add(PLAN_FIXED_BYTES, add(distinct, feedback)?)
}

#[allow(clippy::too_many_arguments)]
fn operation_bytes(
    shape: &ScanShape,
    evidence_count: usize,
    evidence_bytes: usize,
    receipt_count: usize,
    receipt_bytes: usize,
    input: ConsolidationInput<'_>,
    tenant: &str,
    scratch_bytes: usize,
) -> Result<usize> {
    let source_slots = mul(input.source_memories.len(), size_of::<MemoryVersionRef>())?;
    let feedback_slots = mul(shape.feedback_count, size_of::<String>())?;
    let adjudication_slots = mul(shape.adjudication_count, size_of::<String>())?;
    let evidence_slots = mul(evidence_count, size_of::<String>())?;
    let receipt_slots = mul(receipt_count, size_of::<String>())?;
    let ids = add(
        add(source_slots, mul(shape.source_id_bytes, 2)?)?,
        add(
            add(
                add(feedback_slots, shape.feedback_id_bytes)?,
                add(adjudication_slots, shape.adjudication_id_bytes)?,
            )?,
            add(
                add(evidence_slots, evidence_bytes)?,
                add(receipt_slots, receipt_bytes)?,
            )?,
        )?,
    )?;
    let owned_strings = add(
        ids,
        add(
            input.text.len(),
            add(
                input.agent_id.len(),
                mul(tenant.len(), DURABLE_TENANT_OCCURRENCES)?,
            )?,
        )?,
    )?;
    let owned = add(
        mul(owned_strings, OWNED_COPY_FACTOR)?,
        mul(shape.content_json_bytes, CONTENT_VALUE_FACTOR)?,
    )?;
    // The durable payload contains source references in both the consolidation
    // proof and Memory derivation. Other output IDs occur once. Tenant is
    // conservatively charged for every explicit field and generated resource
    // identity; the fixed allowance covers JSON structure and bounded commit
    // metadata such as idempotency key and audit subject.
    let wire_string_bytes = add(
        add(
            add(mul(shape.source_id_bytes, 2)?, shape.feedback_id_bytes)?,
            shape.adjudication_id_bytes,
        )?,
        add(
            add(evidence_bytes, receipt_bytes)?,
            add(
                input.text.len(),
                add(
                    input.agent_id.len(),
                    mul(tenant.len(), DURABLE_TENANT_OCCURRENCES)?,
                )?,
            )?,
        )?,
    )?;
    let wire_upper = add(
        PLAN_FIXED_BYTES,
        add(
            shape.content_json_bytes,
            mul(wire_string_bytes, JSON_STRING_EXPANSION)?,
        )?,
    )?;
    let wal_buffer = wire_upper.min(cognivium_wal::MAX_FRAME_PAYLOAD_BYTES);
    add(scratch_bytes, add(owned, wal_buffer)?)
}

#[allow(clippy::too_many_arguments)]
fn replay_operation_bytes(
    shape: &ScanShape,
    evidence_count: usize,
    evidence_bytes: usize,
    receipt_count: usize,
    receipt_bytes: usize,
    input: ConsolidationInput<'_>,
    scratch_bytes: usize,
) -> Result<usize> {
    let source_slots = mul(input.source_memories.len(), size_of::<MemoryVersionRef>())?;
    let feedback_slots = mul(shape.feedback_count, size_of::<String>())?;
    let adjudication_slots = mul(shape.adjudication_count, size_of::<String>())?;
    let evidence_slots = mul(evidence_count, size_of::<String>())?;
    let receipt_slots = mul(receipt_count, size_of::<String>())?;
    let output = add(
        add(source_slots, shape.source_id_bytes)?,
        add(
            add(
                add(feedback_slots, shape.feedback_id_bytes)?,
                add(adjudication_slots, shape.adjudication_id_bytes)?,
            )?,
            add(
                add(evidence_slots, evidence_bytes)?,
                add(receipt_slots, receipt_bytes)?,
            )?,
        )?,
    )?;
    // Canonical content hashing retains only sorted object-entry references and
    // one scalar encoding at a time. Twice the encoded content plus a fixed
    // envelope conservatively covers that traversal without charging a second
    // content object, expected record or WAL buffer.
    let canonical_scratch = mul(shape.content_json_bytes, 2)?;
    add(
        scratch_bytes,
        add(REPLAY_FIXED_BYTES, add(output, canonical_scratch)?)?,
    )
}

fn sum_string_bytes<'a>(mut values: impl Iterator<Item = &'a str>) -> Result<usize> {
    values.try_fold(0usize, |total, value| add(total, value.len()))
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(planning_overflow)
}

fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(planning_overflow)
}

fn planning_overflow() -> Error {
    Error::Backpressure {
        code: "MEMORY_CONSOLIDATION_MEMORY".into(),
        message: "memory consolidation allocation plan exceeds the address space".into(),
    }
}

fn clone_strings<'a>(
    values: impl Iterator<Item = &'a str>,
    count: usize,
    admission: Option<&MemoryConsolidationAdmission<'_>>,
) -> Result<Vec<String>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(count)
        .map_err(|error| allocation_error(error, admission))?;
    for value in values {
        output.push(clone_string(value, admission)?);
    }
    Ok(output)
}

fn clone_string(
    value: &str,
    admission: Option<&MemoryConsolidationAdmission<'_>>,
) -> Result<String> {
    let mut output = String::new();
    output
        .try_reserve_exact(value.len())
        .map_err(|error| allocation_error(error, admission))?;
    output.push_str(value);
    Ok(output)
}

fn allocation_error(
    error: std::collections::TryReserveError,
    admission: Option<&MemoryConsolidationAdmission<'_>>,
) -> Error {
    admission.map_or_else(
        || Error::Backpressure {
            code: "MEMORY_CONSOLIDATION_MEMORY".into(),
            message: format!("memory consolidation planning allocation failed: {error}"),
        },
        |admission| admission.reject_allocation(&error),
    )
}

fn check_deadline(deadline: Option<(Instant, Duration)>) -> Result<()> {
    if deadline.is_some_and(|(started, limit)| started.elapsed() >= limit) {
        Err(Error::DeadlineExceeded)
    } else {
        Ok(())
    }
}

fn policy_conflict(message: &str) -> Error {
    Error::CodedConflict {
        code: "MEMORY_CONSOLIDATION_POLICY".into(),
        message: message.into(),
    }
}

#[derive(Debug, Default)]
struct ByteCounter {
    bytes: usize,
}

impl Write for ByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("serialized byte count overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
