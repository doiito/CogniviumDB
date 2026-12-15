//! Original ingest data and its transient parent-funded planning ownership.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use std::mem::size_of;

const ALLOCATION_OVERHEAD: usize = 64;
const TREE_ENTRY_UPPER: usize = 512;
// Nine shape rules, one context rule and one Artifact rule can grow Vec to16.
const VIOLATION_CAPACITY_UPPER: usize = 16;

pub(in crate::engine) struct OwnedKnowledgeRecord<D = Option<Deadline>> {
    record: TransactionRecord,
    deadline: D,
    // Refunding a whole ticket must follow destruction of its original data.
    planning: KnowledgeRecordOwnership,
}

impl<D: Copy> OwnedKnowledgeRecord<D> {
    pub(in crate::engine) fn deadline(&self) -> D {
        self.deadline
    }
    pub(in crate::engine) fn into_parts(self) -> (TransactionRecord, D, KnowledgeRecordOwnership) {
        (self.record, self.deadline, self.planning)
    }

    pub(in crate::engine) fn validate_promotion(&self, state: &State) -> Result<()> {
        if state.commit_seq.checked_add(1) != Some(self.record.commit_seq) {
            return Err(Error::Conflict(
                "knowledge promotion original commit parent changed".into(),
            ));
        }
        hook_rules::validate_knowledge_promotion_with_predecessor(
            state,
            &self.record,
            self.planning.predecessor(),
        )
    }

    /// Admit the ordinary endpoint's exact original record copy before cloning.
    /// Size borrowed JSON without allocating another tree; use the same
    /// conservative recursive-allocation bound as bounded authority decoding.
    pub(in crate::engine) fn duplicate_record(
        &self,
        memory: &SharedMemoryBudget,
    ) -> Result<(TransactionRecord, MemoryReservation)> {
        let bytes = crate::wire_json::encoded_len(&self.record)?
            .checked_mul(256)
            .and_then(|bytes| bytes.checked_add(16 * 1024))
            .ok_or_else(overflow)?;
        let owner = memory.reserve(bytes).map_err(|_| Error::Backpressure {
            code: "KNOWLEDGE_PLANNING_MEMORY".into(),
            message: "knowledge record duplicate memory is unavailable".into(),
        })?;
        Ok((self.record.clone(), owner))
    }
}

pub(super) fn own_promotion(
    record: TransactionRecord,
    deadline: Deadline,
    planning: MemoryReservation,
    predecessor: Observation,
    decoder: MemoryReservation,
) -> OwnedKnowledgeRecord<Deadline> {
    OwnedKnowledgeRecord {
        record,
        deadline,
        planning: KnowledgeRecordOwnership::promotion(predecessor, decoder, planning),
    }
}

pub(in crate::engine) fn prepare_owned_knowledge_ingest(
    config: &DatabaseConfig,
    storage: &LocalStorage,
    state: &State,
    memory: &SharedMemoryBudget,
    tenant: &str,
    idempotency_key: &str,
    input: ObservationInput,
) -> Result<OwnedKnowledgeRecord> {
    let bytes = planning_bytes(tenant, idempotency_key, &input)?;
    let planning = memory.reserve(bytes).map_err(|_| Error::Backpressure {
        code: "KNOWLEDGE_PLANNING_MEMORY".into(),
        message: "knowledge ingest planning memory is unavailable".into(),
    })?;
    // Bind data after its owner, including the builder's early-error paths.
    let admitted_input = input;
    let record = prepare_knowledge_ingest(
        config,
        storage,
        state,
        tenant,
        idempotency_key,
        admitted_input,
    )?;
    Ok(OwnedKnowledgeRecord {
        record,
        deadline: None,
        planning: KnowledgeRecordOwnership::ingest(planning),
    })
}

pub(super) fn promotion_planning_bytes(
    tenant: &str,
    key: &str,
    predecessor: &Observation,
    request: &PromotionRequest,
    admission: &KnowledgePromotionAdmission,
) -> Result<usize> {
    // Decoder ownership retains the predecessor. This plan owns the cloned
    // Observation input (no larger capacity than its source) and Claim/Evidence.
    let mut bytes = planning_bytes(tenant, key, &predecessor.input)?;
    for value in [
        &predecessor.id,
        &predecessor.tenant_id,
        &predecessor.idempotency_key,
    ] {
        bytes = add(bytes, mul(string(value, false)?, 3)?)?;
    }
    if let Some(quarantine) = &predecessor.quarantine {
        bytes = add(bytes, string(&quarantine.retention_class, false)?)?;
    }
    bytes = add(
        bytes,
        allocation(mul(
            predecessor.violations.len(),
            size_of::<GateViolation>(),
        )?)?,
    )?;
    for violation in &predecessor.violations {
        for value in [
            &violation.rule_id,
            &violation.reason_code,
            &violation.message,
        ] {
            bytes = add(bytes, string(value, false)?)?;
        }
    }
    bytes = add(bytes, string(&request.reviewer, false)?)?;
    bytes = add(
        bytes,
        cloned_string(add("committed:".len(), request.reason.len())?)?,
    )?;
    bytes = add(bytes, cloned_string("knowledge.promote".len())?)?;
    if let Some(route) = admission
        .event
        .as_ref()
        .and_then(|event| event.route.as_ref())
    {
        bytes = add(bytes, string(route, true)?)?;
    }
    Ok(bytes)
}

fn planning_bytes(tenant: &str, key: &str, input: &ObservationInput) -> Result<usize> {
    let mut bytes = allocation(mul(size_of::<TransactionRecord>(), 2)?)?;
    // Retain the caller's actual allocations, including unused capacities.
    for value in [
        &input.subject,
        &input.predicate,
        &input.text,
        &input.evidence.artifact_uri,
        &input.evidence.content_hash,
        &input.evidence.locator,
    ] {
        bytes = add(bytes, string(value, true)?)?;
    }
    for value in [
        input.context_hash.as_ref(),
        input.evidence.artifact_id.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(bytes, string(value, true)?)?;
    }
    bytes = add(bytes, typed_value(&input.object, true)?)?;
    bytes = add(
        bytes,
        allocation(mul(input.embedding.capacity(), size_of::<f32>())?)?,
    )?;
    bytes = add(bytes, attributes(&input.attributes, true)?)?;
    // The original builder's Claim/Evidence copies coexist with the moved input.
    for value in [
        &input.subject,
        &input.predicate,
        &input.text,
        &input.evidence.artifact_uri,
        &input.evidence.content_hash,
        &input.evidence.locator,
    ] {
        bytes = add(bytes, string(value, false)?)?;
    }
    bytes = add(bytes, typed_value(&input.object, false)?)?;
    bytes = add(
        bytes,
        allocation(mul(mul(input.embedding.len(), size_of::<f32>())?, 2)?)?,
    )?;
    bytes = add(bytes, attributes(&input.attributes, false)?)?;
    if let Some(id) = &input.evidence.artifact_id {
        bytes = add(
            bytes,
            mul(
                add(string(id, false)?, size_of::<ArtifactEvidenceRef>())?,
                2,
            )?,
        )?;
    }
    // Five record tenant fields plus lookup and coordinator identity temporaries.
    bytes = add(bytes, mul(cloned_string(tenant.len())?, 8)?)?;
    bytes = add(bytes, mul(cloned_string(key.len())?, 3)?)?;
    if let Some(hash) = &input.context_hash {
        bytes = add(bytes, string(hash, false)?)?;
    }
    for (kind, copies) in [
        ("observation", 3),
        ("evidence", 2),
        ("claim", 2),
        ("audit", 1),
        ("outbox", 1),
    ] {
        let len = add(add(tenant.len(), kind.len())?, 41)?;
        bytes = add(bytes, mul(cloned_string(len)?, copies)?)?;
    }
    for len in [
        "knowledge.ingest".len(),
        "api-client".len(),
        "claim.verified".len(),
        "ReviewRequired".len(),
        "ReviewRequired".len(),
        "rejected".len(),
    ] {
        bytes = add(bytes, cloned_string(len)?)?;
    }
    // Audit object IDs and Claim evidence IDs each own their one-element Vec.
    bytes = add(bytes, mul(allocation(mul(size_of::<String>(), 2)?)?, 2)?)?;
    let violation = add(
        size_of::<GateViolation>(),
        add(
            add(cloned_string(64)?, cloned_string(64)?)?,
            cloned_string(128)?,
        )?,
    )?;
    add(
        bytes,
        allocation(mul(VIOLATION_CAPACITY_UPPER, violation)?)?,
    )
}

fn attributes(values: &BTreeMap<String, serde_json::Value>, retained: bool) -> Result<usize> {
    values
        .iter()
        .try_fold(ALLOCATION_OVERHEAD, |total, (key, value)| {
            add(
                total,
                add(
                    TREE_ENTRY_UPPER,
                    add(string(key, retained)?, json(value, retained)?)?,
                )?,
            )
        })
}

fn typed_value(value: &TypedValue, retained: bool) -> Result<usize> {
    match value {
        TypedValue::String(value) | TypedValue::Resource(value) => string(value, retained),
        TypedValue::Json(value) => json(value, retained),
        TypedValue::Integer(_) | TypedValue::Float(_) | TypedValue::Boolean(_) => Ok(0),
    }
}

fn json(value: &serde_json::Value, retained: bool) -> Result<usize> {
    if retained {
        cognivium_semantic::json_value_retained_bytes(value)
    } else {
        cognivium_semantic::json_value_cloned_retained_bytes(value)
    }
    .map_err(semantic_error)
}

fn string(value: &String, retained: bool) -> Result<usize> {
    if retained {
        allocation(value.capacity())
    } else {
        cloned_string(value.len())
    }
}
fn cloned_string(len: usize) -> Result<usize> {
    allocation(mul(len, 2)?)
}
fn allocation(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(bytes, ALLOCATION_OVERHEAD)
    }
}
fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(overflow)
}
fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(overflow)
}
fn overflow() -> Error {
    Error::InvalidInput("knowledge ingest planning memory overflows".into())
}

#[cfg(test)]
mod ordinary_tests;
#[cfg(test)]
mod tests;
