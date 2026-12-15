//! Bounded fixed-snapshot ProjectionSet execution shared by online build and replay proof.
use std::mem::size_of;

use cognivium_common::{
    MemoryReservation, SharedMemoryBudget, StableError, stream_io::DigestWriter,
};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const OWNED_STRING_OVERHEAD_BYTES: usize = 64;
const DURABLE_ROW_ENVELOPE_BYTES: usize = 4_096;
const DURABLE_BUILD_ENVELOPE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct SnapshotProjectionPlan<'a> {
    document: &'a SemanticDocumentRecord,
    ontology: Option<&'a CompiledOntology>,
    execution: cognivium_semantic::ProjectionExecutionPlan,
}

#[derive(Debug, Default)]
pub(super) struct ProjectionBuildMemory {
    _semantic_rows: Vec<MemoryReservation>,
    _typed_rows: Option<MemoryReservation>,
}

mod record_memory;
pub(super) use record_memory::{ProjectionRecordMemory, reserve_record_envelope};

#[derive(Debug)]
pub(super) struct ProjectionBuildOutput {
    rows: Vec<TypedProjectionRecord>,
    failure_count: usize,
    digest_memory_bytes: usize,
    proof_memory_bytes: usize,
    memory: ProjectionBuildMemory,
}

#[derive(Debug)]
pub(super) struct ProjectionBuildApplyProof {
    record_digest: [u8; 32],
    record_bytes: u64,
}

#[derive(Debug)]
pub(super) struct ProjectionDurablePayloadAdmission {
    record_bytes: usize,
    copies: usize,
    _owner: MemoryReservation,
}

pub(super) struct ProjectionBuildRecordInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub actor: &'a str,
    pub projection_set_id: &'a str,
    pub generation: u64,
    pub snapshot_seq: u64,
    pub commit_seq: u64,
    pub committed_at: TimestampMillis,
    pub rows: Vec<TypedProjectionRecord>,
    pub failure_count: usize,
    pub result_digest: String,
    pub event: Option<OutboxHookRoute>,
}

impl ProjectionBuildApplyProof {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let (record_digest, record_bytes) = management_record_binding(record)?;
        if self.record_digest != record_digest || self.record_bytes != record_bytes {
            return Err(corrupt_message(
                "ProjectionSet apply proof does not match its pre-WAL record",
            ));
        }
        Ok(())
    }

    pub(super) fn record_bytes(&self) -> Result<usize> {
        usize::try_from(self.record_bytes)
            .map_err(|_| Error::InvalidInput("ProjectionSet record byte count overflows".into()))
    }
}

impl ProjectionDurablePayloadAdmission {
    pub(super) fn validate(
        &self,
        proof: &ProjectionBuildApplyProof,
        expected_copies: usize,
    ) -> Result<()> {
        if self.record_bytes != proof.record_bytes()? || self.copies != expected_copies {
            return Err(corrupt_message(
                "ProjectionSet durable payload admission does not match its record proof",
            ));
        }
        Ok(())
    }
}

impl ProjectionBuildOutput {
    pub(super) fn rows(&self) -> &[TypedProjectionRecord] {
        &self.rows
    }

    pub(super) const fn failure_count(&self) -> usize {
        self.failure_count
    }

    pub(super) const fn proof_memory_bytes(&self) -> usize {
        self.proof_memory_bytes
    }

    pub(super) fn result_digest(
        &self,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<String> {
        projection_result_digest_with_memory(&self.rows, self.digest_memory_bytes, deadline, memory)
    }

    pub(super) fn into_parts(self) -> (Vec<TypedProjectionRecord>, usize, ProjectionBuildMemory) {
        (self.rows, self.failure_count, self.memory)
    }

    fn failed(failure_count: usize, project_memory_bytes: usize) -> Result<Self> {
        let digest_memory_bytes = projection_result_digest_memory_bytes(&[])?;
        Ok(Self {
            rows: Vec::new(),
            failure_count,
            digest_memory_bytes,
            proof_memory_bytes: project_memory_bytes.max(digest_memory_bytes),
            memory: ProjectionBuildMemory::default(),
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn project_snapshot(
    state: &State,
    tenant: &str,
    projection_set_id: &str,
    projection_generation: u64,
    compiled: &CompiledProjectionSet,
    system_from: u64,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionBuildOutput> {
    deadline.check().map_err(semantic_error)?;
    let document_count = state
        .semantic
        .semantic_documents
        .values()
        .filter(|document| document.tenant_id == tenant && !document.deleted)
        .count();
    if document_count == 0 {
        return ProjectionBuildOutput::failed(0, 0);
    }

    let planning_bytes = add_size(
        ALLOCATION_OVERHEAD_BYTES * 2,
        multiply_size(
            document_count,
            size_of::<&SemanticDocumentRecord>() + size_of::<SnapshotProjectionPlan<'_>>(),
            "ProjectionSet snapshot plan memory overflows",
        )?,
        "ProjectionSet snapshot plan memory overflows",
    )?;
    let _planning_owner = reserve_build_memory(memory, planning_bytes)?;
    let mut documents = Vec::with_capacity(document_count);
    documents.extend(
        state
            .semantic
            .semantic_documents
            .values()
            .filter(|document| document.tenant_id == tenant && !document.deleted),
    );
    documents.sort_unstable_by(|left, right| left.id.cmp(&right.id));

    let limits = SemanticLimits::default();
    let maximum_rows_wire_bytes = cognivium_wal::MAX_FRAME_PAYLOAD_BYTES
        .checked_sub(DURABLE_BUILD_ENVELOPE_BYTES)
        .ok_or_else(|| Error::InvalidInput("ProjectionSet WAL frame limit is invalid".into()))?;
    let mut plans = Vec::with_capacity(document_count);
    let mut failure_count = 0_usize;
    let mut total_rows = 0_usize;
    let mut total_values = 0_usize;
    let mut total_retained_bytes = 0_usize;
    let mut maximum_transient_bytes = 0_usize;
    let mut maximum_planning_bytes = 0_usize;
    let mut durable_wire_upper_bytes = 2_usize;

    for document in documents {
        deadline.check().map_err(semantic_error)?;
        maximum_planning_bytes = maximum_planning_bytes.max(
            cognivium_semantic::projection_planning_memory_bytes(&document.processed)
                .map_err(projection_execution_error)?,
        );
        let ontology = match (&document.ontology_id, document.ontology_generation) {
            (Some(ontology_id), Some(generation)) => Some(
                state
                    .semantic
                    .compiled_ontologies
                    .get(&(tenant.to_owned(), ontology_id.clone(), generation))
                    .ok_or_else(|| {
                        corrupt_message(
                            "semantic document Ontology program is missing during projection build",
                        )
                    })?,
            ),
            (None, None) => None,
            _ => {
                return Err(corrupt_message(
                    "semantic document Ontology identity is incomplete during projection build",
                ));
            }
        };
        let execution = match cognivium_semantic::plan_projection_execution(
            &document.processed,
            ontology,
            compiled,
            limits,
            maximum_rows_wire_bytes,
            deadline,
            memory,
        ) {
            Ok(plan) => plan,
            Err(error) if error.code == "PROJECTION_FAILED" => {
                failure_count = failure_count.checked_add(1).ok_or_else(|| {
                    Error::InvalidInput("projection failure count overflow".into())
                })?;
                continue;
            }
            Err(error) => return Err(projection_execution_error(error)),
        };
        total_rows = add_size(
            total_rows,
            execution.rows(),
            "ProjectionSet shadow row count overflows",
        )?;
        total_values = add_size(
            total_values,
            execution.extracted_values(),
            "ProjectionSet extracted value count overflows",
        )?;
        total_retained_bytes = add_size(
            total_retained_bytes,
            execution.retained_bytes(),
            "ProjectionSet retained memory overflows",
        )?;
        maximum_transient_bytes =
            maximum_transient_bytes.max(execution.planning_bytes().max(execution.scratch_bytes()));
        durable_wire_upper_bytes = add_size(
            durable_wire_upper_bytes,
            projection_record_wire_upper(tenant, projection_set_id, document, &execution)?,
            "ProjectionSet durable payload bound overflows",
        )?;
        plans.push(SnapshotProjectionPlan {
            document,
            ontology,
            execution,
        });
    }

    if total_rows > 10_000 {
        return Err(Error::InvalidInput(
            "ProjectionSet shadow row budget exceeded".into(),
        ));
    }
    if total_values > limits.max_values {
        return Err(Error::InvalidInput(
            "ProjectionSet extracted value budget exceeded".into(),
        ));
    }
    if durable_wire_upper_bytes > maximum_rows_wire_bytes {
        return Err(Error::InvalidInput(
            "ProjectionSet shadow result cannot fit one WAL frame".into(),
        ));
    }
    if failure_count > 0 {
        return ProjectionBuildOutput::failed(
            failure_count,
            add_size(
                planning_bytes,
                maximum_planning_bytes,
                "ProjectionSet proof memory overflows",
            )?,
        );
    }

    let typed_rows_bytes = projection_wrapper_memory_bound(tenant, projection_set_id, &plans)?;
    let execution_bytes = add_size(
        add_size(
            total_retained_bytes,
            typed_rows_bytes,
            "ProjectionSet execution memory overflows",
        )?,
        maximum_transient_bytes,
        "ProjectionSet execution memory overflows",
    )?;
    let execution_owner = reserve_build_memory(memory, execution_bytes)?;
    let execution_memory = execution_owner.into_prepaid_budget();
    let typed_rows_owner = execution_memory
        .reserve(typed_rows_bytes)
        .map_err(projection_memory_error)?;
    let mut rows = Vec::with_capacity(total_rows);
    let mut semantic_rows = Vec::with_capacity(plans.len());
    for plan in plans {
        deadline.check().map_err(semantic_error)?;
        let projected = plan
            .execution
            .execute(
                &plan.document.processed,
                plan.ontology,
                compiled,
                limits,
                deadline,
                &execution_memory,
            )
            .map_err(projection_execution_error)?;
        let (projected, owner) = projected.into_parts();
        rows.extend(projected.into_iter().map(|row| TypedProjectionRecord {
            tenant_id: tenant.to_owned(),
            semantic_document_id: plan.document.id.clone(),
            semantic_document_version: plan.document.version,
            projection_set_id: projection_set_id.to_owned(),
            projection_generation,
            row,
            system_from,
            system_to: None,
        }));
        semantic_rows.push(owner);
    }
    rows.sort_unstable_by(|left, right| {
        left.row
            .row_id
            .cmp(&right.row.row_id)
            .then_with(|| left.semantic_document_id.cmp(&right.semantic_document_id))
            .then_with(|| {
                left.semantic_document_version
                    .cmp(&right.semantic_document_version)
            })
            .then_with(|| left.row.canonical_node_id.cmp(&right.row.canonical_node_id))
            .then_with(|| left.row.rule_id.cmp(&right.row.rule_id))
    });
    let digest_memory_bytes = projection_result_digest_memory_bytes(&rows)?;
    let project_memory_bytes = add_size(
        planning_bytes,
        maximum_planning_bytes.max(execution_bytes),
        "ProjectionSet proof memory overflows",
    )?;
    let retained_digest_peak = add_size(
        execution_bytes,
        digest_memory_bytes,
        "ProjectionSet proof memory overflows",
    )?;
    Ok(ProjectionBuildOutput {
        rows,
        failure_count: 0,
        digest_memory_bytes,
        proof_memory_bytes: project_memory_bytes.max(retained_digest_peak),
        memory: ProjectionBuildMemory {
            _semantic_rows: semantic_rows,
            _typed_rows: Some(typed_rows_owner),
        },
    })
}

pub(super) fn prepare_projection_build_apply_proof(
    state: &State,
    record: &ManagementRecord,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionBuildApplyProof> {
    let ManagementOperation::BuildProjectionSet {
        projection_set_id,
        generation,
        snapshot_seq,
        rows,
        failure_count,
        result_digest,
    } = &record.operation
    else {
        return Err(corrupt_message(
            "ProjectionSet pre-WAL proof requires a build operation",
        ));
    };
    deadline.check().map_err(semantic_error)?;
    if *snapshot_seq != state.commit_seq {
        return Err(corrupt_message(
            "ProjectionSet build snapshot does not match durable head",
        ));
    }
    let key = (
        record.tenant_id.clone(),
        projection_set_id.clone(),
        *generation,
    );
    let compiled = state
        .semantic
        .compiled_projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
    if state
        .semantic
        .projection_sets
        .get(&key)
        .is_none_or(|value| value.status != ProjectionGenerationStatus::Registered)
    {
        return Err(corrupt_message(
            "ProjectionSet build target is not registered",
        ));
    }
    let expected = project_snapshot(
        state,
        &record.tenant_id,
        projection_set_id,
        *generation,
        compiled,
        record.commit_seq,
        deadline,
        memory,
    )?;
    if expected.failure_count() != *failure_count
        || projection_result_digest_bounded(expected.rows(), deadline, memory)? != *result_digest
        || projection_result_digest_bounded(rows, deadline, memory)? != *result_digest
        || (*failure_count != 0 && !rows.is_empty())
    {
        return Err(corrupt_message(
            "ProjectionSet build proof does not match canonical snapshot",
        ));
    }
    deadline.check().map_err(semantic_error)?;
    let (record_digest, record_bytes) = management_record_binding(record)?;
    Ok(ProjectionBuildApplyProof {
        record_digest,
        record_bytes,
    })
}

pub(super) fn reserve_projection_durable_payload(
    proof: &ProjectionBuildApplyProof,
    copies: usize,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionDurablePayloadAdmission> {
    if copies == 0 {
        return Err(corrupt_message(
            "ProjectionSet durable payload admission requires at least one copy",
        ));
    }
    let record_bytes = proof.record_bytes()?;
    let bytes = multiply_size(
        record_bytes,
        copies,
        "ProjectionSet durable payload memory overflows",
    )?;
    let owner = reserve_build_memory(memory, bytes)?;
    Ok(ProjectionDurablePayloadAdmission {
        record_bytes,
        copies,
        _owner: owner,
    })
}

pub(super) fn projection_set_build_record(
    input: ProjectionBuildRecordInput<'_>,
) -> ManagementRecord {
    ManagementRecord {
        format_version: if input.event.is_some() { 9 } else { 1 },
        commit_seq: input.commit_seq,
        committed_at: input.committed_at,
        tenant_id: input.tenant.to_owned(),
        idempotency_key: input.idempotency_key.to_owned(),
        operation: ManagementOperation::BuildProjectionSet {
            projection_set_id: input.projection_set_id.to_owned(),
            generation: input.generation,
            snapshot_seq: input.snapshot_seq,
            rows: input.rows,
            failure_count: input.failure_count,
            result_digest: input.result_digest,
        },
        audit: AuditEvent {
            id: resource_id(input.tenant, "audit"),
            tenant_id: input.tenant.to_owned(),
            action: "projection_set.build".into(),
            subject: input.actor.to_owned(),
            object_ids: vec![input.projection_set_id.to_owned()],
            outcome: "committed".into(),
            timestamp: input.committed_at,
            commit_seq: input.commit_seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(input.tenant, "outbox"),
            tenant_id: input.tenant.to_owned(),
            event_type: "projection_set.built".into(),
            aggregate_id: input.projection_set_id.to_owned(),
            commit_seq: input.commit_seq,
            created_at: input.committed_at,
            hook: input.event,
        },
    }
}

pub(super) fn validate_projection_set_build_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::BuildProjectionSet {
        projection_set_id,
        generation,
        snapshot_seq,
        rows,
        failure_count,
        result_digest,
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet build requires a build operation".into(),
        ));
    };
    let expected_commit = snapshot_seq.checked_add(1);
    let digest = result_digest.strip_prefix("blake3:");
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (9, Some(_))
    );
    if !supported_event_pair
        || record.tenant_id.trim().is_empty()
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || projection_set_id.trim().is_empty()
        || *generation == 0
        || expected_commit != Some(record.commit_seq)
        || (*failure_count != 0 && !rows.is_empty())
        || digest.is_none_or(|value| {
            value.len() != 64
                || !value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "projection_set.build"
        || record.audit.subject.trim().is_empty()
        || record.audit.object_ids.as_slice() != std::slice::from_ref(projection_set_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "projection_set.built"
        || record.outbox.aggregate_id.as_str() != projection_set_id.as_str()
    {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet build envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

pub(super) fn projection_result_digest_bounded(
    rows: &[TypedProjectionRecord],
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<String> {
    let memory_bytes = projection_result_digest_memory_bytes(rows)?;
    projection_result_digest_with_memory(rows, memory_bytes, deadline, memory)
}

fn projection_result_digest_with_memory(
    rows: &[TypedProjectionRecord],
    memory_bytes: usize,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<String> {
    if projection_result_digest_memory_bytes(rows)? != memory_bytes {
        return Err(corrupt_message(
            "ProjectionSet digest memory plan does not match its rows",
        ));
    }
    deadline.check().map_err(semantic_error)?;
    let _owner = reserve_build_memory(memory, memory_bytes)?;
    deadline.check().map_err(semantic_error)?;
    let value = serde_json::to_value(rows)?;
    deadline.check().map_err(semantic_error)?;
    let digest = canonical_json_digest(&value, derived_result_limits()).map_err(semantic_error)?;
    deadline.check().map_err(semantic_error)?;
    Ok(digest_string(&digest))
}

fn projection_result_digest_memory_bytes(rows: &[TypedProjectionRecord]) -> Result<usize> {
    let retained = typed_projection_rows_retained_bytes(rows)?;
    add_size(
        ALLOCATION_OVERHEAD_BYTES,
        multiply_size(retained, 2, "ProjectionSet digest memory overflows")?,
        "ProjectionSet digest memory overflows",
    )
}

fn management_record_binding(record: &ManagementRecord) -> Result<([u8; 32], u64)> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(writer.finish())
}

pub(super) fn typed_projection_rows_retained_bytes(
    rows: &[TypedProjectionRecord],
) -> Result<usize> {
    let mut bytes = ALLOCATION_OVERHEAD_BYTES;
    for record in rows {
        bytes = add_size(
            bytes,
            typed_projection_record_clone_bytes(record)?,
            "ProjectionSet State memory overflows",
        )?;
    }
    Ok(bytes)
}

fn projection_wrapper_memory_bound(
    tenant: &str,
    projection_set_id: &str,
    plans: &[SnapshotProjectionPlan<'_>],
) -> Result<usize> {
    let mut bytes = add_size(
        ALLOCATION_OVERHEAD_BYTES * 2,
        multiply_size(
            plans.len(),
            size_of::<MemoryReservation>(),
            "ProjectionSet result owner memory overflows",
        )?,
        "ProjectionSet result owner memory overflows",
    )?;
    for plan in plans {
        let per_row = typed_projection_wrapper_bytes(tenant, projection_set_id, &plan.document.id)?;
        bytes = add_size(
            bytes,
            multiply_size(
                plan.execution.rows(),
                per_row,
                "ProjectionSet typed row memory overflows",
            )?,
            "ProjectionSet typed row memory overflows",
        )?;
    }
    Ok(bytes)
}

pub(super) fn typed_projection_record_clone_bytes(record: &TypedProjectionRecord) -> Result<usize> {
    add_size(
        typed_projection_wrapper_bytes(
            &record.tenant_id,
            &record.projection_set_id,
            &record.semantic_document_id,
        )?,
        cognivium_semantic::projected_row_retained_bytes(&record.row).map_err(semantic_error)?,
        "ProjectionSet State row memory overflows",
    )
}

fn typed_projection_wrapper_bytes(
    tenant: &str,
    projection_set_id: &str,
    semantic_document_id: &str,
) -> Result<usize> {
    let mut bytes = size_of::<TypedProjectionRecord>()
        .checked_mul(2)
        .ok_or_else(|| Error::InvalidInput("ProjectionSet typed row memory overflows".into()))?;
    for value in [tenant, projection_set_id, semantic_document_id] {
        bytes = add_size(
            bytes,
            add_size(
                value.len(),
                OWNED_STRING_OVERHEAD_BYTES,
                "ProjectionSet typed row string memory overflows",
            )?,
            "ProjectionSet typed row memory overflows",
        )?;
    }
    Ok(bytes)
}

fn projection_record_wire_upper(
    tenant: &str,
    projection_set_id: &str,
    document: &SemanticDocumentRecord,
    execution: &cognivium_semantic::ProjectionExecutionPlan,
) -> Result<usize> {
    let string_bytes = add_size(
        add_size(
            tenant.len(),
            projection_set_id.len(),
            "ProjectionSet durable string bound overflows",
        )?,
        document.id.len(),
        "ProjectionSet durable string bound overflows",
    )?;
    let escaped_strings = multiply_size(
        string_bytes,
        6,
        "ProjectionSet durable string bound overflows",
    )?;
    let wrapper = add_size(
        DURABLE_ROW_ENVELOPE_BYTES,
        escaped_strings,
        "ProjectionSet durable row bound overflows",
    )?;
    add_size(
        execution.encoded_upper_bytes(),
        multiply_size(
            execution.rows(),
            wrapper,
            "ProjectionSet durable payload bound overflows",
        )?,
        "ProjectionSet durable payload bound overflows",
    )
}

fn reserve_build_memory(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(projection_memory_error)
}

fn projection_execution_error(error: StableError) -> Error {
    match error.code.as_str() {
        "PROJECTION_MEMORY" => projection_memory_error(error),
        "PROJECTION_MEMORY_PLAN" => corrupt_message(error.message),
        _ => semantic_error(error),
    }
}

fn projection_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "PROJECTION_MEMORY".into(),
        message: error.message,
    }
}

fn add_size(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

fn multiply_size(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Mutex, time::Duration};

    use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
    use cognivium_retention_catalog::RetentionCatalogLimits;
    use cognivium_semantic::compile_projection;

    use super::*;

    static BUILD_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn projection(required_name: bool) -> CompiledProjectionSet {
        compile_projection(
            &serde_json::json!({"rules": [{
                "rule_id": "person-v1",
                "target_type": "urn:type:Person",
                "target_kind": "entity",
                "fields": [
                    {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                    {"source": "urn:name", "target": "name", "datatype": "string", "cardinality": "one", "required": required_name}
                ]
            }]}),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    fn semantic_document(include_name: bool) -> SemanticDocumentRecord {
        let mut node = serde_json::json!({
            "@id": "urn:person:ada",
            "@type": ["urn:type:Person"]
        });
        if include_name {
            node.as_object_mut()
                .unwrap()
                .insert("urn:name".into(), serde_json::json!([{"@value": "Ada"}]));
        }
        SemanticDocumentRecord {
            id: "document-1".into(),
            tenant_id: "tenant-a".into(),
            source_document: node.clone(),
            context_hash: "context".into(),
            context_generation: 1,
            processed: ProcessedDocument {
                profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
                context_digest: Digest::blake3(b"context"),
                expanded: node.clone(),
                canonical_json: "canonical".into(),
                dataset_digest: Digest::blake3(b"dataset"),
                flattened: vec![node],
            },
            shape_generations: BTreeMap::new(),
            ontology_id: None,
            ontology_generation: None,
            ontology_digest: None,
            projection_set_id: None,
            projection_generation: None,
            projection_digest: None,
            projection_status: SemanticProjectionStatus::NotRequested,
            projection_error_code: None,
            version: 1,
            system_from: 1,
            system_to: None,
            deleted: false,
        }
    }

    fn state_with_document(include_name: bool) -> State {
        let document = semantic_document(include_name);
        let mut state = State::default();
        state
            .semantic
            .semantic_documents
            .insert(document.id.clone(), document);
        state
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    fn registered_state() -> (State, CompiledProjectionSet) {
        let compiled = projection(true);
        let mut state = state_with_document(true);
        state.commit_seq = 1;
        let key = ("tenant-a".into(), "people-view".into(), 1);
        state.semantic.projection_sets.insert(
            key.clone(),
            ProjectionSetRecord {
                projection_set_id: "people-view".into(),
                tenant_id: "tenant-a".into(),
                document: serde_json::json!({"rules": []}),
                content_hash: "content".into(),
                compiled_digest: "compiled".into(),
                processing_profile: cognivium_semantic::PROJECTION_PROFILE.into(),
                generation: 1,
                registered_at: 1,
                status: ProjectionGenerationStatus::Registered,
                build_snapshot: None,
                row_count: 0,
                failure_count: 0,
                result_digest: None,
            },
        );
        state
            .semantic
            .compiled_projection_sets
            .insert(key, compiled.clone());
        (state, compiled)
    }

    #[test]
    fn snapshot_build_admits_exact_memory_and_does_not_reclassify_pressure() {
        let _test_guard = BUILD_TEST_LOCK.lock().unwrap();
        let state = state_with_document(true);
        let projection = projection(true);
        let generous = SharedMemoryBudget::new(16 * 1024 * 1024);
        let output = project_snapshot(
            &state,
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &generous,
        )
        .unwrap();
        assert_eq!(output.failure_count(), 0);
        assert_eq!(output.rows().len(), 1);
        let build_bytes = generous.usage().peak;
        let expected_digest = output.result_digest(deadline(), &generous).unwrap();
        let exact_bytes = generous.usage().peak;
        assert_eq!(output.proof_memory_bytes(), exact_bytes);
        assert!(exact_bytes > 1);
        assert!(generous.usage().used > 0);
        let digest_memory_bytes = output.digest_memory_bytes;
        let digest_short = SharedMemoryBudget::new(digest_memory_bytes - 1);
        let error =
            projection_result_digest_bounded(output.rows(), deadline(), &digest_short).unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(digest_short.usage().used, 0);
        drop(output);
        assert_eq!(generous.usage().used, 0);

        let insufficient = SharedMemoryBudget::new(build_bytes - 1);
        let error = project_snapshot(
            &state,
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &insufficient,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(insufficient.usage().used, 0);

        let exact = SharedMemoryBudget::new(exact_bytes);
        let output = project_snapshot(
            &state,
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &exact,
        )
        .unwrap();
        assert_eq!(
            output.result_digest(deadline(), &exact).unwrap(),
            expected_digest
        );
        assert!(exact.usage().peak <= exact_bytes);
        drop(output);
        assert_eq!(exact.usage().used, 0);

        let failed_memory = SharedMemoryBudget::new(exact_bytes);
        let failed = project_snapshot(
            &state_with_document(false),
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &failed_memory,
        )
        .unwrap();
        assert_eq!(failed.failure_count(), 1);
        assert!(failed.rows().is_empty());
        assert_eq!(failed_memory.usage().used, 0);

        let mut corrupt = state_with_document(true);
        let document = corrupt
            .semantic
            .semantic_documents
            .get_mut("document-1")
            .unwrap();
        document.ontology_id = Some("missing".into());
        document.ontology_generation = Some(1);
        let error = project_snapshot(
            &corrupt,
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &SharedMemoryBudget::new(exact_bytes),
        )
        .unwrap_err();
        assert!(matches!(error, Error::Corruption { .. }));
    }

    #[test]
    fn projection_rows_keep_catalog_charge_after_build_owner_is_released() {
        let _test_guard = BUILD_TEST_LOCK.lock().unwrap();
        let parent = SharedMemoryBudget::new(32 * 1024 * 1024);
        let limits = RetentionCatalogLimits::default();
        let mut state = State::for_retention_recovery(
            &parent,
            limits,
            4 * 1024 * 1024,
            cognivium_hook_ir::TrustedKeys::default(),
            None,
        )
        .unwrap();
        let document = semantic_document(true);
        state
            .semantic
            .semantic_documents
            .insert(document.id.clone(), document);
        let baseline = parent.usage().used;
        let output = project_snapshot(
            &state,
            "tenant-a",
            "people-view",
            1,
            &projection(true),
            2,
            deadline(),
            &parent,
        )
        .unwrap();
        let expected_resident = typed_projection_rows_retained_bytes(output.rows()).unwrap();
        let admission = state
            .semantic
            .prepare_projection_rows_admission("tenant-a", "people-view", 1, output.rows())
            .unwrap()
            .unwrap();
        let (mut rows, failures, build_memory) = output.into_parts();
        assert_eq!(failures, 0);
        state
            .semantic
            .install_projection_rows_admission(admission)
            .unwrap();
        state.semantic.projection_rows.append(&mut rows);
        drop(build_memory);
        assert_eq!(parent.usage().used, baseline + expected_resident);

        let key = ("tenant-a".into(), "people-view".into(), 1);
        state.semantic.projection_sets.insert(
            key.clone(),
            ProjectionSetRecord {
                projection_set_id: "people-view".into(),
                tenant_id: "tenant-a".into(),
                document: serde_json::json!({"rules": []}),
                content_hash: "content".into(),
                compiled_digest: "compiled".into(),
                processing_profile: cognivium_semantic::PROJECTION_PROFILE.into(),
                generation: 1,
                registered_at: 1,
                status: ProjectionGenerationStatus::Active,
                build_snapshot: Some(1),
                row_count: 1,
                failure_count: 0,
                result_digest: Some("digest".into()),
            },
        );
        state
            .semantic
            .active_projection_sets
            .insert(("tenant-a".into(), "people-view".into()), 1);
        let mut delta_document = semantic_document(true);
        delta_document.projection_set_id = Some("people-view".into());
        delta_document.projection_generation = Some(1);
        delta_document.projection_status = SemanticProjectionStatus::Succeeded;
        delta_document.system_from = 3;
        let mut delta_rows = state.semantic.projection_rows.clone();
        for row in &mut delta_rows {
            row.system_from = 3;
        }
        let delta_bytes = typed_projection_rows_retained_bytes(&delta_rows).unwrap();
        let before_delta = parent.usage().used;
        let available = parent.usage().limit - before_delta;
        let pressure = parent.reserve(available - delta_bytes + 1).unwrap();
        let error = state
            .semantic
            .prepare_projection_rows_delta_admission("tenant-a", &delta_document, &delta_rows, 3)
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(parent.usage().used, parent.usage().limit - delta_bytes + 1);
        drop(pressure);
        assert_eq!(parent.usage().used, before_delta);
        let delta_admission = state
            .semantic
            .prepare_projection_rows_delta_admission("tenant-a", &delta_document, &delta_rows, 3)
            .unwrap()
            .unwrap();
        delta_admission
            .validate("tenant-a", &delta_document, &delta_rows, 3)
            .unwrap();
        assert!(
            delta_admission
                .validate("tenant-a", &delta_document, &delta_rows, 4)
                .is_err()
        );
        let mut wrong_generation = delta_document.clone();
        wrong_generation.projection_generation = Some(2);
        assert!(
            delta_admission
                .validate("tenant-a", &wrong_generation, &delta_rows, 3)
                .is_err()
        );
        state
            .semantic
            .install_projection_rows_delta_admission(delta_admission);
        state.semantic.projection_rows.append(&mut delta_rows);
        assert_eq!(parent.usage().used, before_delta + delta_bytes);
        assert_eq!(
            state
                .semantic
                .projection_row_memory_bytes("tenant-a", "people-view", 1),
            expected_resident + delta_bytes
        );
        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn pre_wal_apply_proof_binds_every_durable_record_byte() {
        let _test_guard = BUILD_TEST_LOCK.lock().unwrap();
        let (state, projection) = registered_state();
        let build_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let output = project_snapshot(
            &state,
            "tenant-a",
            "people-view",
            1,
            &projection,
            2,
            deadline(),
            &build_memory,
        )
        .unwrap();
        let proof_memory_bytes = output.proof_memory_bytes();
        let result_digest = output.result_digest(deadline(), &build_memory).unwrap();
        let (rows, failure_count, build_owner) = output.into_parts();
        let record = ManagementRecord {
            format_version: 9,
            commit_seq: 2,
            committed_at: 2,
            tenant_id: "tenant-a".into(),
            idempotency_key: "projection-build".into(),
            operation: ManagementOperation::BuildProjectionSet {
                projection_set_id: "people-view".into(),
                generation: 1,
                snapshot_seq: 1,
                rows,
                failure_count,
                result_digest,
            },
            audit: AuditEvent {
                id: "audit".into(),
                tenant_id: "tenant-a".into(),
                action: "projection_set.build".into(),
                subject: "schema-admin".into(),
                object_ids: vec!["people-view".into()],
                outcome: "committed".into(),
                timestamp: 2,
                commit_seq: 2,
                hook: None,
            },
            outbox: OutboxEvent {
                id: "outbox".into(),
                tenant_id: "tenant-a".into(),
                event_type: "projection_set.built".into(),
                aggregate_id: "people-view".into(),
                commit_seq: 2,
                created_at: 2,
                hook: Some(OutboxHookRoute {
                    stamp: cognivium_hook_ir::RuleStamp {
                        generation: 9,
                        digest: [9; 32],
                    },
                    route: Some("projection-build-index".into()),
                }),
            },
        };
        validate_projection_set_build_envelope(&record).unwrap();
        let proof_memory = SharedMemoryBudget::new(proof_memory_bytes);
        let proof =
            prepare_projection_build_apply_proof(&state, &record, deadline(), &proof_memory)
                .unwrap();
        proof.validate(&record).unwrap();
        assert_eq!(proof_memory.usage().used, 0);
        let payload_bytes = proof.record_bytes().unwrap() * 2;
        let payload_memory = SharedMemoryBudget::new(payload_bytes);
        let payload = reserve_projection_durable_payload(&proof, 2, &payload_memory).unwrap();
        payload.validate(&proof, 2).unwrap();
        assert_eq!(payload_memory.usage().used, payload_bytes);
        drop(payload);
        assert_eq!(payload_memory.usage().used, 0);
        let payload_short = SharedMemoryBudget::new(payload_bytes - 1);
        assert!(matches!(
            reserve_projection_durable_payload(&proof, 2, &payload_short),
            Err(Error::Backpressure { ref code, .. }) if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(payload_short.usage().used, 0);

        let mut route_tampered = record.clone();
        route_tampered.outbox.hook.as_mut().unwrap().route =
            Some("forged-projection-build-index".into());
        assert!(proof.validate(&route_tampered).is_err());
        let mut tampered = record;
        let ManagementOperation::BuildProjectionSet { rows, .. } = &mut tampered.operation else {
            unreachable!()
        };
        rows[0].system_from += 1;
        assert!(proof.validate(&tampered).is_err());
        drop(build_owner);
        assert_eq!(build_memory.usage().used, 0);
    }

    #[test]
    fn projection_activation_rejects_stale_snapshots_and_binds_its_envelope() {
        let _test_guard = BUILD_TEST_LOCK.lock().unwrap();
        let (mut state, compiled) = registered_state();
        state.commit_seq = 4;
        let key = ("tenant-a".into(), "people-view".into(), 1);
        let target = state.semantic.projection_sets.get_mut(&key).unwrap();
        target.status = ProjectionGenerationStatus::Ready;
        target.build_snapshot = Some(1);
        target.result_digest = Some(format!("blake3:{}", "0".repeat(64)));
        let request = ProjectionSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = || Deadline::after(Duration::from_secs(2));
        let plan = crate::engine::semantic::prepare_projection_set_activation(
            &state,
            "tenant-a",
            "people-view",
            "projection-activate",
            &request,
            deadline(),
            None,
            &memory,
        )
        .unwrap();
        let (record, operation_admission) = plan
            .into_record(
                "tenant-a",
                "people-view",
                "projection-activate",
                &request,
                5,
                None,
            )
            .unwrap();
        assert_eq!(record.commit_seq, 5);
        crate::engine::semantic::validate_projection_set_activation_envelope(&record).unwrap();

        let mut tampered = record.clone();
        tampered.outbox.event_type = "projection_set.changed".into();
        assert!(
            crate::engine::semantic::validate_projection_set_activation_envelope(&tampered)
                .is_err()
        );
        let mut zero_generation = record;
        let ManagementOperation::ActivateProjectionSet { generation, .. } =
            &mut zero_generation.operation
        else {
            unreachable!()
        };
        *generation = 0;
        assert!(
            crate::engine::semantic::validate_projection_set_activation_envelope(&zero_generation)
                .is_err()
        );

        state
            .semantic
            .active_projection_sets
            .insert(("tenant-a".into(), "people-view".into()), 9);
        assert!(matches!(
            crate::engine::semantic::prepare_projection_set_activation(
                &state,
                "tenant-a",
                "people-view",
                "projection-cas",
                &request,
                deadline(),
                None,
                &memory,
            ),
            Err(Error::Conflict(_))
        ));
        state
            .semantic
            .active_projection_sets
            .remove(&("tenant-a".into(), "people-view".into()));

        state.semantic.compiled_projection_sets.remove(&key);
        assert!(matches!(
            crate::engine::semantic::prepare_projection_set_activation(
                &state,
                "tenant-a",
                "people-view",
                "projection-missing-compiled",
                &request,
                deadline(),
                None,
                &memory,
            ),
            Err(Error::Corruption { .. })
        ));
        state
            .semantic
            .compiled_projection_sets
            .insert(key.clone(), compiled);
        state
            .semantic
            .projection_sets
            .get_mut(&key)
            .unwrap()
            .build_snapshot = None;
        assert!(matches!(
            crate::engine::semantic::prepare_projection_set_activation(
                &state,
                "tenant-a",
                "people-view",
                "projection-missing-snapshot",
                &request,
                deadline(),
                None,
                &memory,
            ),
            Err(Error::Corruption { .. })
        ));
        state
            .semantic
            .projection_sets
            .get_mut(&key)
            .unwrap()
            .build_snapshot = Some(1);

        state
            .semantic
            .semantic_documents
            .get_mut("document-1")
            .unwrap()
            .system_from = 2;
        assert!(matches!(
            crate::engine::semantic::prepare_projection_set_activation(
                &state,
                "tenant-a",
                "people-view",
                "projection-stale-current",
                &request,
                deadline(),
                None,
                &memory,
            ),
            Err(Error::Conflict(_))
        ));
        let document = state
            .semantic
            .semantic_documents
            .get_mut("document-1")
            .unwrap();
        document.system_from = 1;
        let mut historical_change = document.clone();
        historical_change.id = "document-2".into();
        historical_change.system_from = 3;
        state
            .semantic
            .semantic_document_versions
            .push(historical_change);
        assert!(matches!(
            crate::engine::semantic::prepare_projection_set_activation(
                &state,
                "tenant-a",
                "people-view",
                "projection-stale-history",
                &request,
                deadline(),
                None,
                &memory,
            ),
            Err(Error::Conflict(_))
        ));
        drop(operation_admission);
    }
}
