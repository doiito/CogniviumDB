use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;

pub(super) struct SemanticOperationWrapperInput<'a> {
    pub tenant: &'a str,
    pub document_id: &'a str,
    pub context_hash: &'a str,
    pub source_document: &'a serde_json::Value,
    pub ontology: Option<(&'a str, usize)>,
    pub projection: Option<(&'a str, usize)>,
    pub projection_error_code: Option<&'a str>,
    pub derived_count: usize,
    pub row_count: usize,
}

#[derive(Debug)]
pub(super) struct SemanticOperationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct SemanticOperationAdmission {
    binding_digest: [u8; 32],
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct SemanticDurablePayloadAdmission {
    binding_digest: [u8; 32],
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

impl SemanticOperationAdmission {
    pub(super) fn validate(&self, operation: &IntegrationOperation) -> Result<()> {
        if !matches!(
            operation,
            IntegrationOperation::UpsertSemanticDocument { .. }
        ) || self.binding_digest != operation_binding(operation)?
            || self.owner.bytes() == 0
        {
            return Err(corrupt_message(
                "semantic operation memory admission does not match its content",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.owner.bytes()
    }
}

pub(super) fn validate_operation_admission(
    operation: &IntegrationOperation,
    admission: Option<&SemanticOperationAdmission>,
) -> Result<()> {
    let semantic_document = matches!(
        operation,
        IntegrationOperation::UpsertSemanticDocument { .. }
    );
    match (semantic_document, admission) {
        (true, Some(admission)) => admission.validate(operation),
        (true, None) => Err(corrupt_message(
            "semantic document commit is missing its operation memory admission",
        )),
        (false, Some(_)) => Err(corrupt_message(
            "non-semantic commit carried a semantic operation memory admission",
        )),
        (false, None) => Ok(()),
    }
}

impl SemanticDurablePayloadAdmission {
    pub(super) fn validate(&self, record: &IntegrationRecord) -> Result<()> {
        let encoded_bytes = wal::validate_integration_record_size(record)?;
        let clone_bytes = durable_clone_bytes(record)?;
        let expected_bytes = add(
            clone_bytes,
            mul(
                encoded_bytes,
                2,
                "semantic durable payload memory overflows",
            )?,
            "semantic durable payload memory overflows",
        )?;
        if self.binding_digest != integration_record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected_bytes
        {
            return Err(corrupt_message(
                "semantic durable payload admission does not match its record",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.owner.bytes()
    }
}

pub(super) fn reserve_shape_generation_memory(
    state: &State,
    tenant: &str,
    memory: &SharedMemoryBudget,
) -> Result<MemoryReservation> {
    let bytes = state
        .semantic
        .active_shape_sets
        .keys()
        .filter(|(owner, _)| owner == tenant)
        .try_fold(ALLOCATION_OVERHEAD_BYTES, |total, (_, shape_set_id)| {
            add(
                total,
                add(
                    TREE_ENTRY_UPPER_BYTES,
                    cloned_string_bytes(shape_set_id.len())?,
                    "semantic ShapeSet generation entry overflows",
                )?,
                "semantic ShapeSet generation map overflows",
            )
        })?;
    reserve(memory, bytes, "SHAPE_MEMORY", "ShapeSet generation memory")
}

pub(super) fn reserve_operation_wrapper_memory(
    input: SemanticOperationWrapperInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<SemanticOperationWrapperAdmission> {
    let bytes = operation_wrapper_bytes(input)?;
    let owner = reserve(
        memory,
        bytes,
        "SEMANTIC_MEMORY",
        "semantic operation wrapper memory",
    )?;
    Ok(SemanticOperationWrapperAdmission {
        planned_bytes: bytes,
        owner,
    })
}

pub(super) fn digest_string_bytes(digest: &Digest) -> Result<usize> {
    add(
        add(
            digest.algorithm.len(),
            1,
            "semantic digest string length overflows",
        )?,
        digest.value.len(),
        "semantic digest string length overflows",
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn finish_operation_admission(
    operation: &IntegrationOperation,
    wrapper_admission: SemanticOperationWrapperAdmission,
    processing_owner: MemoryReservation,
    shape_generation_owner: MemoryReservation,
    inference_owner: Option<MemoryReservation>,
    projection_owner: Option<MemoryReservation>,
) -> Result<SemanticOperationAdmission> {
    let expected_wrapper_bytes = operation_wrapper_bytes_from_operation(operation)?;
    if wrapper_admission.planned_bytes != expected_wrapper_bytes
        || wrapper_admission.owner.bytes() != expected_wrapper_bytes
    {
        return Err(corrupt_message(
            "semantic operation wrapper admission does not match its content",
        ));
    }
    let mut wrapper_owner = wrapper_admission.owner;
    wrapper_owner
        .absorb(processing_owner)
        .map_err(storage_error)?;
    wrapper_owner
        .absorb(shape_generation_owner)
        .map_err(storage_error)?;
    if let Some(owner) = inference_owner {
        wrapper_owner.absorb(owner).map_err(storage_error)?;
    }
    if let Some(owner) = projection_owner {
        wrapper_owner.absorb(owner).map_err(storage_error)?;
    }
    let admission = SemanticOperationAdmission {
        binding_digest: operation_binding(operation)?,
        owner: wrapper_owner,
    };
    admission.validate(operation)?;
    Ok(admission)
}

pub(super) fn prepare_durable_payload_admission(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<SemanticDurablePayloadAdmission> {
    if !matches!(
        record.operation,
        IntegrationOperation::UpsertSemanticDocument { .. }
    ) {
        return Err(corrupt_message(
            "semantic durable payload admission requires a semantic document operation",
        ));
    }
    let encoded_bytes = wal::validate_integration_record_size(record)?;
    let clone_bytes = durable_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(
            encoded_bytes,
            2,
            "semantic durable payload memory overflows",
        )?,
        "semantic durable payload memory overflows",
    )?;
    let owner = reserve(
        memory,
        bytes,
        "SEMANTIC_PAYLOAD_MEMORY",
        "semantic durable payload memory",
    )?;
    let admission = SemanticDurablePayloadAdmission {
        binding_digest: integration_record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner,
    };
    admission.validate(record)?;
    Ok(admission)
}

fn operation_wrapper_bytes(input: SemanticOperationWrapperInput<'_>) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<IntegrationOperation>(),
        2,
        "semantic operation wrapper overflows",
    )?)?;
    bytes = add(
        bytes,
        allocation_bytes(mul(
            size_of::<SemanticDocumentRecord>(),
            2,
            "semantic document wrapper overflows",
        )?)?,
        "semantic operation wrapper overflows",
    )?;
    for value in [
        Some(input.document_id),
        Some(input.tenant),
        Some(input.context_hash),
        input.ontology.map(|(id, _)| id),
        input.projection.map(|(id, _)| id),
        input.projection_error_code,
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(
            bytes,
            cloned_string_bytes(value.len())?,
            "semantic document wrapper strings overflow",
        )?;
    }
    for digest_bytes in [
        input.ontology.map(|(_, digest_bytes)| digest_bytes),
        input.projection.map(|(_, digest_bytes)| digest_bytes),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(
            bytes,
            cloned_string_bytes(digest_bytes)?,
            "semantic document digest strings overflow",
        )?;
    }
    bytes = add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(input.source_document)
            .map_err(semantic_error)?,
        "semantic source document wrapper overflows",
    )?;

    bytes = add(
        bytes,
        vector_bytes::<DerivedSemanticRecord>(input.derived_count)?,
        "semantic derived wrapper vector overflows",
    )?;
    if input.derived_count > 0 {
        let ontology_id = input
            .ontology
            .map(|(id, _)| id)
            .ok_or_else(|| corrupt_message("semantic derived wrapper is missing Ontology ID"))?;
        let per_record = [input.tenant, input.document_id, ontology_id]
            .into_iter()
            .try_fold(
                allocation_bytes(mul(
                    size_of::<DerivedSemanticRecord>(),
                    2,
                    "semantic derived wrapper overflows",
                )?)?,
                |total, value| {
                    add(
                        total,
                        cloned_string_bytes(value.len())?,
                        "semantic derived wrapper strings overflow",
                    )
                },
            )?;
        bytes = add(
            bytes,
            mul(
                input.derived_count,
                per_record,
                "semantic derived wrappers overflow",
            )?,
            "semantic derived wrappers overflow",
        )?;
    }

    bytes = add(
        bytes,
        vector_bytes::<TypedProjectionRecord>(input.row_count)?,
        "semantic projection wrapper vector overflows",
    )?;
    if input.row_count > 0 {
        let projection_set_id = input.projection.map(|(id, _)| id).ok_or_else(|| {
            corrupt_message("semantic projection wrapper is missing ProjectionSet ID")
        })?;
        let per_record = [input.tenant, input.document_id, projection_set_id]
            .into_iter()
            .try_fold(
                allocation_bytes(mul(
                    size_of::<TypedProjectionRecord>(),
                    2,
                    "semantic projection wrapper overflows",
                )?)?,
                |total, value| {
                    add(
                        total,
                        cloned_string_bytes(value.len())?,
                        "semantic projection wrapper strings overflow",
                    )
                },
            )?;
        bytes = add(
            bytes,
            mul(
                input.row_count,
                per_record,
                "semantic projection wrappers overflow",
            )?,
            "semantic projection wrappers overflow",
        )?;
    }
    Ok(bytes)
}

fn operation_wrapper_bytes_from_operation(operation: &IntegrationOperation) -> Result<usize> {
    let IntegrationOperation::UpsertSemanticDocument {
        document,
        derived,
        rows,
    } = operation
    else {
        return Err(corrupt_message(
            "semantic operation wrapper plan requires a semantic document operation",
        ));
    };
    let ontology = match (
        document.ontology_id.as_deref(),
        document.ontology_digest.as_deref(),
    ) {
        (Some(id), Some(digest)) => Some((id, digest.len())),
        (None, None) => None,
        _ => {
            return Err(corrupt_message(
                "semantic operation has incomplete Ontology identity",
            ));
        }
    };
    let projection = match (
        document.projection_set_id.as_deref(),
        document.projection_digest.as_deref(),
    ) {
        (Some(id), Some(digest)) => Some((id, digest.len())),
        (None, None) => None,
        _ => {
            return Err(corrupt_message(
                "semantic operation has incomplete ProjectionSet identity",
            ));
        }
    };
    operation_wrapper_bytes(SemanticOperationWrapperInput {
        tenant: &document.tenant_id,
        document_id: &document.id,
        context_hash: &document.context_hash,
        source_document: &document.source_document,
        ontology,
        projection,
        projection_error_code: document.projection_error_code.as_deref(),
        derived_count: derived.len(),
        row_count: rows.len(),
    })
}

fn operation_binding(operation: &IntegrationOperation) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, operation)?;
    Ok(writer.finish().0)
}

fn integration_record_binding(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(writer.finish().0)
}

fn durable_clone_bytes(record: &IntegrationRecord) -> Result<usize> {
    let IntegrationOperation::UpsertSemanticDocument {
        document,
        derived,
        rows,
    } = &record.operation
    else {
        return Err(corrupt_message(
            "semantic durable clone plan requires a semantic document operation",
        ));
    };
    let state_plan =
        semantic_state_memory::plan(&record.tenant_id, document, derived, record.commit_seq)?;
    let mut bytes = allocation_bytes(mul(
        size_of::<DurableRecord>(),
        2,
        "semantic durable clone wrapper overflows",
    )?)?;
    for size in [
        size_of::<IntegrationRecord>(),
        size_of::<IntegrationOperation>(),
        size_of::<AuditEvent>(),
    ] {
        bytes = add(
            bytes,
            allocation_bytes(mul(size, 2, "semantic durable clone wrapper overflows")?)?,
            "semantic durable clone wrapper overflows",
        )?;
    }
    bytes = add(
        bytes,
        state_plan.history_bytes,
        "semantic durable operation clone overflows",
    )?;
    bytes = add(
        bytes,
        typed_projection_rows_retained_bytes(rows)?,
        "semantic durable projection clone overflows",
    )?;
    for value in [
        Some(record.tenant_id.as_str()),
        Some(record.idempotency_key.as_str()),
        record.request_digest.as_deref(),
        Some(record.audit.id.as_str()),
        Some(record.audit.tenant_id.as_str()),
        Some(record.audit.action.as_str()),
        Some(record.audit.subject.as_str()),
        Some(record.audit.outcome.as_str()),
        record
            .audit
            .hook
            .as_ref()
            .and_then(|hook| hook.tag.as_deref()),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(
            bytes,
            cloned_string_bytes(value.len())?,
            "semantic durable record strings overflow",
        )?;
    }
    bytes = add(
        bytes,
        vector_bytes::<String>(record.audit.object_ids.len())?,
        "semantic durable audit objects overflow",
    )?;
    for object_id in &record.audit.object_ids {
        bytes = add(
            bytes,
            cloned_string_bytes(object_id.len())?,
            "semantic durable audit object strings overflow",
        )?;
    }
    if let Some(outbox) = &record.outbox {
        bytes = add(
            bytes,
            allocation_bytes(mul(
                size_of::<OutboxEvent>(),
                2,
                "semantic durable outbox clone overflows",
            )?)?,
            "semantic durable outbox clone overflows",
        )?;
        for value in [
            Some(outbox.id.as_str()),
            Some(outbox.tenant_id.as_str()),
            Some(outbox.event_type.as_str()),
            Some(outbox.aggregate_id.as_str()),
            outbox.hook.as_ref().and_then(|hook| hook.route.as_deref()),
        ]
        .into_iter()
        .flatten()
        {
            bytes = add(
                bytes,
                cloned_string_bytes(value.len())?,
                "semantic durable outbox strings overflow",
            )?;
        }
    }
    Ok(bytes)
}

fn vector_bytes<T>(len: usize) -> Result<usize> {
    allocation_bytes(mul(
        mul(len, size_of::<T>(), "semantic wrapper vector overflows")?,
        2,
        "semantic wrapper vector overflows",
    )?)
}

fn cloned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "semantic wrapper string overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "semantic allocation overflows",
        )
    }
}

fn reserve(
    memory: &SharedMemoryBudget,
    bytes: usize,
    code: &str,
    domain: &str,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| Error::Backpressure {
        code: code.into(),
        message: format!("{domain} is exhausted: {}", error.message),
    })
}

fn add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

fn mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operation() -> IntegrationOperation {
        let source = serde_json::json!({
            "@id": "urn:document:1",
            "urn:name": "Ada"
        });
        IntegrationOperation::UpsertSemanticDocument {
            document: Box::new(SemanticDocumentRecord {
                id: "document-1".into(),
                tenant_id: "tenant-a".into(),
                source_document: source.clone(),
                context_hash: "context-hash".into(),
                context_generation: 3,
                processed: cognivium_semantic::ProcessedDocument {
                    profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
                    context_digest: Digest::blake3(b"context"),
                    expanded: source.clone(),
                    flattened: vec![source],
                    canonical_json: "canonical".into(),
                    dataset_digest: Digest::blake3(b"dataset"),
                },
                shape_generations: BTreeMap::from([("shape-a".into(), 4)]),
                ontology_id: None,
                ontology_generation: None,
                ontology_digest: None,
                projection_set_id: None,
                projection_generation: None,
                projection_digest: None,
                projection_status: SemanticProjectionStatus::NotRequested,
                projection_error_code: None,
                version: 1,
                system_from: 7,
                system_to: None,
                deleted: false,
            }),
            derived: Vec::new(),
            rows: Vec::new(),
        }
    }

    fn record(operation: IntegrationOperation) -> IntegrationRecord {
        IntegrationRecord {
            decoded_memory: None,
            format_version: 1,
            commit_seq: 7,
            committed_at: 123,
            tenant_id: "tenant-a".into(),
            idempotency_key: "semantic-write-1".into(),
            request_digest: None,
            hook_stamp: None,
            operation,
            audit: AuditEvent {
                id: "audit-1".into(),
                tenant_id: "tenant-a".into(),
                action: "semantic_document.upsert".into(),
                subject: "tenant-a".into(),
                object_ids: vec!["document-1".into()],
                outcome: "committed".into(),
                timestamp: 123,
                commit_seq: 7,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: "outbox-1".into(),
                tenant_id: "tenant-a".into(),
                event_type: "semantic_document.changed".into(),
                aggregate_id: "document-1".into(),
                commit_seq: 7,
                created_at: 123,
                hook: None,
            }),
        }
    }

    #[test]
    fn operation_wrapper_requires_exact_memory_and_binds_final_operation() {
        let operation = operation();
        let expected = operation_wrapper_bytes_from_operation(&operation).unwrap();
        let short = SharedMemoryBudget::new(expected - 1);
        let error = reserve_operation_wrapper_memory(
            SemanticOperationWrapperInput {
                tenant: "tenant-a",
                document_id: "document-1",
                context_hash: "context-hash",
                source_document: &serde_json::json!({
                    "@id": "urn:document:1",
                    "urn:name": "Ada"
                }),
                ontology: None,
                projection: None,
                projection_error_code: None,
                derived_count: 0,
                row_count: 0,
            },
            &short,
        )
        .unwrap_err();
        assert!(matches!(error, Error::Backpressure { code, .. } if code == "SEMANTIC_MEMORY"));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(expected);
        let source = match &operation {
            IntegrationOperation::UpsertSemanticDocument { document, .. } => {
                &document.source_document
            }
            _ => unreachable!(),
        };
        let wrapper = reserve_operation_wrapper_memory(
            SemanticOperationWrapperInput {
                tenant: "tenant-a",
                document_id: "document-1",
                context_hash: "context-hash",
                source_document: source,
                ontology: None,
                projection: None,
                projection_error_code: None,
                derived_count: 0,
                row_count: 0,
            },
            &exact,
        )
        .unwrap();
        let admission = finish_operation_admission(
            &operation,
            wrapper,
            exact.reserve(0).unwrap(),
            exact.reserve(0).unwrap(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(admission.bytes(), expected);
        assert_eq!(exact.usage().used, expected);
        validate_operation_admission(&operation, Some(&admission)).unwrap();
        assert!(matches!(
            validate_operation_admission(&operation, None),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            validate_operation_admission(
                &IntegrationOperation::AckOutbox {
                    consumer: "consumer-a".into(),
                    acknowledged_seq: 1,
                },
                Some(&admission),
            ),
            Err(Error::Corruption { .. })
        ));
        let mut changed = operation.clone();
        let IntegrationOperation::UpsertSemanticDocument { document, .. } = &mut changed else {
            unreachable!();
        };
        document.version += 1;
        assert!(matches!(
            admission.validate(&changed),
            Err(Error::Corruption { .. })
        ));
        drop(admission);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn durable_payload_requires_exact_memory_binds_record_and_is_serialization_stable() {
        let record = record(operation());
        let encoded = wal::validate_integration_record_size(&record).unwrap();
        let cloned = durable_clone_bytes(&record).unwrap();
        let expected = cloned + encoded * 2;
        let short = SharedMemoryBudget::new(expected - 1);
        let error = prepare_durable_payload_admission(&record, &short).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { code, .. } if code == "SEMANTIC_PAYLOAD_MEMORY")
        );
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(expected);
        let admission = prepare_durable_payload_admission(&record, &exact).unwrap();
        assert_eq!(admission.bytes(), expected);
        assert_eq!(exact.usage().used, expected);
        let mut changed = record.clone();
        changed.audit.outcome = "changed".into();
        assert!(matches!(
            admission.validate(&changed),
            Err(Error::Corruption { .. })
        ));

        let encoded_record = serde_json::to_vec(&record).unwrap();
        let round_trip: IntegrationRecord = serde_json::from_slice(&encoded_record).unwrap();
        assert_eq!(durable_clone_bytes(&round_trip).unwrap(), cloned);
        assert_eq!(
            wal::validate_integration_record_size(&round_trip).unwrap(),
            encoded
        );
        drop(admission);
        assert_eq!(exact.usage().used, 0);
    }
}
