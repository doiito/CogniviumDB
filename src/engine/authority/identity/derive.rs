//! One pure derivation shared by live publication and governed history migration.
use super::*;

pub(in crate::engine::authority) fn visit(
    record: &DurableRecord,
    sink: &mut dyn FnMut(IdentityEvent) -> Result<()>,
) -> Result<()> {
    let seq = record.commit_seq();
    let mut emit = |tenant: &str, id: &str, kind, version, deleted| {
        let event = IdentityEvent {
            tenant: tenant.into(),
            id: id.into(),
            identity: ObjectIdentity {
                kind,
                version,
                commit_seq: seq,
                deleted,
            },
        };
        if version == 0 || seq == 0 {
            return Err(corrupt_message("invalid derived identity version"));
        }
        event.digest()?;
        sink(event)
    };
    let resource = |object: &ResourceObject| {
        (
            resource_kind(&object.payload),
            object.version,
            object.deleted,
        )
    };
    for record in record.knowledge_entries() {
        emit(
            &record.observation.tenant_id,
            &record.observation.id,
            ObjectKind::Observation,
            seq,
            false,
        )?;
        if let Some(evidence) = &record.evidence {
            emit(
                &evidence.tenant_id,
                &evidence.id,
                ObjectKind::Evidence,
                1,
                false,
            )?;
        }
        if let Some(claim) = &record.claim {
            emit(&claim.tenant_id, &claim.id, ObjectKind::Claim, seq, false)?;
        }
    }
    match record {
        DurableRecord::Knowledge(_) => (),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ExpireObservation { observation_id, .. } => emit(
                &record.tenant_id,
                observation_id,
                ObjectKind::Observation,
                seq,
                false,
            )?,
            ManagementOperation::ExpireObservationBatch { transitions, .. } => {
                for item in transitions {
                    emit(
                        &record.tenant_id,
                        &item.observation_id,
                        ObjectKind::Observation,
                        seq,
                        false,
                    )?;
                }
            }
            ManagementOperation::ClaimTransition { claim_id, .. } => {
                emit(&record.tenant_id, claim_id, ObjectKind::Claim, seq, false)?
            }
            ManagementOperation::ClaimBatchTransition { transitions, .. } => {
                for item in transitions {
                    emit(
                        &record.tenant_id,
                        &item.claim_id,
                        ObjectKind::Claim,
                        seq,
                        false,
                    )?;
                }
            }
            ManagementOperation::ApplyContradiction {
                relation,
                claim_transitions,
                ..
            } => {
                emit(
                    &relation.tenant_id,
                    &relation.id,
                    ObjectKind::Relationship,
                    seq,
                    false,
                )?;
                for item in claim_transitions {
                    emit(
                        &record.tenant_id,
                        &item.claim_id,
                        ObjectKind::Claim,
                        seq,
                        false,
                    )?;
                }
            }
            _ => {}
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::IngestObservationBatch { publication } => {
                for object in publication.writes() {
                    let (kind, version, deleted) = resource(object);
                    emit(&object.tenant_id, &object.id, kind, version, deleted)?;
                }
            }
            IntegrationOperation::CreateLabeledResource { object, .. }
            | IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object }
            | IntegrationOperation::WriteAuthorizedResource { object, .. } => {
                let (kind, version, deleted) = resource(object);
                emit(&record.tenant_id, &object.id, kind, version, deleted)?;
            }
            IntegrationOperation::ApplyArtifactRetention { application } => {
                for object in std::iter::once(&application.artifact).chain(&application.chunks) {
                    let (kind, version, deleted) = resource(object);
                    emit(&record.tenant_id, &object.id, kind, version, deleted)?;
                }
                for item in &application.claims {
                    emit(
                        &record.tenant_id,
                        &item.claim.id,
                        ObjectKind::Claim,
                        seq,
                        false,
                    )?;
                }
            }
            IntegrationOperation::UpsertMemory { memory }
            | IntegrationOperation::DeleteMemory { memory } => emit(
                &record.tenant_id,
                &memory.id,
                ObjectKind::Memory,
                memory.version,
                memory.deleted,
            )?,
            IntegrationOperation::ConsolidateMemory { memory, .. } => emit(
                &record.tenant_id,
                &memory.id,
                ObjectKind::Memory,
                memory.version,
                memory.deleted,
            )?,
            IntegrationOperation::ExpireMemoryBatch { batch } => {
                for item in &batch.transitions {
                    let version = item.expected_version.checked_add(1).ok_or_else(|| {
                        corrupt_message("identity memory expiry version exhausted")
                    })?;
                    emit(
                        &record.tenant_id,
                        &item.memory_id,
                        ObjectKind::Memory,
                        version,
                        true,
                    )?;
                }
            }
            IntegrationOperation::RegisterProvenance { reference } => emit(
                &record.tenant_id,
                &reference.id,
                ObjectKind::Provenance,
                1,
                false,
            )?,
            IntegrationOperation::RecordExecution { receipt } => emit(
                &record.tenant_id,
                &receipt.id,
                ObjectKind::ExecutionReceipt,
                1,
                false,
            )?,
            _ => {}
        },
    }
    Ok(())
}

fn resource_kind(payload: &ResourcePayload) -> ObjectKind {
    match payload {
        ResourcePayload::Resource { .. } => ObjectKind::Resource,
        ResourcePayload::Entity { .. } => ObjectKind::Entity,
        ResourcePayload::Artifact { .. } => ObjectKind::Artifact,
        ResourcePayload::Chunk { .. } => ObjectKind::Chunk,
    }
}
