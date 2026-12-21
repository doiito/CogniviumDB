//! Canonical identity-sorted events derived one durable record at a time.

use super::super::*;
use cognivium_external_sort::{SortRecord, SourceShape};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

const EVENT_MAGIC: &[u8; 8] = b"CGPMEV01";
const EVENT_HEADER_BYTES: usize = 28;
const EVENT_CRC_BYTES: usize = 4;
const EVENT_KEY_BYTES: usize = 41;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClaimTransitionEvent {
    pub(super) tenant_id: String,
    pub(super) claim_id: String,
    pub(super) expected_system_from: u64,
    pub(super) new_status: ClaimStatus,
    pub(super) superseded_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ObservationExpirationEvent {
    pub(super) tenant_id: String,
    pub(super) observation_id: String,
    pub(super) expected_commit_seq: u64,
    pub(super) expected_status: ObservationStatus,
    pub(super) expected_expires_at: TimestampMillis,
    pub(super) expected_policy_version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MemoryExpirationEvent {
    pub(super) tenant_id: String,
    pub(super) cutoff: TimestampMillis,
    pub(super) transition: MemoryExpiryTransition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IdentityAssertion {
    pub target: identity::IdentityEvent,
    pub label_commit: u64,
}

#[derive(Debug, Clone)]
pub(super) enum MigrationEvent {
    Resource(ResourceObject),
    Observation(Observation),
    ObservationExpiration(ObservationExpirationEvent),
    Evidence(Evidence),
    Claim(Claim),
    ClaimTransition(ClaimTransitionEvent),
    Contradiction(ContradictionRelation),
    Memory(MemoryRecord),
    MemoryExpiration(MemoryExpirationEvent),
    Identity(identity::IdentityEvent),
    IdentityAssertion(IdentityAssertion),
}

impl MigrationEvent {
    fn kind(&self) -> u8 {
        match self {
            Self::Resource(_) => 1,
            Self::Observation(_) | Self::ObservationExpiration(_) => 2,
            Self::Evidence(_) => 3,
            Self::Claim(_) | Self::ClaimTransition(_) => 4,
            Self::Contradiction(_) => 5,
            Self::Identity(_) => 6,
            Self::IdentityAssertion(_) => 6,
            Self::Memory(_) | Self::MemoryExpiration(_) => 7,
        }
    }

    fn sequence(&self) -> u64 {
        match self {
            Self::Resource(value) => value.system_from,
            Self::Observation(value) => value.commit_seq,
            Self::ObservationExpiration(_) => 0,
            Self::Evidence(value) => value.commit_seq,
            Self::Claim(value) => value.system_from,
            Self::ClaimTransition(_) => 0,
            Self::Contradiction(value) => value.system_from,
            Self::Memory(value) => value.system_from,
            Self::MemoryExpiration(_) => 0,
            Self::Identity(value) => value.identity.commit_seq,
            Self::IdentityAssertion(value) => value.label_commit,
        }
    }

    fn identity(&self) -> (&str, &str) {
        match self {
            Self::Resource(value) => (&value.tenant_id, &value.id),
            Self::Observation(value) => (&value.tenant_id, &value.id),
            Self::ObservationExpiration(value) => (&value.tenant_id, &value.observation_id),
            Self::Evidence(value) => (&value.tenant_id, &value.id),
            Self::Claim(value) => (&value.tenant_id, &value.id),
            Self::ClaimTransition(value) => (&value.tenant_id, &value.claim_id),
            Self::Contradiction(value) => (&value.tenant_id, &value.id),
            Self::Memory(value) => (&value.tenant_id, &value.id),
            Self::MemoryExpiration(value) => (&value.tenant_id, &value.transition.memory_id),
            Self::Identity(value) => (&value.tenant, &value.id),
            Self::IdentityAssertion(value) => (&value.target.tenant, &value.target.id),
        }
    }

    fn body(&self) -> Result<Vec<u8>> {
        match self {
            Self::Resource(value) => Ok(serde_json::to_vec(value)?),
            Self::Observation(value) => Ok(serde_json::to_vec(value)?),
            Self::ObservationExpiration(value) => Ok(serde_json::to_vec(value)?),
            Self::Evidence(value) => Ok(serde_json::to_vec(value)?),
            Self::Claim(value) => Ok(serde_json::to_vec(value)?),
            Self::ClaimTransition(value) => Ok(serde_json::to_vec(value)?),
            Self::Contradiction(value) => Ok(serde_json::to_vec(value)?),
            Self::Memory(value) => Ok(serde_json::to_vec(value)?),
            Self::MemoryExpiration(value) => Ok(serde_json::to_vec(value)?),
            Self::Identity(value) => Ok(serde_json::to_vec(value)?),
            Self::IdentityAssertion(value) => Ok(serde_json::to_vec(value)?),
        }
    }

    fn body_len(&self) -> Result<usize> {
        let bytes = match self {
            Self::Resource(value) => canonical_body_len(value)?,
            Self::Observation(value) => canonical_body_len(value)?,
            Self::ObservationExpiration(value) => canonical_body_len(value)?,
            Self::Evidence(value) => canonical_body_len(value)?,
            Self::Claim(value) => canonical_body_len(value)?,
            Self::ClaimTransition(value) => canonical_body_len(value)?,
            Self::Contradiction(value) => canonical_body_len(value)?,
            Self::Memory(value) => canonical_body_len(value)?,
            Self::MemoryExpiration(value) => canonical_body_len(value)?,
            Self::Identity(value) => canonical_body_len(value)?,
            Self::IdentityAssertion(value) => canonical_body_len(value)?,
        };
        usize::try_from(bytes).map_err(|_| corrupt_message("migration event body exceeds usize"))
    }

    fn identity_hash(&self) -> Result<[u8; 32]> {
        match self {
            Self::Identity(value) => value.digest(),
            Self::IdentityAssertion(value) => value.target.digest(),
            _ => {
                let (tenant, id) = self.identity();
                Ok(identity_digest(tenant, id))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::engine) struct MigrationEventShape {
    records: u64,
    key_bytes: u64,
    value_bytes: u64,
    maximum_value_bytes: u32,
}

impl MigrationEventShape {
    pub(in crate::engine) fn observe(&mut self, record: &DurableRecord) -> Result<()> {
        visit_record_events(record, &mut |event, seq| {
            if seq == 0 {
                return Err(corrupt_message("migration event commit sequence is zero"));
            }
            let value_bytes = EVENT_HEADER_BYTES
                .checked_add(event.body_len()?)
                .and_then(|bytes| bytes.checked_add(EVENT_CRC_BYTES))
                .ok_or_else(|| corrupt_message("migration event envelope length overflows"))?;
            self.records = self
                .records
                .checked_add(1)
                .ok_or_else(|| corrupt_message("migration event count overflows"))?;
            self.key_bytes = self
                .key_bytes
                .checked_add(EVENT_KEY_BYTES as u64)
                .ok_or_else(|| corrupt_message("migration event key bytes overflow"))?;
            self.value_bytes = self
                .value_bytes
                .checked_add(value_bytes as u64)
                .ok_or_else(|| corrupt_message("migration event value bytes overflow"))?;
            self.maximum_value_bytes = self.maximum_value_bytes.max(
                u32::try_from(value_bytes)
                    .map_err(|_| corrupt_message("migration event value exceeds u32"))?,
            );
            Ok(())
        })
    }

    pub(in crate::engine) fn source_shape(self) -> SourceShape {
        SourceShape {
            records: self.records,
            key_bytes: self.key_bytes,
            value_bytes: self.value_bytes,
            maximum_key_bytes: u32::from(self.records != 0) * EVENT_KEY_BYTES as u32,
            maximum_value_bytes: self.maximum_value_bytes,
        }
    }
}

pub(super) fn encode_record_events(
    record: &DurableRecord,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    visit_record_events(record, &mut |event, seq| sink(encode(event, seq)?))
}

pub(super) fn decode(record: &SortRecord) -> Result<(u64, MigrationEvent)> {
    let key = record.key();
    let value = record.value();
    if key.len() != EVENT_KEY_BYTES
        || value.len() < EVENT_HEADER_BYTES + EVENT_CRC_BYTES
        || &value[..8] != EVENT_MAGIC
        || u16::from_le_bytes(value[8..10].try_into().expect("fixed event version")) != 1
        || value[11..16] != [0; 5]
    {
        return Err(corrupt_message("migration event envelope is invalid"));
    }
    let kind = value[10];
    if kind != key[0] {
        return Err(corrupt_message(
            "migration event kind disagrees with its key",
        ));
    }
    let seq = u64::from_le_bytes(value[16..24].try_into().expect("fixed event sequence"));
    let body_bytes = u32::from_le_bytes(value[24..28].try_into().expect("fixed body length"));
    if seq == 0
        || key[33..41] != seq.to_be_bytes()
        || usize::try_from(body_bytes).ok()
            != Some(value.len() - EVENT_HEADER_BYTES - EVENT_CRC_BYTES)
        || cognivium_common::checksum::hash(&value[..value.len() - EVENT_CRC_BYTES])
            != u32::from_le_bytes(
                value[value.len() - EVENT_CRC_BYTES..]
                    .try_into()
                    .expect("fixed event CRC"),
            )
    {
        return Err(corrupt_message(
            "migration event sequence, length or CRC is invalid",
        ));
    }
    let body = &value[EVENT_HEADER_BYTES..value.len() - EVENT_CRC_BYTES];
    let event = match kind {
        1 => MigrationEvent::Resource(decode_body(body)?),
        2 => decode_observation_event(body)?,
        3 => MigrationEvent::Evidence(decode_body(body)?),
        4 if body.first() == Some(&b'{') => decode_claim_event(body)?,
        5 => MigrationEvent::Contradiction(decode_body(body)?),
        7 => decode_memory_event(body)?,
        6 => {
            let value: serde_json::Value = serde_json::from_slice(body).map_err(json_corruption)?;
            if value.get("label_commit").is_some() {
                MigrationEvent::IdentityAssertion(
                    serde_json::from_value(value).map_err(json_corruption)?,
                )
            } else {
                MigrationEvent::Identity(serde_json::from_value(value).map_err(json_corruption)?)
            }
        }
        _ => return Err(corrupt_message("migration event kind is unknown")),
    };
    let (tenant, id) = event.identity();
    if tenant.is_empty()
        || id.is_empty()
        || key[1..33] != event.identity_hash()?
        || event.sequence() != 0 && event.sequence() != seq
    {
        return Err(corrupt_message(
            "migration event identity or logical sequence is invalid",
        ));
    }
    Ok((seq, event))
}

fn decode_memory_event(body: &[u8]) -> Result<MigrationEvent> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(json_corruption)?;
    if value.get("transition").is_some() {
        Ok(MigrationEvent::MemoryExpiration(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    } else {
        Ok(MigrationEvent::Memory(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    }
}

fn decode_claim_event(body: &[u8]) -> Result<MigrationEvent> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(json_corruption)?;
    if value.get("claim_id").is_some() {
        Ok(MigrationEvent::ClaimTransition(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    } else {
        Ok(MigrationEvent::Claim(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    }
}

fn decode_observation_event(body: &[u8]) -> Result<MigrationEvent> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(json_corruption)?;
    if value.get("observation_id").is_some() {
        Ok(MigrationEvent::ObservationExpiration(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    } else {
        Ok(MigrationEvent::Observation(
            serde_json::from_value(value).map_err(json_corruption)?,
        ))
    }
}

fn decode_body<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).map_err(json_corruption)
}

fn canonical_body_len<T: Serialize>(value: &T) -> Result<u64> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut writer, value)?;
    let (_, bytes) = writer.finish();
    Ok(bytes)
}

pub(super) fn encode(event: MigrationEvent, seq: u64) -> Result<SortRecord> {
    if seq == 0 {
        return Err(corrupt_message("migration event commit sequence is zero"));
    }
    let kind = event.kind();
    let (tenant, id) = event.identity();
    if tenant.is_empty() || id.is_empty() || (event.sequence() != 0 && event.sequence() != seq) {
        return Err(corrupt_message(
            "migration event source identity or sequence is invalid",
        ));
    }
    let body = event.body()?;
    let total = EVENT_HEADER_BYTES
        .checked_add(body.len())
        .and_then(|bytes| bytes.checked_add(EVENT_CRC_BYTES))
        .ok_or_else(|| corrupt_message("migration event envelope length overflows"))?;
    u32::try_from(body.len()).map_err(|_| corrupt_message("migration event body exceeds u32"))?;
    let mut value = Vec::new();
    value
        .try_reserve_exact(total)
        .map_err(|_| corrupt_message("migration event allocation failed"))?;
    value.extend_from_slice(EVENT_MAGIC);
    value.extend_from_slice(&1_u16.to_le_bytes());
    value.push(kind);
    value.extend_from_slice(&[0; 5]);
    value.extend_from_slice(&seq.to_le_bytes());
    value.extend_from_slice(&(body.len() as u32).to_le_bytes());
    value.extend_from_slice(&body);
    let crc = cognivium_common::checksum::hash(&value);
    value.extend_from_slice(&crc.to_le_bytes());
    let mut key = Vec::new();
    key.try_reserve_exact(EVENT_KEY_BYTES)
        .map_err(|_| corrupt_message("migration event key allocation failed"))?;
    key.push(kind);
    key.extend_from_slice(&event.identity_hash()?);
    key.extend_from_slice(&seq.to_be_bytes());
    SortRecord::new(key, value).map_err(integration_corruption)
}

fn visit_record_events(
    record: &DurableRecord,
    sink: &mut dyn FnMut(MigrationEvent, u64) -> Result<()>,
) -> Result<()> {
    let seq = record.commit_seq();
    for record in record.knowledge_entries() {
        sink(MigrationEvent::Observation(record.observation.clone()), seq)?;
        if let Some(evidence) = &record.evidence {
            sink(MigrationEvent::Evidence(evidence.clone()), seq)?;
        }
        if let Some(claim) = &record.claim {
            sink(MigrationEvent::Claim(claim.clone()), seq)?;
        }
    }
    match record {
        DurableRecord::Knowledge(_) => (),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ExpireObservation {
                observation_id,
                expected_commit_seq,
                expected_status,
                expected_expires_at,
                expected_policy_version,
            } => sink(
                MigrationEvent::ObservationExpiration(ObservationExpirationEvent {
                    tenant_id: record.tenant_id.clone(),
                    observation_id: observation_id.clone(),
                    expected_commit_seq: *expected_commit_seq,
                    expected_status: *expected_status,
                    expected_expires_at: *expected_expires_at,
                    expected_policy_version: *expected_policy_version,
                }),
                seq,
            )?,
            ManagementOperation::ExpireObservationBatch {
                cutoff,
                transitions,
            } => {
                observation_quarantine::validate_batch_envelope(record)?;
                observation_quarantine::validate_batch_shape(*cutoff, transitions)?;
                for transition in transitions {
                    sink(
                        MigrationEvent::ObservationExpiration(ObservationExpirationEvent {
                            tenant_id: record.tenant_id.clone(),
                            observation_id: transition.observation_id.clone(),
                            expected_commit_seq: transition.expected_commit_seq,
                            expected_status: transition.expected_status,
                            expected_expires_at: transition.expected_expires_at,
                            expected_policy_version: transition.expected_policy_version,
                        }),
                        seq,
                    )?;
                }
            }
            ManagementOperation::ClaimTransition {
                claim_id,
                expected_system_from,
                new_status,
                superseded_by,
                ..
            } => sink(
                MigrationEvent::ClaimTransition(ClaimTransitionEvent {
                    tenant_id: record.tenant_id.clone(),
                    claim_id: claim_id.clone(),
                    expected_system_from: *expected_system_from,
                    new_status: *new_status,
                    superseded_by: superseded_by.clone(),
                }),
                seq,
            )?,
            ManagementOperation::ClaimBatchTransition {
                transitions,
                new_status,
                reason,
            } => {
                claim_batch_transition::validate_durable_envelope(record)?;
                claim_batch_transition::validate_durable_shape(transitions, *new_status, reason)?;
                for transition in transitions {
                    sink(
                        MigrationEvent::ClaimTransition(ClaimTransitionEvent {
                            tenant_id: record.tenant_id.clone(),
                            claim_id: transition.claim_id.clone(),
                            expected_system_from: transition.expected_system_from,
                            new_status: *new_status,
                            superseded_by: None,
                        }),
                        seq,
                    )?;
                }
            }
            ManagementOperation::ApplyContradiction {
                relation,
                claim_transitions,
                ..
            } => {
                contradiction::validate_durable_envelope(record)?;
                sink(
                    MigrationEvent::Contradiction(relation.as_ref().clone()),
                    seq,
                )?;
                for transition in claim_transitions {
                    sink(
                        MigrationEvent::ClaimTransition(ClaimTransitionEvent {
                            tenant_id: record.tenant_id.clone(),
                            claim_id: transition.claim_id.clone(),
                            expected_system_from: transition.expected_system_from,
                            new_status: transition.new_status,
                            superseded_by: transition.superseded_by.clone(),
                        }),
                        seq,
                    )?;
                }
            }
            _ => {}
        },
        DurableRecord::Integration(record) => {
            if let IntegrationOperation::CreateLabeledResource { object, .. }
            | IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object }
            | IntegrationOperation::WriteAuthorizedResource { object, .. } = &record.operation
            {
                sink(MigrationEvent::Resource(object.clone()), seq)?;
            }
            match &record.operation {
                IntegrationOperation::IngestObservationBatch { publication } => {
                    for object in publication.writes() {
                        sink(MigrationEvent::Resource(object.clone()), seq)?;
                    }
                }
                IntegrationOperation::UpsertMemory { memory }
                | IntegrationOperation::DeleteMemory { memory } => {
                    sink(MigrationEvent::Memory(memory.clone()), seq)?;
                }
                IntegrationOperation::ExpireMemoryBatch { batch } => {
                    memory_ttl::validate_batch_envelope(record)?;
                    for transition in &batch.transitions {
                        sink(
                            MigrationEvent::MemoryExpiration(MemoryExpirationEvent {
                                tenant_id: record.tenant_id.clone(),
                                cutoff: batch.cutoff,
                                transition: transition.clone(),
                            }),
                            seq,
                        )?;
                    }
                }
                IntegrationOperation::ConsolidateMemory { memory, .. } => {
                    sink(MigrationEvent::Memory(memory.as_ref().clone()), seq)?;
                }
                _ => {}
            }
        }
    }
    if let DurableRecord::Integration(record) = record
        && let IntegrationOperation::UpdateObjectLabels { application: app } = &record.operation
    {
        sink(
            MigrationEvent::IdentityAssertion(IdentityAssertion {
                target: identity::IdentityEvent {
                    tenant: record.tenant_id.clone(),
                    id: app.value.target.id.clone(),
                    identity: identity::ObjectIdentity {
                        kind: app.value.target.kind,
                        version: app.value.object_version,
                        commit_seq: app.value.object_commit,
                        deleted: false,
                    },
                },
                label_commit: seq,
            }),
            seq,
        )?;
    }
    identity::visit(record, &mut |event| {
        sink(MigrationEvent::Identity(event), seq)
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contradiction() -> ContradictionRelation {
        let left = "claim-a".to_owned();
        let right = "claim-b".to_owned();
        ContradictionRelation {
            id: contradiction::format::relation_id("tenant-a", &left, &right),
            tenant_id: "tenant-a".into(),
            left_claim_id: left.clone(),
            right_claim_id: right.clone(),
            status: ContradictionStatus::Open,
            evidence_links: vec![
                ContradictionEvidenceLink {
                    claim_id: left.clone(),
                    evidence_id: "evidence-a".into(),
                    polarity: ContradictionEvidencePolarity::Support,
                },
                ContradictionEvidenceLink {
                    claim_id: left,
                    evidence_id: "evidence-b".into(),
                    polarity: ContradictionEvidencePolarity::Refute,
                },
                ContradictionEvidenceLink {
                    claim_id: right,
                    evidence_id: "evidence-b".into(),
                    polarity: ContradictionEvidencePolarity::Support,
                },
            ],
            reason_code: "VALUE_CONFLICT".into(),
            reason: "sources disagree".into(),
            created_commit_seq: 7,
            opened_commit_seq: 7,
            system_from: 7,
            system_to: None,
            resolution: None,
            resolved_commit_seq: None,
        }
    }

    #[test]
    fn transition_event_has_an_architecture_stable_golden() {
        let record = encode(
            MigrationEvent::ClaimTransition(ClaimTransitionEvent {
                tenant_id: "tenant-a".into(),
                claim_id: "claim-1".into(),
                expected_system_from: 7,
                new_status: ClaimStatus::Expired,
                superseded_by: Some("claim-2".into()),
            }),
            11,
        )
        .unwrap();
        assert_eq!(record.key().len(), EVENT_KEY_BYTES);
        assert_eq!(record.value().len(), 151);
        assert_eq!(
            *blake3::hash(record.key()).as_bytes(),
            [
                34, 234, 75, 250, 158, 16, 140, 106, 110, 44, 221, 234, 188, 60, 21, 249, 79, 126,
                102, 20, 162, 120, 233, 71, 126, 114, 170, 227, 95, 34, 91, 178,
            ]
        );
        assert_eq!(
            *blake3::hash(record.value()).as_bytes(),
            [
                117, 200, 61, 127, 179, 51, 27, 120, 111, 84, 200, 139, 193, 95, 179, 109, 9, 57,
                114, 52, 109, 60, 255, 81, 221, 5, 36, 226, 228, 44, 68, 150,
            ]
        );
        let (sequence, decoded) = decode(&record).unwrap();
        assert_eq!(sequence, 11);
        assert!(matches!(decoded, MigrationEvent::ClaimTransition(_)));
    }

    #[test]
    fn batch_operation_expands_to_independent_identity_sorted_events() {
        let transitions = vec![
            ClaimBatchTransitionItem {
                claim_id: "claim-1".into(),
                expected_system_from: 1,
            },
            ClaimBatchTransitionItem {
                claim_id: "claim-2".into(),
                expected_system_from: 2,
            },
        ];
        let aggregate_id = claim_batch_transition::batch_resource_id(
            "tenant-a",
            &transitions,
            ClaimStatus::Rejected,
        )
        .unwrap();
        let record = DurableRecord::Management(Box::new(ManagementRecord {
            format_version: 1,
            commit_seq: 3,
            committed_at: 3,
            tenant_id: "tenant-a".into(),
            idempotency_key: "batch-migration".into(),
            operation: ManagementOperation::ClaimBatchTransition {
                transitions,
                new_status: ClaimStatus::Rejected,
                reason: "migration test".into(),
            },
            audit: AuditEvent {
                id: "audit:batch-migration".into(),
                tenant_id: "tenant-a".into(),
                action: "claim.batch_transition".into(),
                subject: "migration-test".into(),
                object_ids: vec!["claim-1".into(), "claim-2".into()],
                outcome: "rejected".into(),
                timestamp: 3,
                commit_seq: 3,
                hook: None,
            },
            outbox: OutboxEvent {
                id: "outbox:batch-migration".into(),
                tenant_id: "tenant-a".into(),
                event_type: "claim.batch_transitioned".into(),
                aggregate_id,
                commit_seq: 3,
                created_at: 3,
                hook: None,
            },
        }));
        let mut encoded = Vec::new();
        encode_record_events(&record, &mut |event| {
            encoded.push(event);
            Ok(())
        })
        .unwrap();
        assert_eq!(encoded.len(), 4);
        let decoded = encoded
            .iter()
            .map(decode)
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert!(decoded.iter().all(|(seq, _)| *seq == 3));
        let ids = decoded
            .iter()
            .map(|(_, event)| event.identity().1)
            .collect::<Vec<_>>();
        assert_eq!(ids, ["claim-1", "claim-2", "claim-1", "claim-2"]);
        assert!(matches!(decoded[0].1, MigrationEvent::ClaimTransition(_)));
        assert!(matches!(decoded[1].1, MigrationEvent::ClaimTransition(_)));
        assert!(matches!(decoded[2].1, MigrationEvent::Identity(_)));
        assert!(matches!(decoded[3].1, MigrationEvent::Identity(_)));
    }

    #[test]
    fn contradiction_event_round_trips_with_its_reserved_portable_kind() {
        let relation = contradiction();
        let encoded = encode(MigrationEvent::Contradiction(relation.clone()), 7).unwrap();
        assert_eq!(encoded.key()[0], 5);
        let (sequence, decoded) = decode(&encoded).unwrap();
        assert_eq!(sequence, 7);
        let MigrationEvent::Contradiction(decoded) = decoded else {
            panic!("decoded the wrong migration event kind");
        };
        assert_eq!(decoded, relation);
    }

    #[test]
    fn memory_expiration_event_round_trips_without_copying_memory_content() {
        let expiration = MemoryExpirationEvent {
            tenant_id: "tenant-a".into(),
            cutoff: 20,
            transition: MemoryExpiryTransition {
                memory_id: "memory-1".into(),
                expected_version: 3,
                expected_expires_at: 20,
            },
        };
        let encoded = encode(MigrationEvent::MemoryExpiration(expiration.clone()), 9).unwrap();
        assert_eq!(encoded.key()[0], 7);
        assert!(
            !encoded
                .value()
                .windows(b"content".len())
                .any(|window| window == b"content")
        );
        let (sequence, decoded) = decode(&encoded).unwrap();
        assert_eq!(sequence, 9);
        let MigrationEvent::MemoryExpiration(decoded) = decoded else {
            panic!("decoded the wrong migration event kind");
        };
        assert_eq!(decoded.tenant_id, expiration.tenant_id);
        assert_eq!(decoded.cutoff, expiration.cutoff);
        assert_eq!(decoded.transition, expiration.transition);
    }
}
