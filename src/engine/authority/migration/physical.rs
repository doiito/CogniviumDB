//! Constant-identity state machine from sorted logical events to physical rows.

use super::super::*;
use super::event::{self, MigrationEvent};
use cognivium_external_sort::{SortRecord, SourceShape};
use cognivium_storage_api::HistoryMutation;

const PHYSICAL_KEY_SUFFIX_BYTES: usize = 9;

#[derive(Debug, Clone)]
enum Current {
    Resource(ResourceObject),
    Observation(Observation),
    Evidence(Evidence),
    Claim(Claim),
    Contradiction(ContradictionRelation),
    Memory(MemoryRecord),
    Identity(identity::IdentityEvent),
}

impl Current {
    fn identity(&self) -> (&str, &str) {
        match self {
            Self::Resource(value) => (&value.tenant_id, &value.id),
            Self::Observation(value) => (&value.tenant_id, &value.id),
            Self::Evidence(value) => (&value.tenant_id, &value.id),
            Self::Claim(value) => (&value.tenant_id, &value.id),
            Self::Contradiction(value) => (&value.tenant_id, &value.id),
            Self::Memory(value) => (&value.tenant_id, &value.id),
            Self::Identity(value) => (&value.tenant, &value.id),
        }
    }
}

#[derive(Debug)]
pub(super) struct PhysicalProjector {
    head: u64,
    source_digest: [u8; 32],
    group_key: Option<[u8; 33]>,
    current: Option<Current>,
    finished: bool,
}

impl PhysicalProjector {
    pub(super) fn new(head: u64, source_digest: [u8; 32]) -> Result<Self> {
        if head == 0 {
            return Err(corrupt_message(
                "nonempty migration projector requires a durable head",
            ));
        }
        Ok(Self {
            head,
            source_digest,
            group_key: None,
            current: None,
            finished: false,
        })
    }

    pub(super) fn map(
        &mut self,
        source: &SortRecord,
        sink: &mut dyn FnMut(SortRecord) -> Result<()>,
    ) -> Result<()> {
        if self.finished {
            return Err(corrupt_message("migration projector is already finished"));
        }
        let key: [u8; 33] = source
            .key()
            .get(..33)
            .ok_or_else(|| corrupt_message("migration identity key is truncated"))?
            .try_into()
            .expect("checked identity key");
        let (seq, event) = event::decode(source)?;
        if seq > self.head {
            return Err(corrupt_message(
                "migration event is newer than the durable head",
            ));
        }
        if self.group_key != Some(key) {
            self.group_key = Some(key);
            self.current = None;
        }
        self.apply(seq, event, sink)
    }

    pub(super) fn finish(&mut self, sink: &mut dyn FnMut(SortRecord) -> Result<()>) -> Result<()> {
        if self.finished {
            return Err(corrupt_message("migration projector finished twice"));
        }
        self.finished = true;
        emit(
            HistoryMutation {
                commit_seq: CommitSeq(self.head),
                mutation: identity::coverage_mutation(self.head, self.source_digest)?,
            },
            sink,
        )?;
        emit(
            HistoryMutation {
                commit_seq: CommitSeq(self.head),
                mutation: coverage_v2_mutation(self.head, self.source_digest)?,
            },
            sink,
        )?;
        emit(
            HistoryMutation {
                commit_seq: CommitSeq(self.head),
                mutation: coverage_v3_mutation(self.head, self.source_digest)?,
            },
            sink,
        )
    }

    fn apply(
        &mut self,
        seq: u64,
        event: MigrationEvent,
        sink: &mut dyn FnMut(SortRecord) -> Result<()>,
    ) -> Result<()> {
        let next = match (&self.current, event) {
            (previous, MigrationEvent::IdentityAssertion(assertion)) => {
                let Some(Current::Identity(previous)) = previous else {
                    return Err(corrupt_message(
                        "label migration target has no identity predecessor",
                    ));
                };
                let target = &assertion.target;
                if assertion.label_commit != seq
                    || target.tenant != previous.tenant
                    || target.id != previous.id
                    || target.identity.kind != previous.identity.kind
                    || target.identity.version != previous.identity.version
                    || target.identity.commit_seq != previous.identity.commit_seq
                    || seq <= previous.identity.commit_seq
                {
                    return Err(corrupt_message(
                        "label migration target differs from latest kind identity",
                    ));
                }
                Current::Identity(previous.clone())
            }
            (previous, MigrationEvent::Identity(value)) => {
                if value.identity.commit_seq != seq || value.identity.version == 0 {
                    return Err(corrupt_message("identity migration version is invalid"));
                }
                if let Some(previous) = previous {
                    let Current::Identity(previous) = previous else {
                        return Err(corrupt_message("identity migration domain mismatch"));
                    };
                    if previous.tenant != value.tenant
                        || previous.id != value.id
                        || previous.identity.kind != value.identity.kind
                        || previous.identity.commit_seq >= seq
                        || previous.identity.version >= value.identity.version
                    {
                        return Err(corrupt_message("identity migration predecessor is invalid"));
                    }
                }
                emit(
                    HistoryMutation {
                        commit_seq: CommitSeq(seq),
                        mutation: value.mutation()?,
                    },
                    sink,
                )?;
                Current::Identity(value)
            }
            (None, MigrationEvent::Resource(value)) => {
                if value.version != 1 || value.system_from != seq || value.system_to.is_some() {
                    return Err(corrupt_message(
                        "first resource migration version is invalid",
                    ));
                }
                emit_object(&value, seq, sink)?;
                Current::Resource(value)
            }
            (Some(Current::Resource(previous)), MigrationEvent::Resource(value)) => {
                same_identity(previous, &value)?;
                let expected_version = previous
                    .version
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("resource migration version exhausted"))?;
                if value.version != expected_version
                    || value.system_from != seq
                    || value.system_to.is_some()
                    || seq <= previous.system_from
                {
                    return Err(corrupt_message("resource migration predecessor is invalid"));
                }
                emit_closure(previous, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Resource(value)
            }
            (None, MigrationEvent::Memory(value)) => {
                if value.version != 1
                    || value.system_from != seq
                    || value.system_to.is_some()
                    || value.deleted
                {
                    return Err(corrupt_message("first Memory migration version is invalid"));
                }
                emit_object(&value, seq, sink)?;
                Current::Memory(value)
            }
            (Some(Current::Memory(previous)), MigrationEvent::Memory(value)) => {
                same_identity(previous, &value)?;
                let expected_version = previous
                    .version
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("Memory migration version exhausted"))?;
                if previous.deleted
                    || previous.system_to.is_some()
                    || value.version != expected_version
                    || value.system_from != seq
                    || value.system_to.is_some()
                    || seq <= previous.system_from
                {
                    return Err(corrupt_message("Memory migration predecessor is invalid"));
                }
                if value.deleted {
                    let expected = MemoryRecord {
                        version: expected_version,
                        system_from: seq,
                        system_to: None,
                        deleted: true,
                        ..previous.clone()
                    };
                    if expected != value {
                        return Err(corrupt_message(
                            "Memory migration tombstone differs from its predecessor",
                        ));
                    }
                }
                emit_closure(previous, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Memory(value)
            }
            (Some(Current::Memory(previous)), MigrationEvent::MemoryExpiration(expiration)) => {
                let value = memory_ttl::project_expiration(
                    previous,
                    &expiration.tenant_id,
                    seq,
                    &expiration.transition,
                    expiration.cutoff,
                )?;
                emit_closure(previous, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Memory(value)
            }
            (None, MigrationEvent::MemoryExpiration(_)) => {
                return Err(corrupt_message(
                    "Memory expiration migration has no predecessor",
                ));
            }
            (None, MigrationEvent::Observation(value)) => {
                if value.commit_seq != seq {
                    return Err(corrupt_message(
                        "first observation migration version is invalid",
                    ));
                }
                observation_quarantine::validate_observation_shape(&value)?;
                emit_observation_schedule(None, &value, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Observation(value)
            }
            (Some(Current::Observation(previous)), MigrationEvent::Observation(value)) => {
                same_identity(previous, &value)?;
                if previous.status != ObservationStatus::ReviewRequired
                    || value.status != ObservationStatus::Committed
                    || value.commit_seq != seq
                    || seq <= previous.commit_seq
                    || serde_json::to_vec(&previous.input)? != serde_json::to_vec(&value.input)?
                    || serde_json::to_vec(&previous.violations)?
                        != serde_json::to_vec(&value.violations)?
                    || previous.created_at != value.created_at
                {
                    return Err(corrupt_message(
                        "observation migration predecessor is invalid",
                    ));
                }
                observation_quarantine::validate_observation_shape(&value)?;
                emit_observation_schedule(Some(previous), &value, seq, sink)?;
                emit_closure(previous, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Observation(value)
            }
            (
                Some(Current::Observation(previous)),
                MigrationEvent::ObservationExpiration(expiration),
            ) => {
                if expiration.tenant_id != previous.tenant_id
                    || expiration.observation_id != previous.id
                {
                    return Err(corrupt_message(
                        "observation expiration migration identity mismatch",
                    ));
                }
                let value = observation_quarantine::expire_observation(
                    previous,
                    expiration.expected_commit_seq,
                    expiration.expected_status,
                    expiration.expected_expires_at,
                    expiration.expected_policy_version,
                    seq,
                )?;
                emit_observation_schedule(Some(previous), &value, seq, sink)?;
                emit_closure(previous, seq, sink)?;
                emit_object(&value, seq, sink)?;
                Current::Observation(value)
            }
            (None, MigrationEvent::Evidence(value)) => {
                if value.commit_seq != seq {
                    return Err(corrupt_message("evidence migration sequence is invalid"));
                }
                emit_object(&value, seq, sink)?;
                Current::Evidence(value)
            }
            (Some(Current::Evidence(_)), MigrationEvent::Evidence(_)) => {
                return Err(corrupt_message(
                    "evidence migration contains a second identity version",
                ));
            }
            (None, MigrationEvent::Claim(value)) => {
                if value.system_from != seq || value.system_to.is_some() {
                    return Err(corrupt_message("first claim migration version is invalid"));
                }
                emit_object(&value, seq, sink)?;
                Current::Claim(value)
            }
            (Some(Current::Claim(previous)), MigrationEvent::ClaimTransition(transition)) => {
                if transition.tenant_id != previous.tenant_id
                    || transition.claim_id != previous.id
                    || transition.expected_system_from != previous.system_from
                    || previous.system_to.is_some()
                    || seq <= previous.system_from
                {
                    return Err(corrupt_message("claim migration predecessor is invalid"));
                }
                claim_lifecycle::validate_transition(
                    previous.status,
                    transition.new_status,
                    transition.superseded_by.as_deref(),
                )
                .map_err(|violation| {
                    corrupt_message(violation.message(previous.status, transition.new_status))
                })?;
                emit_closure(previous, seq, sink)?;
                let mut value = previous.clone();
                value.status = transition.new_status;
                value.system_from = seq;
                value.system_to = None;
                value.superseded_by = transition.superseded_by;
                emit_object(&value, seq, sink)?;
                Current::Claim(value)
            }
            (None, MigrationEvent::ClaimTransition(_)) => {
                return Err(corrupt_message(
                    "claim migration transition has no predecessor",
                ));
            }
            (None, MigrationEvent::ObservationExpiration(_)) => {
                return Err(corrupt_message(
                    "observation expiration migration has no predecessor",
                ));
            }
            (Some(Current::Claim(_)), MigrationEvent::Claim(_)) => {
                return Err(corrupt_message(
                    "claim migration contains a second create event",
                ));
            }
            (None, MigrationEvent::Contradiction(value)) => {
                contradiction::validation::validate_relation(&value, true)?;
                if value.status != ContradictionStatus::Open
                    || value.created_commit_seq != seq
                    || value.opened_commit_seq != seq
                {
                    return Err(corrupt_message(
                        "first contradiction migration version is invalid",
                    ));
                }
                emit_contradiction(&value, seq, sink)?;
                Current::Contradiction(value)
            }
            (Some(Current::Contradiction(previous)), MigrationEvent::Contradiction(value)) => {
                contradiction::validation::validate_relation(&value, true)?;
                if previous.tenant_id != value.tenant_id
                    || previous.id != value.id
                    || previous.left_claim_id != value.left_claim_id
                    || previous.right_claim_id != value.right_claim_id
                    || previous.created_commit_seq != value.created_commit_seq
                    || seq <= previous.system_from
                    || !matches!(
                        (previous.status, value.status),
                        (ContradictionStatus::Open, ContradictionStatus::Resolved)
                            | (ContradictionStatus::Resolved, ContradictionStatus::Open)
                    )
                {
                    return Err(corrupt_message(
                        "contradiction migration predecessor is invalid",
                    ));
                }
                emit_contradiction(&value, seq, sink)?;
                Current::Contradiction(value)
            }
            (Some(current), event) => {
                let (current_tenant, current_id) = current.identity();
                let (event_tenant, event_id) = event_identity(&event);
                return Err(corrupt_message(format!(
                    "migration identity digest collision or domain mismatch: {current_tenant}/{current_id} versus {event_tenant}/{event_id}"
                )));
            }
        };
        self.current = Some(next);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::engine::authority) struct PhysicalShape {
    records: u64,
    key_bytes: u64,
    value_bytes: u64,
    maximum_key_bytes: u32,
    maximum_value_bytes: u32,
}

impl PhysicalShape {
    pub(in crate::engine::authority) fn observe(&mut self, record: &SortRecord) -> Result<()> {
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| corrupt_message("physical migration row count overflows"))?;
        self.key_bytes = self
            .key_bytes
            .checked_add(record.key().len() as u64)
            .ok_or_else(|| corrupt_message("physical migration key bytes overflow"))?;
        self.value_bytes = self
            .value_bytes
            .checked_add(record.value().len() as u64)
            .ok_or_else(|| corrupt_message("physical migration value bytes overflow"))?;
        self.maximum_key_bytes = self.maximum_key_bytes.max(
            u32::try_from(record.key().len())
                .map_err(|_| corrupt_message("physical migration key exceeds u32"))?,
        );
        self.maximum_value_bytes = self.maximum_value_bytes.max(
            u32::try_from(record.value().len())
                .map_err(|_| corrupt_message("physical migration value exceeds u32"))?,
        );
        Ok(())
    }

    pub(in crate::engine::authority) fn source_shape(self) -> SourceShape {
        SourceShape {
            records: self.records,
            key_bytes: self.key_bytes,
            value_bytes: self.value_bytes,
            maximum_key_bytes: self.maximum_key_bytes,
            maximum_value_bytes: self.maximum_value_bytes,
        }
    }
}

pub(in crate::engine::authority) fn decode_physical(
    record: SortRecord,
) -> cognivium_common::Result<HistoryMutation> {
    let (key, value) = record.into_parts();
    if key.len() <= PHYSICAL_KEY_SUFFIX_BYTES || key[key.len() - PHYSICAL_KEY_SUFFIX_BYTES] != 0 {
        return Err(stable("physical migration key is invalid"));
    }
    let sequence = u64::from_be_bytes(
        key[key.len() - 8..]
            .try_into()
            .expect("fixed physical sequence"),
    );
    let resource = std::str::from_utf8(&key[..key.len() - PHYSICAL_KEY_SUFFIX_BYTES])
        .map_err(|_| stable("physical migration key is not UTF-8"))?;
    let row: HistoryMutation =
        serde_json::from_slice(&value).map_err(|_| stable("physical migration row is invalid"))?;
    if row.commit_seq.0 != sequence || row.mutation.resource_id.as_str() != resource {
        return Err(stable("physical migration key and row identity disagree"));
    }
    Ok(row)
}

fn emit_object<T: AuthorityObject>(
    value: &T,
    seq: u64,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    emit(
        HistoryMutation {
            commit_seq: CommitSeq(seq),
            mutation: object_mutation(value)?,
        },
        sink,
    )
}

fn emit_observation_schedule(
    previous: Option<&Observation>,
    next: &Observation,
    seq: u64,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    let mut mutations = Vec::with_capacity(2);
    observation_quarantine::append_schedule_transition(previous, next, &mut mutations)?;
    for mutation in mutations {
        emit(
            HistoryMutation {
                commit_seq: CommitSeq(seq),
                mutation,
            },
            sink,
        )?;
    }
    Ok(())
}

fn emit_closure<T: AuthorityObject>(
    value: &T,
    seq: u64,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    emit(
        HistoryMutation {
            commit_seq: CommitSeq(seq),
            mutation: closure_mutation(value, seq)?,
        },
        sink,
    )
}

fn emit_contradiction(
    value: &ContradictionRelation,
    seq: u64,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    emit(
        HistoryMutation {
            commit_seq: CommitSeq(seq),
            mutation: contradiction::format::relation_mutation(value)?,
        },
        sink,
    )?;
    for mutation in contradiction::format::endpoint_puts(value)? {
        emit(
            HistoryMutation {
                commit_seq: CommitSeq(seq),
                mutation,
            },
            sink,
        )?;
    }
    Ok(())
}

pub(in crate::engine::authority) fn emit(
    row: HistoryMutation,
    sink: &mut dyn FnMut(SortRecord) -> Result<()>,
) -> Result<()> {
    let mut key = Vec::new();
    key.try_reserve_exact(
        row.mutation
            .resource_id
            .as_str()
            .len()
            .checked_add(PHYSICAL_KEY_SUFFIX_BYTES)
            .ok_or_else(|| corrupt_message("physical migration key length overflows"))?,
    )
    .map_err(|_| corrupt_message("physical migration key allocation failed"))?;
    key.extend_from_slice(row.mutation.resource_id.as_str().as_bytes());
    key.push(0);
    key.extend_from_slice(&row.commit_seq.0.to_be_bytes());
    let value = serde_json::to_vec(&row)?;
    sink(SortRecord::new(key, value).map_err(integration_corruption)?)
}

fn same_identity<T: AuthorityObject>(previous: &T, next: &T) -> Result<()> {
    if previous.tenant() != next.tenant() || previous.id() != next.id() {
        return Err(corrupt_message(
            "migration identity digest collision changed the logical identity",
        ));
    }
    Ok(())
}

fn event_identity(event: &MigrationEvent) -> (&str, &str) {
    match event {
        MigrationEvent::Resource(value) => (&value.tenant_id, &value.id),
        MigrationEvent::Observation(value) => (&value.tenant_id, &value.id),
        MigrationEvent::ObservationExpiration(value) => (&value.tenant_id, &value.observation_id),
        MigrationEvent::Evidence(value) => (&value.tenant_id, &value.id),
        MigrationEvent::Claim(value) => (&value.tenant_id, &value.id),
        MigrationEvent::ClaimTransition(value) => (&value.tenant_id, &value.claim_id),
        MigrationEvent::Contradiction(value) => (&value.tenant_id, &value.id),
        MigrationEvent::Memory(value) => (&value.tenant_id, &value.id),
        MigrationEvent::MemoryExpiration(value) => (&value.tenant_id, &value.transition.memory_id),
        MigrationEvent::Identity(value) => (&value.tenant, &value.id),
        MigrationEvent::IdentityAssertion(value) => (&value.target.tenant, &value.target.id),
    }
}

fn stable(message: impl Into<String>) -> cognivium_common::StableError {
    cognivium_common::StableError::new("PROJECTION_MIGRATION_PHYSICAL", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn working_memory() -> MemoryRecord {
        MemoryRecord {
            id: "memory-1".into(),
            tenant_id: "tenant-a".into(),
            kind: MemoryKind::Working,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"text": "expires"}),
            text: "expires".into(),
            source_digest: None,
            provenance_ids: Vec::new(),
            event_time: Some(9),
            expires_at: Some(10),
            version: 1,
            system_from: 1,
            system_to: None,
            deleted: false,
            derivation: None,
        }
    }

    fn claim() -> Claim {
        Claim {
            id: "claim-1".into(),
            tenant_id: "tenant-a".into(),
            subject: "entity:a".into(),
            predicate: "state".into(),
            object: TypedValue::String("online".into()),
            status: ClaimStatus::Verified,
            valid_from: 0,
            valid_to: None,
            system_from: 1,
            system_to: None,
            evidence_ids: vec!["evidence-1".into()],
            confidence: 0.99,
            text: "entity a is online".into(),
            embedding: vec![1.0, 0.0],
            observation_id: "observation-1".into(),
            attributes: BTreeMap::new(),
            superseded_by: None,
        }
    }

    fn contradiction(status: ContradictionStatus, sequence: u64) -> ContradictionRelation {
        let left = "claim-a".to_owned();
        let right = "claim-b".to_owned();
        let resolution =
            (status == ContradictionStatus::Resolved).then(|| ContradictionResolution {
                kind: ContradictionResolutionKind::DominantClaim,
                dominant_claim_id: Some(left.clone()),
                resolver: ContradictionResolver {
                    kind: ContradictionResolverKind::Reviewer,
                    id: "reviewer".into(),
                    version: None,
                },
                reason_code: "SOURCE_AUTHORITY".into(),
                reason: "left source prevails".into(),
            });
        ContradictionRelation {
            id: contradiction::format::relation_id("tenant-a", &left, &right),
            tenant_id: "tenant-a".into(),
            left_claim_id: left.clone(),
            right_claim_id: right.clone(),
            status,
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
            system_from: sequence,
            system_to: None,
            resolution,
            resolved_commit_seq: (status == ContradictionStatus::Resolved).then_some(sequence),
        }
    }

    #[test]
    fn illegal_transition_emits_neither_closure_nor_replacement_object() {
        let create = event::encode(MigrationEvent::Claim(claim()), 1).unwrap();
        let invalid = event::encode(
            MigrationEvent::ClaimTransition(super::super::event::ClaimTransitionEvent {
                tenant_id: "tenant-a".into(),
                claim_id: "claim-1".into(),
                expected_system_from: 1,
                new_status: ClaimStatus::Verified,
                superseded_by: None,
            }),
            2,
        )
        .unwrap();
        let mut projector = PhysicalProjector::new(2, [0x5a; 32]).unwrap();
        let mut output = Vec::new();
        projector
            .map(&create, &mut |record| {
                output.push(record);
                Ok(())
            })
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(matches!(
            projector.map(&invalid, &mut |record| {
                output.push(record);
                Ok(())
            }),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(output.len(), 1);
    }

    #[test]
    fn invalid_memory_expiration_emits_neither_closure_nor_tombstone() {
        let create = event::encode(MigrationEvent::Memory(working_memory()), 1).unwrap();
        let invalid = event::encode(
            MigrationEvent::MemoryExpiration(super::super::event::MemoryExpirationEvent {
                tenant_id: "tenant-a".into(),
                cutoff: 10,
                transition: MemoryExpiryTransition {
                    memory_id: "memory-1".into(),
                    expected_version: 2,
                    expected_expires_at: 10,
                },
            }),
            2,
        )
        .unwrap();
        let mut projector = PhysicalProjector::new(2, [0x5a; 32]).unwrap();
        let mut output = Vec::new();
        projector
            .map(&create, &mut |record| {
                output.push(record);
                Ok(())
            })
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(matches!(
            projector.map(&invalid, &mut |record| {
                output.push(record);
                Ok(())
            }),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(output.len(), 1);
    }

    #[test]
    fn coverage_physical_event_has_an_architecture_stable_golden() {
        let mut projector = PhysicalProjector::new(19, [0x5a; 32]).unwrap();
        let mut output = Vec::new();
        projector
            .finish(&mut |record| {
                output.push(record);
                Ok(())
            })
            .unwrap();
        assert_eq!(output.len(), 3);
        let record = &output[1];
        assert_eq!(
            &record.key()[..record.key().len() - PHYSICAL_KEY_SUFFIX_BYTES],
            coverage_v2_key(19).as_str().as_bytes()
        );
        assert_eq!(
            *blake3::hash(record.key()).as_bytes(),
            [
                176, 177, 11, 223, 91, 56, 34, 234, 165, 160, 24, 219, 167, 45, 185, 170, 234, 72,
                159, 103, 64, 139, 75, 5, 5, 191, 36, 238, 223, 20, 129, 14,
            ]
        );
        assert_eq!(
            *blake3::hash(record.value()).as_bytes(),
            [
                145, 132, 245, 97, 97, 190, 171, 82, 231, 230, 59, 198, 58, 242, 67, 60, 79, 152,
                126, 39, 234, 112, 104, 50, 200, 244, 124, 194, 232, 239, 68, 230,
            ]
        );
        let decoded = decode_physical(record.clone()).unwrap();
        assert_eq!(decoded.commit_seq, CommitSeq(19));
        let record = &output[2];
        assert_eq!(
            &record.key()[..record.key().len() - PHYSICAL_KEY_SUFFIX_BYTES],
            coverage_v3_key(19).as_str().as_bytes()
        );
        let decoded = decode_physical(record.clone()).unwrap();
        assert_eq!(decoded.commit_seq, CommitSeq(19));
    }

    #[test]
    fn contradiction_versions_emit_primary_and_both_endpoint_rows() {
        let open = event::encode(
            MigrationEvent::Contradiction(contradiction(ContradictionStatus::Open, 7)),
            7,
        )
        .unwrap();
        let resolved = event::encode(
            MigrationEvent::Contradiction(contradiction(ContradictionStatus::Resolved, 8)),
            8,
        )
        .unwrap();
        let mut projector = PhysicalProjector::new(8, [0x5a; 32]).unwrap();
        let mut output = Vec::new();
        projector
            .map(&open, &mut |record| {
                output.push(record);
                Ok(())
            })
            .unwrap();
        assert_eq!(output.len(), 3);
        projector
            .map(&resolved, &mut |record| {
                output.push(record);
                Ok(())
            })
            .unwrap();
        assert_eq!(output.len(), 6);
        let decoded = output
            .into_iter()
            .map(decode_physical)
            .collect::<cognivium_common::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            decoded
                .iter()
                .filter(|row| row.commit_seq == CommitSeq(7))
                .count(),
            3
        );
        assert_eq!(
            decoded
                .iter()
                .filter(|row| row.commit_seq == CommitSeq(8))
                .count(),
            3
        );
    }
}
