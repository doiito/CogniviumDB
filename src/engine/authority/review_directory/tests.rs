use super::*;
use cognivium_storage_api::SnapshotRow;
mod native;

pub(super) fn stored_record(db: &Database, seq: u64) -> DurableRecord {
    let snapshot = db.storage.snapshot(CommitSeq(seq)).unwrap();
    let key = ResourceId::parse(format!("system:wal-record:{seq}")).unwrap();
    let row = snapshot.get_row(&key).unwrap().unwrap();
    serde_json::from_slice(&row.payload).unwrap()
}

pub(super) fn input(confidence: f32) -> ObservationInput {
    serde_json::from_value(serde_json::json!({
        "subject":"entity:review-projection","predicate":"state","object":{"type":"string","value":"candidate"},
        "valid_from":0,"confidence":confidence,"text":"review projection payload","embedding":[],
        "evidence":{"artifact_uri":"urn:review:projection","content_hash":"sha256:review","locator":"line:1","trust":0.9}
    })).unwrap()
}
pub(super) fn observation(status: ObservationStatus, seq: u64) -> Observation {
    Observation {
        id: "observation:projection".into(),
        tenant_id: "tenant-review".into(),
        idempotency_key: "projection-create".into(),
        status,
        input: input(0.7),
        violations: Vec::new(),
        created_at: -7,
        commit_seq: seq,
        artifact_ref: None,
        quarantine: None,
    }
}
pub(super) fn record(observation: Observation) -> DurableRecord {
    DurableRecord::Knowledge(Box::new(TransactionRecord {
        format_version: 1,
        commit_seq: observation.commit_seq,
        committed_at: observation.created_at,
        knowledge_promotion_hook: None,
        evidence: None,
        claim: None,
        audit: AuditEvent {
            id: "audit:projection".into(),
            tenant_id: observation.tenant_id.clone(),
            action: "knowledge.ingest".into(),
            subject: "fixture".into(),
            object_ids: vec![observation.id.clone()],
            outcome: "review_required".into(),
            timestamp: observation.created_at,
            commit_seq: observation.commit_seq,
            hook: None,
        },
        outbox: None,
        observation,
    }))
}
pub(super) fn key(observation: &Observation) -> ResourceId {
    let stamp = stamp(observation).unwrap();
    ResourceId::parse(
        format::Key::for_entry(stamp.bindings, stamp.status, stamp.created_at)
            .as_str()
            .to_owned(),
    )
    .unwrap()
}
pub(super) fn decode<'a>(
    row: &'a SnapshotRow,
    observation: &Observation,
    head: u64,
) -> format::Decoded<'a> {
    format::decode(
        format::Row {
            key: row.resource_id.as_str(),
            type_url: &row.type_url,
            schema_version: row.schema_version,
            commit_seq: row.commit_seq.0,
            payload: &row.payload,
        },
        format::DecodeScope {
            tenant: bindings(&observation.tenant_id, &observation.id)
                .unwrap()
                .tenant,
            head,
            maximum_payload_bytes: format::payload_bytes(observation.id.len()).unwrap(),
        },
        |id| identity::key_digest(&observation.tenant_id, ObjectKind::Observation, id).ok(),
    )
    .unwrap()
}
pub(super) fn snapshot_row(mutation: Mutation, seq: u64) -> SnapshotRow {
    SnapshotRow {
        resource_id: mutation.resource_id,
        type_url: mutation.type_url,
        schema_version: mutation.schema_version,
        commit_seq: CommitSeq(seq),
        payload: mutation.payload,
    }
}

#[test]
fn canonical_adapter_uses_length_prefixed_tenant_and_existing_kind_identity() {
    let tenant = "租户:review";
    let id = "observation:α";
    let actual = bindings(tenant, id).unwrap();
    let mut bytes = b"cognivium.observation.review-directory.tenant.v1\0".to_vec();
    bytes.extend_from_slice(&(tenant.len() as u64).to_le_bytes());
    bytes.extend_from_slice(tenant.as_bytes());
    assert_eq!(actual.tenant, *blake3::hash(&bytes).as_bytes());
    let mut identity_bytes = b"cognivium.object.security-identity.key.v1\0".to_vec();
    identity_bytes.push(3);
    for field in [tenant, id] {
        identity_bytes.extend_from_slice(&(field.len() as u64).to_le_bytes());
        identity_bytes.extend_from_slice(field.as_bytes());
    }
    assert_eq!(actual.identity, *blake3::hash(&identity_bytes).as_bytes());
    assert_ne!(actual.tenant, bindings("租户:other", id).unwrap().tenant);
    assert_ne!(
        actual.identity,
        identity::key_digest(tenant, ObjectKind::Evidence, id).unwrap()
    );
    assert!(bindings("", id).is_err());
    assert!(bindings(tenant, "").is_err());
}

#[test]
fn all_statuses_without_quarantine_and_long_unicode_ids_produce_canonical_rows() {
    for status in [
        ObservationStatus::Committed,
        ObservationStatus::ReviewRequired,
        ObservationStatus::Rejected,
        ObservationStatus::Expired,
    ] {
        let mut observation = observation(status, 1);
        observation.id = "审核🧪".repeat(1500);
        let record = record(observation.clone());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut projection = WriteProjection::new(&record, Some(&memory), None)
            .unwrap()
            .unwrap();
        projection.transition(None, &observation).unwrap();
        let mut mutations = Vec::new();
        let owner = projection.finish(&mut mutations).unwrap();
        assert_eq!(mutations.len(), 1);
        assert_eq!(mutations[0].operation, MutationOperation::Put);
        let stored = snapshot_row(mutations.pop().unwrap(), 1);
        let decoded = decode(&stored, &observation, 1);
        assert_eq!(decoded.id, observation.id);
        assert_eq!(decoded.stamp.status, super::status(status));
        assert_eq!(
            stored.payload.len(),
            format::FIXED_BYTES + observation.id.len()
        );
        assert!(memory.usage().used > 0);
        drop(stored);
        drop(mutations);
        drop(owner);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn unchanged_key_has_single_put_and_status_change_has_atomic_delete_put() {
    let previous = observation(ObservationStatus::ReviewRequired, 1);
    for status in [
        ObservationStatus::ReviewRequired,
        ObservationStatus::Committed,
    ] {
        let mut next = previous.clone();
        next.commit_seq = 2;
        next.status = status;
        let record = record(next.clone());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut projection = WriteProjection::new(&record, Some(&memory), None)
            .unwrap()
            .unwrap();
        projection.transition(Some(&previous), &next).unwrap();
        let mut mutations = Vec::new();
        let owner = projection.finish(&mut mutations).unwrap();
        if status == ObservationStatus::ReviewRequired {
            assert_eq!(mutations.len(), 1);
        } else {
            assert_eq!(mutations.len(), 2);
            assert_eq!(mutations[0].operation, MutationOperation::Delete);
            assert_eq!(mutations[0].resource_id, key(&previous));
            assert!(mutations[0].payload.is_empty());
        }
        assert_eq!(mutations.last().unwrap().resource_id, key(&next));
        drop(mutations);
        drop(owner);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn invalid_predecessors_never_append_partial_directory_mutations() {
    let previous = observation(ObservationStatus::ReviewRequired, 1);
    for change in 0..5 {
        let mut next = previous.clone();
        next.commit_seq = 2;
        match change {
            0 => next.tenant_id.push('x'),
            1 => next.id.push('x'),
            2 => next.created_at += 1,
            3 => next.commit_seq = 1,
            _ => next.commit_seq = 0,
        }
        let record = record(next.clone());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut projection = WriteProjection::new(&record, Some(&memory), None)
            .unwrap()
            .unwrap();
        assert!(projection.transition(Some(&previous), &next).is_err());
        assert!(projection.finish(&mut Vec::new()).is_err());
        assert_eq!(memory.usage().used, 0);
    }
}
