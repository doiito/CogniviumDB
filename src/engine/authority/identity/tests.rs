use super::*;
use cognivium_storage_api::SnapshotRow;
use serde_json::json;

const KINDS: [ObjectKind; 11] = [
    ObjectKind::Claim,
    ObjectKind::Evidence,
    ObjectKind::Observation,
    ObjectKind::Resource,
    ObjectKind::Entity,
    ObjectKind::Artifact,
    ObjectKind::Chunk,
    ObjectKind::Memory,
    ObjectKind::Relationship,
    ObjectKind::Provenance,
    ObjectKind::ExecutionReceipt,
];

mod migration;
mod points;

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}
fn row(mutation: Mutation, seq: u64) -> SnapshotRow {
    SnapshotRow {
        resource_id: mutation.resource_id,
        type_url: mutation.type_url,
        schema_version: mutation.schema_version,
        payload: mutation.payload,
        commit_seq: CommitSeq(seq),
    }
}
fn identity(db: &Database, tenant: &str, kind: ObjectKind, id: &str) -> Result<ObjectIdentity> {
    let head = db.state.read().unwrap().commit_seq;
    LocalAuthoritySnapshot::capture(&db.storage, head, head)?.object_identity(
        tenant,
        kind,
        id,
        deadline(),
    )
}
fn resource_request(id: &str, version: Option<u64>, kind: &str) -> ResourceWriteRequest {
    let payload = match kind {
        "resource" => json!({"kind":kind,"iri":"urn:identity","scope":"test"}),
        "entity" => {
            json!({"kind":kind,"canonical_id":"urn:identity:entity","entity_type":"thing","state":"active"})
        }
        "artifact" => {
            json!({"kind":kind,"uri":"urn:artifact","content_digest":"sha256:12345678","mime_type":"text/plain","license":"MIT"})
        }
        "chunk" => {
            json!({"kind":kind,"artifact_id":"artifact","locator":"line:1","text":"chunk","content_digest":"sha256:abcdefgh"})
        }
        _ => unreachable!(),
    };
    serde_json::from_value(json!({"id":id,"expected_version":version,"payload":payload,
        "attributes":{"owner":"untrusted-owner","workspace":"untrusted-workspace","classification":"public"}})).unwrap()
}

#[test]
fn fixed_encoding_and_domain_separation_cover_every_business_kind() {
    let mut keys = BTreeSet::new();
    for (index, kind) in KINDS.into_iter().enumerate() {
        let value = ObjectIdentity {
            kind,
            version: match kind {
                ObjectKind::Claim | ObjectKind::Observation | ObjectKind::Relationship => 11,
                ObjectKind::Evidence | ObjectKind::Provenance | ObjectKind::ExecutionReceipt => 1,
                _ => 7,
            },
            commit_seq: 11,
            deleted: matches!(
                kind,
                ObjectKind::Resource
                    | ObjectKind::Entity
                    | ObjectKind::Artifact
                    | ObjectKind::Chunk
                    | ObjectKind::Memory
            ),
        };
        let digest = key_digest("tenant-a", kind, "object-a").unwrap();
        let stored = row(codec::mutation("tenant-a", "object-a", value).unwrap(), 11);
        assert_eq!(stored.payload.len(), 68);
        assert_eq!(stored.payload[10], u8::try_from(index + 1).unwrap());
        assert_eq!(codec::decode(&stored, digest, kind, 11).unwrap(), value);
        assert!(keys.insert(digest));
        assert_ne!(digest, key_digest("tenant-b", kind, "object-a").unwrap());
        assert_ne!(digest, key_digest("tenant-a", kind, "object-b").unwrap());
    }
    assert_ne!(
        key_digest("a", ObjectKind::Memory, "bc").unwrap(),
        key_digest("ab", ObjectKind::Memory, "c").unwrap()
    );
    assert!(key_digest("tenant-a", ObjectKind::SecurityPolicy, "policy").is_err());
    assert!(key_digest("", ObjectKind::Resource, "r").is_err());
    assert!(key_digest("tenant-a", ObjectKind::Resource, "").is_err());
    // Independent layout oracle: domain+kind+length-prefixed UTF-8, little endian.
    let mut input = b"cognivium.object.security-identity.key.v1\0".to_vec();
    input.push(4);
    input.extend_from_slice(&8_u64.to_le_bytes());
    input.extend_from_slice(b"tenant-a");
    input.extend_from_slice(&8_u64.to_le_bytes());
    input.extend_from_slice(b"object-a");
    assert_eq!(
        key_digest("tenant-a", ObjectKind::Resource, "object-a").unwrap(),
        *blake3::hash(&input).as_bytes()
    );
}

#[test]
fn invalid_identity_bindings_are_rejected_even_with_a_recomputed_crc() {
    let kind = ObjectKind::Resource;
    let digest = key_digest("tenant-a", kind, "r").unwrap();
    let valid = row(
        codec::mutation(
            "tenant-a",
            "r",
            ObjectIdentity {
                kind,
                version: 3,
                commit_seq: 9,
                deleted: false,
            },
        )
        .unwrap(),
        9,
    );
    for offset in [0, 8, 10, 11, 12, 16, 48, 56, 64] {
        let mut invalid = valid.clone();
        invalid.payload[offset] ^= 0xff;
        if offset < 64 {
            let crc = cognivium_common::checksum::hash(&invalid.payload[..64]);
            invalid.payload[64..].copy_from_slice(&crc.to_le_bytes());
        }
        if offset == 48 {
            invalid.payload[48..56].fill(0);
        }
        if offset == 56 {
            invalid.payload[56..64].copy_from_slice(&10_u64.to_le_bytes());
        }
        if offset == 48 || offset == 56 {
            let crc = cognivium_common::checksum::hash(&invalid.payload[..64]);
            invalid.payload[64..].copy_from_slice(&crc.to_le_bytes());
        }
        assert!(
            codec::decode(&invalid, digest, kind, 9).is_err(),
            "offset {offset}"
        );
    }
    for change in 0..5 {
        let mut invalid = valid.clone();
        match change {
            0 => invalid.schema_version = 2,
            1 => invalid.type_url.push('x'),
            2 => invalid.resource_id = codec::key([9; 32]),
            3 => invalid.commit_seq = CommitSeq(8),
            4 => invalid.payload.push(0),
            _ => unreachable!(),
        }
        assert!(codec::decode(&invalid, digest, kind, 9).is_err());
    }
    assert!(codec::decode(&valid, key_digest("tenant-b", kind, "r").unwrap(), kind, 9).is_err());
    assert!(codec::decode(&valid, digest, ObjectKind::Memory, 9).is_err());
}

#[test]
fn kind_specific_versions_and_tombstones_cannot_be_forged_with_valid_crc() {
    for kind in KINDS {
        let version = match kind {
            ObjectKind::Claim | ObjectKind::Observation | ObjectKind::Relationship => 11,
            _ => 1,
        };
        let value = ObjectIdentity {
            kind,
            version,
            commit_seq: 11,
            deleted: false,
        };
        let digest = key_digest("tenant-a", kind, "r").unwrap();
        for tombstone in [false, true] {
            let mut invalid = row(codec::mutation("tenant-a", "r", value).unwrap(), 11);
            if tombstone {
                invalid.payload[11] = 1;
            } else {
                invalid.payload[48..56].copy_from_slice(&12_u64.to_le_bytes());
            }
            let crc = cognivium_common::checksum::hash(&invalid.payload[..64]);
            invalid.payload[64..68].copy_from_slice(&crc.to_le_bytes());
            let result = codec::decode(&invalid, digest, kind, 11);
            let may_have_tombstone = matches!(
                kind,
                ObjectKind::Resource
                    | ObjectKind::Entity
                    | ObjectKind::Artifact
                    | ObjectKind::Chunk
                    | ObjectKind::Memory
            );
            assert_eq!(result.is_ok(), tombstone && may_have_tombstone);
        }
    }
}

#[test]
fn disk_identity_preserves_kind_history_tombstones_and_ignores_real_business_attributes() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    let first = db
        .upsert_resource(
            "tenant-a",
            "r1",
            &resource_request("same", None, "resource"),
        )
        .unwrap();
    assert_eq!(
        db.resource("tenant-a", "same", None).unwrap().attributes["owner"],
        "untrusted-owner"
    );
    let original = identity(&db, "tenant-a", ObjectKind::Resource, "same").unwrap();
    assert_eq!(
        (original.version, original.commit_seq, original.deleted),
        (1, first.commit_seq, false)
    );
    assert!(matches!(
        identity(&db, "tenant-b", ObjectKind::Resource, "same"),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        identity(&db, "tenant-a", ObjectKind::Memory, "same"),
        Err(Error::NotFound)
    ));
    db.upsert_resource(
        "tenant-a",
        "r2",
        &resource_request("same", Some(1), "entity"),
    )
    .unwrap();
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Resource, "same").unwrap(),
        original
    );
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Entity, "same")
            .unwrap()
            .version,
        2
    );
    db.upsert_resource(
        "tenant-a",
        "r3",
        &resource_request("same", Some(2), "resource"),
    )
    .unwrap();
    db.delete_resource(
        "tenant-a",
        "same",
        "delete",
        &DeleteRequest {
            expected_version: 3,
            reason: "history remains revocable".into(),
        },
    )
    .unwrap();
    let deleted = identity(&db, "tenant-a", ObjectKind::Resource, "same").unwrap();
    assert_eq!(deleted.version, 4);
    assert!(deleted.deleted);
    let head = db.state.read().unwrap().commit_seq;
    let old = LocalAuthoritySnapshot::capture(&db.storage, head, 1).unwrap();
    assert!(matches!(
        old.object_identity("tenant-a", ObjectKind::Resource, "same", deadline()),
        Err(Error::Conflict(_))
    ));
    let now = LocalAuthoritySnapshot::capture(&db.storage, head, head).unwrap();
    let expired = Deadline::after(Duration::ZERO);
    assert!(matches!(
        now.object_identity("tenant-a", ObjectKind::Resource, "same", expired),
        Err(Error::DeadlineExceeded)
    ));
    db.checkpoint().unwrap();
    {
        let mut state = db.state.write().unwrap();
        state.resource.resources.clear();
        state.resource.resource_versions.clear();
    }
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Resource, "same").unwrap(),
        deleted
    );
    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Resource, "same").unwrap(),
        deleted
    );
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Entity, "same")
            .unwrap()
            .version,
        2
    );
    db.verify().unwrap();
}

/// Independent public API writes for every modeled kind; the expected identity
/// inventory is never derived from the implementation's record visitor.
pub(in crate::engine) fn populate_all(db: &Database) -> Vec<(ObjectKind, String, u64, u64)> {
    let mut expected = Vec::new();
    for (kind, name) in [
        (ObjectKind::Resource, "resource"),
        (ObjectKind::Entity, "entity"),
        (ObjectKind::Artifact, "artifact"),
        (ObjectKind::Chunk, "chunk"),
    ] {
        let result = db
            .upsert_resource("tenant-a", name, &resource_request(name, None, name))
            .unwrap();
        expected.push((kind, result.id, 1, result.commit_seq));
    }
    let mut claims = Vec::new();
    for value in ["online", "offline"] {
        let input: ObservationInput = serde_json::from_value(json!({"subject":"entity:shared","predicate":"state",
            "object":{"type":"string","value":value},"valid_from":0,"valid_to":1000,"confidence":0.99,
            "text":value,"embedding":[1.0,0.0],"attributes":{"owner":"untrusted-claim-owner"},
            "evidence":{"artifact_uri":format!("urn:contradiction:{value}"),"content_hash":format!("sha256:{value}"),"locator":"line:1","trust":0.99}})).unwrap();
        let result = db.ingest("tenant-a", value, input).unwrap();
        let claim = db.state.read().unwrap().knowledge.claims[&result.claim_ids[0]].clone();
        assert_eq!(claim.attributes["owner"], "untrusted-claim-owner");
        expected.push((
            ObjectKind::Observation,
            result.external_observation_id,
            result.commit_seq,
            result.commit_seq,
        ));
        expected.push((
            ObjectKind::Evidence,
            claim.evidence_ids[0].clone(),
            1,
            result.commit_seq,
        ));
        claims.push(claim);
    }
    let request = OpenContradictionRequest {
        claims: [0, 1].map(|i| ContradictionClaimRef {
            claim_id: claims[i].id.clone(),
            expected_system_from: claims[i].system_from,
        }),
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: claims[0].id.clone(),
                evidence_id: claims[0].evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: claims[0].id.clone(),
                evidence_id: claims[1].evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: claims[1].id.clone(),
                evidence_id: claims[1].evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: claims[1].id.clone(),
                evidence_id: claims[0].evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
        ],
        expected_relation_system_from: None,
        actor: "reviewer".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "independent sources".into(),
    };
    let opened = db
        .open_contradiction("tenant-a", "open-relation", &request)
        .unwrap();
    expected.push((
        ObjectKind::Relationship,
        opened.resource_id,
        opened.commit_seq,
        opened.commit_seq,
    ));
    for claim in claims {
        expected.push((
            ObjectKind::Claim,
            claim.id,
            opened.commit_seq,
            opened.commit_seq,
        ));
    }
    let provenance = db.register_provenance("tenant-a", "provenance", &serde_json::from_value(json!({
        "id":"provenance","kind":"tool","external_id":"extractor","version":"1","digest":"sha256:12345678","producer_system":"runtime"})).unwrap()).unwrap();
    expected.push((
        ObjectKind::Provenance,
        provenance.id.clone(),
        1,
        provenance.commit_seq,
    ));
    let memory = db
        .upsert_memory(
            "tenant-a",
            "memory",
            &MemoryWriteRequest {
                id: Some("memory".into()),
                kind: MemoryKind::Episodic,
                agent_id: "agent".into(),
                content: json!({"owner":"untrusted"}),
                text: "completed inspection".into(),
                source_digest: None,
                provenance_ids: vec![provenance.id.clone()],
                event_time: Some(1000),
                expires_at: None,
                expected_version: None,
            },
        )
        .unwrap();
    expected.push((ObjectKind::Memory, memory.id, 1, memory.commit_seq));
    let receipt = db.record_execution("tenant-a", "receipt", &serde_json::from_value(json!({
        "id":"receipt","invocation_id":"invocation","producer_system":"runtime","started_at":10,"finished_at":20,
        "input_digest":"sha256:12345678","output_digest":"sha256:abcdefgh","external_provenance_ids":[provenance.id],"status":"succeeded"})).unwrap()).unwrap();
    expected.push((
        ObjectKind::ExecutionReceipt,
        receipt.id,
        1,
        receipt.commit_seq,
    ));
    assert_eq!(
        expected.iter().map(|x| x.0).collect::<BTreeSet<_>>(),
        KINDS.into_iter().collect()
    );
    expected
}

fn assert_inventory(db: &Database, expected: &[(ObjectKind, String, u64, u64)]) {
    for (kind, id, version, seq) in expected {
        let value = identity(db, "tenant-a", *kind, id).unwrap();
        assert_eq!(
            (value.kind, value.version, value.commit_seq, value.deleted),
            (*kind, *version, *seq, false)
        );
        assert!(matches!(
            identity(db, "tenant-b", *kind, id),
            Err(Error::NotFound)
        ));
    }
}

#[test]
fn every_modeled_business_kind_has_disk_identity_after_checkpoint_backup_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    let expected = populate_all(&db);
    assert_inventory(&db, &expected);
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    {
        let mut state = db.state.write().unwrap();
        state.resource.resources.clear();
        state.resource.resource_versions.clear();
        state.resource.memories.clear();
        state.resource.memory_versions.clear();
        state.resource.provenance.clear();
        state.resource.receipts.clear();
        state.knowledge.claims.clear();
        state.knowledge.claim_versions.clear();
        state.knowledge.observations.clear();
        state.knowledge.evidence.clear();
    }
    assert_inventory(&db, &expected);
    drop(db);
    let db = Database::open(config).unwrap();
    assert_inventory(&db, &expected);
    db.verify().unwrap();
    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_inventory(&restored, &expected);
    restored.verify().unwrap();
}

#[test]
fn ttl_tombstone_keeps_memory_identity_and_prepared_failures_do_not_publish_it() {
    let clock = test_clock::ClockGuard::install(1_700_000_000_000);
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    let expiry = now_millis() + 5000;
    let request = MemoryWriteRequest {
        id: Some("ttl".into()),
        kind: MemoryKind::Working,
        agent_id: "agent".into(),
        content: json!({}),
        text: "ttl".into(),
        source_digest: None,
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: Some(expiry),
        expected_version: None,
    };
    db.upsert_memory("tenant-a", "create", &request).unwrap();
    let before = identity(&db, "tenant-a", ObjectKind::Memory, "ttl").unwrap();
    assert!(db.upsert_memory("tenant-a", "bad-cas", &request).is_err());
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Memory, "ttl").unwrap(),
        before
    );
    clock.advance_to(expiry);
    let reaped = db
        .reap_expired_memories(
            "tenant-a",
            "reap",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!(reaped.reaped, 1);
    let after = identity(&db, "tenant-a", ObjectKind::Memory, "ttl").unwrap();
    assert_eq!(
        (after.version, after.commit_seq, after.deleted),
        (2, reaped.commit_seq, true)
    );
    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(
        identity(&db, "tenant-a", ObjectKind::Memory, "ttl").unwrap(),
        after
    );
}
