use super::*;

fn claim_input(subject: &str, predicate: &str, value: &str) -> ObservationInput {
    ObservationInput {
        subject: subject.into(),
        predicate: predicate.into(),
        object: TypedValue::String(value.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:lifecycle:{subject}:{predicate}:{value}"),
            content_hash: format!("sha256:{subject}:{predicate}:{value}"),
            locator: "line:1".into(),
            trust: 0.99,
        },
        text: format!("{subject} {predicate} {value}"),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn wal_bytes(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (path.clone(), fs::read(path).unwrap())
        })
        .collect()
}

fn transition(
    expected_system_from: u64,
    new_status: ClaimStatus,
    superseded_by: Option<String>,
) -> ClaimTransitionRequest {
    ClaimTransitionRequest {
        expected_system_from,
        new_status,
        superseded_by,
        actor: "lifecycle-reviewer".into(),
        reason: "lifecycle test decision".into(),
    }
}

#[test]
fn contested_claim_can_be_resolved_to_verified_with_time_travel_and_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let claim_id = db
        .ingest(
            "tenant-a",
            "create",
            claim_input("entity:a", "state", "online"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();

    let contested = db
        .transition_claim(
            "tenant-a",
            &claim_id,
            "contest",
            &transition(1, ClaimStatus::Contested, None),
        )
        .unwrap();
    assert_eq!(contested.commit_seq, 2);
    let resolved = db
        .transition_claim(
            "tenant-a",
            &claim_id,
            "resolve",
            &transition(2, ClaimStatus::Verified, None),
        )
        .unwrap();
    assert_eq!(resolved.commit_seq, 3);

    for (snapshot, expected) in [
        (1, ClaimStatus::Verified),
        (2, ClaimStatus::Contested),
        (3, ClaimStatus::Verified),
    ] {
        let claims = db
            .current_claims("tenant-a", 0, Some(snapshot), 10)
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].id, claim_id);
        assert_eq!(claims[0].status, expected);
    }
    assert_eq!(db.audit("tenant-a", 0, 10).unwrap().len(), 3);
    assert_eq!(db.outbox("tenant-a", 0, 10).unwrap().len(), 3);
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.verify().unwrap().commit_seq, 3);
    let current = reopened.current_claims("tenant-a", 0, None, 10).unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].status, ClaimStatus::Verified);
    assert_eq!(current[0].system_from, 3);
    assert_eq!(current[0].superseded_by, None);
}

#[test]
fn replacement_contract_rejects_every_invalid_shape_before_wal() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let primary = db
        .ingest(
            "tenant-a",
            "primary",
            claim_input("entity:a", "state", "old"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let cross_tenant = db
        .ingest(
            "tenant-b",
            "cross-tenant",
            claim_input("entity:a", "state", "other"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let different_slot = db
        .ingest(
            "tenant-a",
            "different-slot",
            claim_input("entity:a", "mode", "other"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let terminal = db
        .ingest(
            "tenant-a",
            "terminal",
            claim_input("entity:a", "state", "terminal"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    db.transition_claim(
        "tenant-a",
        &terminal,
        "terminal-expire",
        &transition(4, ClaimStatus::Expired, None),
    )
    .unwrap();
    let replacement = db
        .ingest(
            "tenant-a",
            "replacement",
            claim_input("entity:a", "state", "new"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let before_head = db.metrics().unwrap().commit_seq;
    assert_eq!(before_head, 6);
    let before_wal = wal_bytes(directory.path());

    let invalid = [
        transition(1, ClaimStatus::Verified, None),
        transition(1, ClaimStatus::Superseded, None),
        transition(1, ClaimStatus::Expired, Some(replacement.clone())),
        transition(1, ClaimStatus::Superseded, Some(primary.clone())),
        transition(1, ClaimStatus::Superseded, Some("missing-claim".into())),
        transition(1, ClaimStatus::Superseded, Some(cross_tenant)),
        transition(1, ClaimStatus::Superseded, Some(different_slot)),
        transition(1, ClaimStatus::Superseded, Some(terminal)),
    ];
    for (ordinal, request) in invalid.iter().enumerate() {
        assert!(
            matches!(
                db.transition_claim("tenant-a", &primary, &format!("invalid-{ordinal}"), request),
                Err(Error::InvalidInput(_) | Error::Conflict(_))
            ),
            "invalid request {ordinal} was accepted"
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before_head);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(before_head));
        assert_eq!(wal_bytes(directory.path()), before_wal);
        assert!(
            !db.state
                .read()
                .unwrap()
                .knowledge
                .management_idempotency
                .contains_key(&("tenant-a".into(), format!("invalid-{ordinal}")))
        );
    }

    let accepted = db
        .transition_claim(
            "tenant-a",
            &primary,
            "valid-replacement",
            &transition(1, ClaimStatus::Superseded, Some(replacement.clone())),
        )
        .unwrap();
    assert_eq!(accepted.commit_seq, 7);
    let state = db.state.read().unwrap();
    assert_eq!(
        state.knowledge.claims[&primary].status,
        ClaimStatus::Superseded
    );
    assert_eq!(
        state.knowledge.claims[&primary].superseded_by.as_deref(),
        Some(replacement.as_str())
    );
}

#[test]
fn durable_apply_and_authority_projection_reject_illegal_edges() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let claim_id = db
        .ingest(
            "tenant-a",
            "primary",
            claim_input("entity:a", "state", "old"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let record = ManagementRecord {
        format_version: 1,
        commit_seq: 2,
        committed_at: 2,
        tenant_id: "tenant-a".into(),
        idempotency_key: "corrupt-transition".into(),
        operation: ManagementOperation::ClaimTransition {
            claim_id: claim_id.clone(),
            expected_system_from: 1,
            new_status: ClaimStatus::Verified,
            superseded_by: None,
            reason: "illegal self transition".into(),
        },
        audit: AuditEvent {
            id: "audit:corrupt".into(),
            tenant_id: "tenant-a".into(),
            action: "claim.transition".into(),
            subject: "test".into(),
            object_ids: vec![claim_id],
            outcome: "invalid".into(),
            timestamp: 2,
            commit_seq: 2,
        },
        outbox: OutboxEvent {
            id: "outbox:corrupt".into(),
            tenant_id: "tenant-a".into(),
            event_type: "claim.transitioned".into(),
            aggregate_id: "claim:corrupt".into(),
            commit_seq: 2,
            created_at: 2,
        },
    };
    let durable = DurableRecord::Management(Box::new(record.clone()));
    let before_wal = wal_bytes(directory.path());
    assert!(matches!(
        db.prepare_storage_record(&durable),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(db.storage.head().unwrap(), CommitSeq(1));
    assert_eq!(wal_bytes(directory.path()), before_wal);

    let mut state = db.state.write().unwrap();
    let before_versions = state.knowledge.claim_versions.len();
    assert!(matches!(
        apply_management_record(&mut state, record),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(state.commit_seq, 1);
    assert_eq!(state.knowledge.claim_versions.len(), before_versions);
}
