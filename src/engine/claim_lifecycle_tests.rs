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

pub(super) fn wal_bytes(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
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
fn history_directory_limit_refuses_new_claim_before_wal_and_retries_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.history_directory_memory_hard_bytes = Some(1024);
    let db = Database::open(config.clone()).unwrap();
    let claim_id = db
        .ingest(
            "tenant-a",
            "first",
            claim_input("entity:a", "state", "online"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let before_wal = wal_bytes(directory.path());
    let before_head = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.ingest(
            "tenant-a",
            "second",
            claim_input("entity:b", "state", "online"),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before_head);
    assert_eq!(wal_bytes(directory.path()), before_wal);
    assert!(matches!(
        db.transition_claim(
            "tenant-a",
            &claim_id,
            "transition",
            &transition(1, ClaimStatus::Contested, None),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before_head);
    assert_eq!(wal_bytes(directory.path()), before_wal);
    drop(db);

    config.history_directory_memory_hard_bytes = Some(3072);
    let db = Database::open(config).unwrap();
    db.transition_claim(
        "tenant-a",
        &claim_id,
        "transition",
        &transition(1, ClaimStatus::Contested, None),
    )
    .unwrap();
    db.ingest(
        "tenant-a",
        "second",
        claim_input("entity:b", "state", "online"),
    )
    .unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, before_head + 2);
}

#[test]
fn indexed_claim_predecessor_rejects_wrong_identity_and_unindexed_vector() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let claim_id = db
        .ingest(
            "tenant-a",
            "first",
            claim_input("entity:a", "state", "online"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let mut state = db.state.write().unwrap();
    let current = state.knowledge.claims[&claim_id].clone();
    let ordinal = state
        .knowledge
        .open_claim_ordinal("tenant-a", &claim_id, current.system_from)
        .unwrap();
    assert_eq!(state.knowledge.claim_versions[ordinal].id, claim_id);
    assert!(
        state
            .knowledge
            .open_claim_ordinal("tenant-b", &claim_id, current.system_from)
            .is_err()
    );
    assert!(
        state
            .knowledge
            .open_claim_ordinal("tenant-a", &claim_id, current.system_from + 1)
            .is_err()
    );
    let current_from = current.system_from;
    let mut forged = current;
    forged.id = "unindexed".into();
    forged.system_to = Some(2);
    state.knowledge.claim_versions.push(forged);
    assert!(matches!(
        state
            .knowledge
            .open_claim_ordinal("tenant-a", &claim_id, current_from),
        Err(Error::Corruption { .. })
    ));
}

#[test]
#[ignore = "manual synthetic predecessor latency report"]
fn write_side_predecessor_latency_report() {
    use std::time::Instant;

    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let claim_id = db
        .ingest(
            "tenant-a",
            "first",
            claim_input("entity:a", "state", "online"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let mut state = db.state.write().unwrap();
    let target = state.knowledge.claims[&claim_id].clone();
    let unrelated = 4096;
    let admission = state
        .knowledge
        .reserve_history_admission(unrelated)
        .unwrap()
        .unwrap();
    state
        .knowledge
        .install_history_admission(admission)
        .unwrap();
    for index in 0..unrelated {
        let mut row = target.clone();
        row.tenant_id = format!("unrelated-{index}");
        row.id = format!("unrelated-claim-{index}");
        state.knowledge.append_claim_version(row).unwrap();
    }
    let mut indexed_ns = Vec::new();
    let mut scanned_ns = Vec::new();
    for sample in 0..30 {
        let mut indexed = || {
            let started = Instant::now();
            let ordinal = state
                .knowledge
                .open_claim_ordinal("tenant-a", &claim_id, target.system_from)
                .unwrap();
            std::hint::black_box(ordinal);
            indexed_ns.push(started.elapsed().as_nanos());
        };
        let mut scanned = || {
            let started = Instant::now();
            let ordinal = state
                .knowledge
                .claim_versions
                .iter()
                .enumerate()
                .rev()
                .find(|(_, row)| row.tenant_id == "tenant-a" && row.id == claim_id)
                .map(|(ordinal, _)| ordinal)
                .unwrap();
            std::hint::black_box(ordinal);
            scanned_ns.push(started.elapsed().as_nanos());
        };
        if sample % 2 == 0 {
            indexed();
            scanned();
        } else {
            scanned();
            indexed();
        }
    }
    indexed_ns.sort_unstable();
    scanned_ns.sort_unstable();
    println!(
        "unrelated={unrelated} samples=30 indexed_p50_ns={} scanned_p50_ns={}",
        indexed_ns[15], scanned_ns[15]
    );
}

#[test]
fn invalid_history_directory_limit_rejects_before_database_creation() {
    for hard_bytes in [
        0,
        ResourceGovernorConfig::default().retained_memory_hard_bytes + 1,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(directory.path());
        config.history_directory_memory_hard_bytes = Some(hard_bytes);
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

#[test]
fn recovery_refuses_history_directory_over_cap_without_changing_wal() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.history_directory_memory_hard_bytes = Some(2048);
    let db = Database::open(config.clone()).unwrap();
    for (key, subject) in [("first", "entity:a"), ("second", "entity:b")] {
        db.ingest("tenant-a", key, claim_input(subject, "state", "online"))
            .unwrap();
    }
    drop(db);
    let before_wal = wal_bytes(directory.path());

    config.history_directory_memory_hard_bytes = Some(1024);
    assert!(matches!(
        Database::open(config.clone()),
        Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
    ));
    assert_eq!(wal_bytes(directory.path()), before_wal);

    config.history_directory_memory_hard_bytes = Some(2048);
    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.verify().unwrap().commit_seq, 2);
    assert_eq!(
        reopened
            .current_claims("tenant-a", 0, None, 10)
            .unwrap()
            .len(),
        2
    );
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
            hook: None,
        },
        outbox: OutboxEvent {
            id: "outbox:corrupt".into(),
            tenant_id: "tenant-a".into(),
            event_type: "claim.transitioned".into(),
            aggregate_id: "claim:corrupt".into(),
            commit_seq: 2,
            created_at: 2,
            hook: None,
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
