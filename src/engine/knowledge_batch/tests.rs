use super::*;
use serde_json::json;

pub(super) fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(10))
}
pub(super) fn request(disposition: ObservationBatchDisposition) -> ObservationBatchRequest {
    let objects = [
        TypedValue::String("Alice".into()),
        TypedValue::Resource("urn:b".into()),
        TypedValue::Integer(0),
        TypedValue::Boolean(false),
        TypedValue::Json(json!({"source": [0, false]})),
    ];
    ObservationBatchRequest {
        binding: BTreeMap::from([
            ("contract".into(), json!("contract-1")),
            ("target".into(), json!("actual-db-1")),
        ]),
        disposition,
        actor: "agent:test".into(),
        reason: "source-checked graph".into(),
        items: objects
            .into_iter()
            .enumerate()
            .map(|(n, object)| ObservationBatchItem {
                idempotency_key: format!("item-{n}"),
                input: ObservationInput {
                    subject: "urn:a".into(),
                    predicate: format!("urn:predicate:{n}"),
                    object,
                    valid_from: 0,
                    valid_to: None,
                    confidence: 1.0,
                    evidence: EvidenceInput {
                        artifact_id: None,
                        artifact_uri: "s3://documents/source".into(),
                        content_hash: "hash".into(),
                        locator: "page:1".into(),
                        trust: 1.0,
                    },
                    text: "Alice source".into(),
                    embedding: vec![],
                    context_hash: None,
                    attributes: BTreeMap::from([(
                        "producer".into(),
                        json!({"page":1,"quote":"Alice"}),
                    )]),
                },
            })
            .collect(),
    }
}
pub(super) fn resources(
    preview: &ObservationBatchPreview,
) -> Result<Vec<ObservationBatchResource>> {
    Ok(vec![ObservationBatchResource {
        idempotency_key: format!("projection-{}", preview.batch_key),
        request: ResourceWriteRequest {
            id: Some(format!("candidate-{}", preview.batch_key)),
            payload: ResourcePayload::Resource {
                iri: "urn:candidate".into(),
                types: vec!["urn:graph-candidate".into()],
                scope: "project".into(),
            },
            attributes: BTreeMap::from([
                (
                    "observation".into(),
                    json!(preview.items.first().map(|i| &i.external_observation_id)),
                ),
                ("value".into(), json!(false)),
            ]),
            expected_version: None,
        },
    }])
}
pub(super) fn counts(db: &Database) -> (u64, usize, usize, usize) {
    let s = db.state.read().unwrap();
    (
        s.commit_seq,
        s.knowledge.observations.len(),
        s.knowledge.claims.len(),
        s.resource.resources.len(),
    )
}

#[test]
fn native_batch_commits_once_reopens_and_replays_original_response() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let request = request(ObservationBatchDisposition::Committed);
    let first = db
        .ingest_observations_batch("tenant", "batch-1", request.clone(), deadline(), resources)
        .unwrap();
    assert_eq!(first.commit_seq, 1);
    assert_eq!(counts(&db), (1, 5, 5, 1));
    assert!(
        first
            .items
            .iter()
            .all(|i| i.status == ObservationStatus::Committed && i.commit_seq == 1)
    );
    let reader = db
        .observation_batch_receipt("tenant", "batch-1", deadline())
        .unwrap();
    assert_eq!(
        reader.receipt.as_ref().unwrap().transaction_digest,
        first.transaction_digest
    );
    drop(reader);
    drop(db);
    let db = Database::open(config).unwrap();
    let second = db
        .ingest_observations_batch("tenant", "batch-1", request, deadline(), resources)
        .unwrap();
    assert!(second.idempotent_replay);
    assert_eq!(second.transaction_digest, first.transaction_digest);
    assert_eq!(
        serde_json::to_value(&second.items).unwrap(),
        serde_json::to_value(&first.items).unwrap()
    );
    assert_eq!(counts(&db), (1, 5, 5, 1));
}

#[test]
fn native_batch_bad_tail_and_projection_failure_leave_no_prefix_or_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let mut bad = request(ObservationBatchDisposition::Committed);
    bad.items.last_mut().unwrap().input.evidence.locator.clear();
    assert!(
        db.ingest_observations_batch("tenant", "bad", bad, deadline(), resources)
            .is_err()
    );
    assert_eq!(counts(&db), (0, 0, 0, 0));
    assert!(
        db.ingest_observations_batch(
            "tenant",
            "callback",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            |_| Err(Error::InvalidInput("projection rejected".into()))
        )
        .is_err()
    );
    assert_eq!(counts(&db), (0, 0, 0, 0));
    assert!(
        db.observation_batch_receipt("tenant", "bad", deadline())
            .unwrap()
            .receipt
            .is_none()
    );
}

#[test]
fn native_batch_uniform_pending_keeps_original_receipt_after_manual_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.auto_promote_confidence = 0.0;
    let db = Database::open(config).unwrap();
    let request = request(ObservationBatchDisposition::ReviewRequired);
    let original = db
        .ingest_observations_batch("tenant", "pending", request.clone(), deadline(), resources)
        .unwrap();
    assert_eq!(counts(&db), (1, 5, 0, 1));
    assert!(
        original
            .items
            .iter()
            .all(|i| i.status == ObservationStatus::ReviewRequired)
    );
    db.promote(
        "tenant",
        &original.items[0].external_observation_id,
        "review-1",
        &PromotionRequest {
            expected_commit_seq: 1,
            reviewer: "human".into(),
            reason: "checked".into(),
        },
    )
    .unwrap();
    let replay = db
        .ingest_observations_batch("tenant", "pending", request, deadline(), resources)
        .unwrap();
    assert_eq!(replay.items[0].status, ObservationStatus::ReviewRequired);
    assert!(replay.items[0].claim_ids.is_empty());
    assert_eq!(replay.commit_seq, 1);
    assert_eq!(counts(&db), (2, 5, 1, 1));
}

#[test]
fn native_batch_explicit_empty_graph_has_a_durable_replayable_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let mut request = request(ObservationBatchDisposition::Committed);
    request.items.clear();
    let first = db
        .ingest_observations_batch("tenant", "empty", request.clone(), deadline(), |_| {
            Ok(vec![])
        })
        .unwrap();
    assert!(first.items.is_empty());
    assert_eq!(counts(&db), (1, 0, 0, 0));
    assert!(
        db.ingest_observations_batch("tenant", "empty", request, deadline(), |_| Ok(vec![]))
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(counts(&db), (1, 0, 0, 0));
}

#[test]
fn native_batch_occupied_old_ingest_key_rejects_every_new_item() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let request = request(ObservationBatchDisposition::Committed);
    let last = request.items.last().unwrap();
    db.ingest("tenant", &last.idempotency_key, last.input.clone())
        .unwrap();
    let before = counts(&db);
    assert!(matches!(
        db.ingest_observations_batch("tenant", "occupied", request, deadline(), resources),
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&db), before);
    assert!(
        db.observation_batch_receipt("tenant", "occupied", deadline())
            .unwrap()
            .receipt
            .is_none()
    );
}

#[test]
fn native_batch_replay_rejects_input_and_projection_content_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let request = request(ObservationBatchDisposition::Committed);
    db.ingest_observations_batch("tenant", "identity", request.clone(), deadline(), resources)
        .unwrap();
    let mut changed = request.clone();
    changed.items[0].input.text.push_str(" changed");
    assert!(matches!(
        db.ingest_observations_batch("tenant", "identity", changed, deadline(), resources),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        db.ingest_observations_batch("tenant", "identity", request, deadline(), |preview| {
            let mut value = resources(preview)?;
            value[0]
                .request
                .attributes
                .insert("value".into(), json!(true));
            Ok(value)
        }),
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&db), (1, 5, 5, 1));
}

pub(super) fn shared_resource(key: &str) -> Vec<ObservationBatchResource> {
    vec![ObservationBatchResource {
        idempotency_key: key.into(),
        request: ResourceWriteRequest {
            id: Some("shared-resource".into()),
            payload: ResourcePayload::Resource {
                iri: "urn:shared".into(),
                types: vec![],
                scope: "project".into(),
            },
            attributes: BTreeMap::from([("enabled".into(), json!(false))]),
            expected_version: None,
        },
    }]
}
fn second_request() -> ObservationBatchRequest {
    let mut r = request(ObservationBatchDisposition::Committed);
    for i in &mut r.items {
        i.idempotency_key.push_str("-second");
    }
    r
}

#[test]
fn native_batch_exact_resource_reuse_preserves_version_and_legacy_alias_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(dir.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest_observations_batch(
        "tenant",
        "a",
        request(ObservationBatchDisposition::Committed),
        deadline(),
        |_| Ok(shared_resource("resource-a")),
    )
    .unwrap();
    let second = db
        .ingest_observations_batch("tenant", "b", second_request(), deadline(), |_| {
            Ok(shared_resource("resource-b"))
        })
        .unwrap();
    assert_eq!(second.resources[0].version, 1);
    assert_eq!(second.resources[0].commit_seq, 1);
    assert!(second.resources[0].idempotent_replay);
    assert_eq!(counts(&db), (2, 10, 10, 1));
    drop(db);
    let db = Database::open(config).unwrap();
    let r = shared_resource("resource-b").pop().unwrap();
    assert!(
        db.upsert_resource("tenant", &r.idempotency_key, &r.request)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(
        db.resource("tenant", "shared-resource", None)
            .unwrap()
            .version,
        1
    );
    assert_eq!(counts(&db), (2, 10, 10, 1));
}

#[test]
fn native_batch_deleted_resource_is_never_implicitly_recreated() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    db.ingest_observations_batch(
        "tenant",
        "a",
        request(ObservationBatchDisposition::Committed),
        deadline(),
        |_| Ok(shared_resource("resource-a")),
    )
    .unwrap();
    db.delete_resource(
        "tenant",
        "shared-resource",
        "delete-shared",
        &DeleteRequest {
            expected_version: 1,
            reason: "removed".into(),
        },
    )
    .unwrap();
    let before = counts(&db);
    assert!(matches!(
        db.ingest_observations_batch("tenant", "b", second_request(), deadline(), |_| Ok(
            shared_resource("resource-b")
        )),
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&db), before);
    assert!(matches!(
        db.resource("tenant", "shared-resource", None),
        Err(Error::NotFound)
    ));
}

#[test]
fn native_batch_same_key_concurrency_has_exactly_one_original_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let threads = (0..4)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || {
                db.ingest_observations_batch(
                    "tenant",
                    "same",
                    request(ObservationBatchDisposition::Committed),
                    deadline(),
                    resources,
                )
                .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let results = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.iter().filter(|r| !r.idempotent_replay).count(), 1);
    assert!(
        results
            .iter()
            .all(|r| r.transaction_digest == results[0].transaction_digest)
    );
    assert_eq!(counts(&db), (1, 5, 5, 1));
}

#[test]
fn native_batch_different_content_concurrency_has_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let threads = (0..2)
        .map(|n| {
            let db = db.clone();
            std::thread::spawn(move || {
                let mut r = request(ObservationBatchDisposition::Committed);
                r.items[0].input.text = format!("candidate-{n}");
                db.ingest_observations_batch("tenant", "contested", r, deadline(), resources)
            })
        })
        .collect::<Vec<_>>();
    let results = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::Conflict(_))))
            .count(),
        1
    );
    assert_eq!(counts(&db), (1, 5, 5, 1));
}

#[test]
fn native_batch_known_receipt_remains_readable_when_derived_state_is_unready() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let original = db
        .ingest_observations_batch(
            "tenant",
            "known",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            resources,
        )
        .unwrap();
    db.metrics.ready.store(false, Ordering::Release);
    let receipt = db
        .observation_batch_receipt("tenant", "known", deadline())
        .unwrap();
    assert_eq!(
        receipt.receipt.as_ref().unwrap().transaction_digest,
        original.transaction_digest
    );
    assert!(matches!(
        db.observation_batch_receipt("tenant", "missing", deadline()),
        Err(Error::RecoveryRequired { .. })
    ));
    assert!(matches!(
        db.ingest_observations_batch("tenant", "new", second_request(), deadline(), resources),
        Err(Error::RecoveryRequired { .. })
    ));
    db.metrics.ready.store(true, Ordering::Release);
}

#[test]
fn native_batch_commit_admission_and_receipt_read_share_the_original_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let guard = db.commit_lock.lock().unwrap();
    assert!(matches!(
        db.ingest_observations_batch(
            "tenant",
            "wait",
            request(ObservationBatchDisposition::Committed),
            Deadline::after(Duration::from_millis(1)),
            resources
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert!(matches!(
        db.observation_batch_receipt(
            "tenant",
            "missing",
            Deadline::after(Duration::from_millis(1))
        ),
        Err(Error::DeadlineExceeded)
    ));
    drop(guard);
    assert_eq!(counts(&db), (0, 0, 0, 0));
}

#[test]
fn native_batch_reuses_exact_legacy_resource_alias_without_changing_its_receipt() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let legacy = shared_resource("shared-candidate").pop().unwrap();
    let before = db
        .upsert_resource("tenant", &legacy.idempotency_key, &legacy.request)
        .unwrap();
    let original = db
        .ingest_observations_batch(
            "tenant",
            "coexist",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            |_| Ok(shared_resource("shared-candidate")),
        )
        .unwrap();
    assert_eq!(original.commit_seq, 2);
    assert_eq!(counts(&db), (2, 5, 5, 1));
    assert!(original.resources[0].idempotent_replay);
    assert_eq!(original.resources[0].trace_id, before.trace_id);
    assert_eq!(original.resources[0].commit_seq, before.commit_seq);
    drop(db);
    let db = Database::open(config).unwrap();
    let replay = db
        .upsert_resource("tenant", &legacy.idempotency_key, &legacy.request)
        .unwrap();
    assert_eq!(replay.trace_id, before.trace_id);
    assert_eq!(replay.commit_seq, before.commit_seq);
    assert_eq!(replay.version, before.version);
    assert!(replay.idempotent_replay);
    assert!(
        db.ingest_observations_batch(
            "tenant",
            "coexist",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            |_| Ok(shared_resource("shared-candidate"))
        )
        .unwrap()
        .idempotent_replay
    );
    assert_eq!(counts(&db), (2, 5, 5, 1));
}

#[test]
fn native_batch_rejects_alias_with_different_id_content_or_original_version() {
    for mode in 0..3 {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        let mut legacy = shared_resource("shared-candidate").pop().unwrap();
        if mode == 0 {
            legacy.request.id = Some("another-resource".into());
        }
        db.upsert_resource("tenant", &legacy.idempotency_key, &legacy.request)
            .unwrap();
        if mode != 0 {
            let mut update = legacy.request.clone();
            update.expected_version = Some(1);
            if mode == 1 {
                update
                    .attributes
                    .insert("enabled".into(), serde_json::json!(true));
            }
            db.upsert_resource("tenant", "later-version", &update)
                .unwrap();
        }
        let before = counts(&db);
        let error = db
            .ingest_observations_batch(
                "tenant",
                "refuse",
                request(ObservationBatchDisposition::Committed),
                deadline(),
                |_| Ok(shared_resource("shared-candidate")),
            )
            .unwrap_err();
        assert!(matches!(error, Error::Conflict(_)), "{mode}: {error:?}");
        assert_eq!(counts(&db), before);
        assert!(
            db.observation_batch_receipt("tenant", "refuse", deadline())
                .unwrap()
                .receipt
                .is_none()
        );
    }
}
