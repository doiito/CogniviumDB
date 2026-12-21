use super::tests::{counts, deadline, request, shared_resource};
use super::*;
use serde_json::json;

fn update(key: &str, version: u64) -> Vec<ObservationBatchResource> {
    let mut objects = shared_resource(key);
    objects[0].request.expected_version = Some(version);
    objects[0]
        .request
        .attributes
        .insert("enabled".into(), json!(true));
    objects
}

#[test]
fn atomic_cas_checks_the_whole_set_and_replays_the_original_version() {
    let dir = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(dir.path());
    let db = Database::open(config.clone()).unwrap();
    let tenant = "tenant";
    let req = request(ObservationBatchDisposition::Committed);
    let initial = shared_resource("seed").remove(0);
    db.upsert_resource(tenant, "seed", &initial.request)
        .unwrap();
    let submit = |expected| {
        db.ingest_observations_batch(tenant, "publish", req.clone(), deadline(), |preview| {
            let mut objects = super::tests::resources(preview)?;
            objects.extend(update("update", expected));
            Ok(objects)
        })
    };
    assert!(matches!(submit(2), Err(Error::Conflict(_))));
    assert_eq!(counts(&db), (1, 0, 0, 1));
    let result = submit(1).unwrap();
    assert_eq!(result.commit_seq, 2);
    assert!(result.items.iter().all(|item| item.commit_seq == 2));
    assert_eq!(result.resources[1].version, 2);
    assert!(!result.resources[1].idempotent_replay);
    assert!(matches!(submit(2), Err(Error::Conflict(_))));
    assert_eq!(counts(&db), (2, 5, 5, 2));
    let mut changed = initial.request;
    changed.expected_version = Some(2);
    db.upsert_resource(tenant, "third", &changed).unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    for (seq, enabled) in [(1, false), (2, true), (3, false)] {
        let item = db.resource(tenant, "shared-resource", Some(seq)).unwrap();
        assert_eq!(item.version, seq);
        assert_eq!(item.attributes["enabled"], json!(enabled));
    }
    let replay = db
        .ingest_observations_batch(tenant, "publish", req, deadline(), |preview| {
            let mut objects = super::tests::resources(preview)?;
            objects.extend(update("update", 1));
            Ok(objects)
        })
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.transaction_digest, result.transaction_digest);
    assert_eq!(replay.commit_seq, 2);
    assert_eq!(counts(&db), (3, 5, 5, 2));
}

#[test]
fn resource_only_publications_race_on_the_same_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let mut req = request(ObservationBatchDisposition::Committed);
    req.items.clear();
    let write = |key: &str| {
        db.ingest_observations_batch("tenant", key, req.clone(), deadline(), |_| {
            Ok(update(key, 1))
        })
    };
    assert!(write("missing").is_err());
    db.ingest_observations_batch("tenant", "init", req.clone(), deadline(), |_| {
        Ok(shared_resource("seed"))
    })
    .unwrap();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| write("first"));
        let second = scope.spawn(|| write("second"));
        let results = [first.join().unwrap(), second.join().unwrap()];
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, Err(Error::Conflict(_))))
                .count(),
            1
        );
    });
    assert_eq!(counts(&db), (2, 0, 0, 1));
}

#[test]
fn publishing_cannot_override_the_native_review_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.auto_promote_confidence = 0.9;
    let db = Database::open(config).unwrap();
    let mut req = request(ObservationBatchDisposition::Committed);
    req.items.last_mut().unwrap().input.confidence = 0.1;
    assert!(matches!(
        db.ingest_observations_batch("tenant", "gate", req, deadline(), super::tests::resources),
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&db), (0, 0, 0, 0));
}

#[test]
fn reviewed_batch_confidence_is_explicit_and_keeps_trust_and_single_ingest_gates() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.accept_reviewed_batch_confidence = true;
    let db = Database::open(config).unwrap();
    let mut req = request(ObservationBatchDisposition::Committed);
    req.items[0].input.confidence = 0.1;
    let mut untrusted = req.clone();
    untrusted.items[0].input.evidence.trust = 0.0;
    assert!(matches!(
        db.ingest_observations_batch(
            "tenant",
            "reviewed",
            untrusted,
            deadline(),
            super::tests::resources
        ),
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&db), (0, 0, 0, 0));
    let single = db
        .ingest("tenant", "single", req.items[0].input.clone())
        .unwrap();
    assert_eq!(single.status, ObservationStatus::ReviewRequired);
    let receipt = db
        .ingest_observations_batch(
            "tenant",
            "reviewed",
            req.clone(),
            deadline(),
            super::tests::resources,
        )
        .unwrap();
    assert_eq!(receipt.items[0].status, ObservationStatus::Committed);
    let claim_id = &receipt.items[0].claim_ids[0];
    assert_eq!(
        db.state.read().unwrap().knowledge.claims[claim_id].confidence,
        0.1
    );
    drop(db);
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let replay = db
        .ingest_observations_batch(
            "tenant",
            "reviewed",
            req,
            deadline(),
            super::tests::resources,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(receipt.commit_seq, replay.commit_seq);
}

#[test]
fn verified_direct_receipts_bind_the_predecessor_scope_and_reviewer_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.auto_promote_confidence = 0.9;
    let db = Database::open(config.clone()).unwrap();
    let mut input = request(ObservationBatchDisposition::Committed)
        .items
        .remove(0)
        .input;
    input.confidence = 0.1;
    input.attributes.insert("scope".into(), json!("project"));
    let created = db.ingest("tenant", "create", input).unwrap();
    let id = created.external_observation_id;
    let mut review = PromotionRequest {
        expected_commit_seq: created.commit_seq,
        reviewer: "owner".into(),
        reason: "verified".into(),
    };
    let promoted = db.promote("tenant", &id, "approve", &review).unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    let binding = ("scope", "project");
    let original = db
        .verified_creation_receipt("tenant", "create", binding, 1000)
        .unwrap()
        .unwrap();
    assert_eq!(original.status, ObservationStatus::ReviewRequired);
    assert!(
        db.verified_creation_receipt("tenant", "create", ("scope", "other"), 1000)
            .is_err()
    );
    assert!(
        db.verified_creation_receipt("foreign", "create", binding, 1000)
            .unwrap()
            .is_none()
    );
    let verify = |review: &PromotionRequest| {
        db.verified_promotion_receipt("tenant", "approve", binding, &id, review, 1000)
    };
    assert_eq!(
        verify(&review).unwrap().unwrap().claim_ids,
        promoted.claim_ids
    );
    review.reviewer = "someone".into();
    assert!(verify(&review).is_err());
    review.reviewer = "owner".into();
    review.expected_commit_seq = promoted.commit_seq;
    assert!(verify(&review).is_err());
}
