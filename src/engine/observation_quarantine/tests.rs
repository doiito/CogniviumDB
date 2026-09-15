use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_storage_api::SnapshotRow;
use cognivium_storage_api::StorageEngine;
use cognivium_types::CommitSeq;

use super::super::*;

fn input(confidence: f32, valid_to: Option<i64>) -> ObservationInput {
    ObservationInput {
        subject: "entity:quarantine".into(),
        predicate: "state".into(),
        object: TypedValue::String("candidate".into()),
        valid_from: 0,
        valid_to,
        confidence,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:quarantine:test".into(),
            content_hash: "sha256:quarantine".into(),
            locator: "row:1".into(),
            trust: 0.9,
        },
        text: "quarantine candidate".into(),
        embedding: vec![],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn short_ttl_config(path: &std::path::Path) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(path);
    config.observation_quarantine = ObservationQuarantineConfig {
        review_ttl: Some(Duration::from_secs(1)),
        rejected_ttl: Some(Duration::from_secs(1)),
    };
    config
}

fn wait_until(timestamp: i64) {
    while now_millis() < timestamp {
        std::thread::yield_now();
    }
}

#[test]
fn persistent_schedule_pages_expires_and_recovers_without_touching_claims() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("observation-quarantine-backup");
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let reviewed = db.ingest("tenant-a", "review", input(0.7, None)).unwrap();
    let rejected = db
        .ingest("tenant-a", "reject", input(0.95, Some(0)))
        .unwrap();
    db.ingest("tenant-b", "other", input(0.7, None)).unwrap();
    let committed = db
        .ingest("tenant-a", "committed", input(0.95, None))
        .unwrap();
    assert_eq!(reviewed.status, ObservationStatus::ReviewRequired);
    assert_eq!(rejected.status, ObservationStatus::Rejected);
    assert_eq!(committed.status, ObservationStatus::Committed);

    let state = db.state.read().unwrap();
    let expiry = [
        &reviewed.external_observation_id,
        &rejected.external_observation_id,
    ]
    .into_iter()
    .map(|id| {
        state
            .knowledge
            .observations
            .get(id)
            .unwrap()
            .quarantine
            .as_ref()
            .unwrap()
            .expires_at
    })
    .max()
    .unwrap();
    drop(state);
    wait_until(expiry);
    let first = db
        .reap_expired_observations(
            "tenant-a",
            &ObservationQuarantineReapRequest {
                cutoff: Some(expiry),
                max_items: 1,
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((first.scanned, first.reaped), (1, 1));
    assert!(first.next_after.is_some());
    let second = db
        .reap_expired_observations(
            "tenant-a",
            &ObservationQuarantineReapRequest {
                cutoff: Some(expiry),
                after: first.next_after,
                max_items: 1,
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((second.scanned, second.reaped), (1, 1));
    assert!(second.next_after.is_none());
    let state = db.state.read().unwrap();
    for id in [
        &reviewed.external_observation_id,
        &rejected.external_observation_id,
    ] {
        let observation = state.knowledge.observations.get(id).unwrap();
        assert_eq!(observation.status, ObservationStatus::Expired);
        assert!(observation.quarantine.is_none());
    }
    assert_eq!(state.knowledge.claims.len(), 1);
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "observation.expired")
            .count(),
        2
    );
    drop(state);
    assert_eq!(db.checkpoint().unwrap().commit_seq, 6);
    db.backup(&backup).unwrap();
    assert!(db.verify().is_ok());
    drop(db);

    let recovered = Database::open(short_ttl_config(directory.path())).unwrap();
    assert_eq!(recovered.metrics().unwrap().commit_seq, 6);
    let snapshot = recovered.storage.snapshot(CommitSeq(6)).unwrap();
    assert_eq!(
        snapshot
            .scan_type("cognivium.observation.expiry.v1")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        recovered
            .reap_expired_observations(
                "tenant-a",
                &ObservationQuarantineReapRequest {
                    cutoff: Some(expiry),
                    ..ObservationQuarantineReapRequest::default()
                },
            )
            .unwrap()
            .scanned,
        0
    );
    drop(recovered);
    let restored = Database::open(short_ttl_config(&backup)).unwrap();
    assert!(restored.verify().is_ok());
    assert_eq!(
        restored
            .storage
            .snapshot(CommitSeq(6))
            .unwrap()
            .scan_type("cognivium.observation.expiry.v1")
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn promotion_removes_schedule_and_wins_before_expiration() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let staged = db.ingest("tenant", "stage", input(0.7, None)).unwrap();
    let expiry = db
        .state
        .read()
        .unwrap()
        .knowledge
        .observations
        .get(&staged.external_observation_id)
        .unwrap()
        .quarantine
        .as_ref()
        .unwrap()
        .expires_at;
    db.promote(
        "tenant",
        &staged.external_observation_id,
        "promote",
        &PromotionRequest {
            expected_commit_seq: staged.commit_seq,
            reviewer: "reviewer".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    wait_until(expiry);
    let result = db
        .reap_expired_observations(
            "tenant",
            &ObservationQuarantineReapRequest {
                cutoff: Some(expiry),
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((result.scanned, result.reaped), (0, 0));
    assert_eq!(
        db.current_claims("tenant", expiry, None, 10).unwrap().len(),
        1
    );
}

#[test]
fn stale_selected_candidate_cannot_expire_a_promoted_observation() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let staged = db.ingest("tenant", "stage", input(0.7, None)).unwrap();
    let expiry = db
        .state
        .read()
        .unwrap()
        .knowledge
        .observations
        .get(&staged.external_observation_id)
        .unwrap()
        .quarantine
        .as_ref()
        .unwrap()
        .expires_at;
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(expiry),
        max_items: 1,
        ..ObservationQuarantineReapRequest::default()
    };
    let page = db
        .select_observation_expiry_candidates("tenant", expiry, None, &request)
        .unwrap();
    assert_eq!(page.candidates.len(), 1);
    db.promote(
        "tenant",
        &staged.external_observation_id,
        "promote",
        &PromotionRequest {
            expected_commit_seq: staged.commit_seq,
            reviewer: "reviewer".into(),
            reason: "approved".into(),
        },
    )
    .unwrap();
    assert_eq!(
        db.expire_observation_candidate("tenant", expiry, &page.candidates[0])
            .unwrap(),
        None
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(
        db.current_claims("tenant", expiry, None, 10).unwrap().len(),
        1
    );
}

#[test]
fn disabled_policy_preserves_staged_observation_without_schedule() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = short_ttl_config(directory.path());
    config.observation_quarantine.review_ttl = None;
    let db = Database::open(config).unwrap();
    let staged = db.ingest("tenant", "stage", input(0.7, None)).unwrap();
    let state = db.state.read().unwrap();
    assert!(
        state
            .knowledge
            .observations
            .get(&staged.external_observation_id)
            .unwrap()
            .quarantine
            .is_none()
    );
}

#[test]
fn policy_rejects_invalid_duration_and_timestamp_overflow() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = short_ttl_config(directory.path());
    config.observation_quarantine.review_ttl = Some(Duration::from_millis(999));
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        super::policy::quarantine_for_status(
            ObservationQuarantineConfig {
                review_ttl: Some(Duration::from_secs(1)),
                rejected_ttl: None,
            },
            ObservationStatus::ReviewRequired,
            i64::MAX,
        ),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn schedule_payload_and_key_tampering_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let staged = db.ingest("tenant", "stage", input(0.7, None)).unwrap();
    let observation = db
        .state
        .read()
        .unwrap()
        .knowledge
        .observations
        .get(&staged.external_observation_id)
        .unwrap()
        .clone();
    let mut mutations = Vec::new();
    super::format::append_schedule_transition(None, &observation, &mut mutations).unwrap();
    let mutation = mutations.pop().unwrap();
    let row = SnapshotRow {
        resource_id: mutation.resource_id,
        commit_seq: CommitSeq(observation.commit_seq),
        type_url: mutation.type_url,
        schema_version: mutation.schema_version,
        payload: mutation.payload,
    };
    let decoded = super::format::decode(&row).unwrap();
    super::format::verify_schedule_binding(&decoded, &observation).unwrap();

    let mut corrupt_payload = row.clone();
    corrupt_payload.payload[0] ^= 0xff;
    assert!(super::format::decode(&corrupt_payload).is_err());
    let mut corrupt_key = row;
    corrupt_key.resource_id = cognivium_types::ResourceId::parse(
        "system:observation-expiry:1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff:8000000000000000:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    )
    .unwrap();
    assert!(super::format::decode(&corrupt_key).is_err());
}
