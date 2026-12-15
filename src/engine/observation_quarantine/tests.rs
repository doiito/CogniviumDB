use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_storage_api::SnapshotRow;
use cognivium_storage_api::StorageEngine;
use cognivium_types::CommitSeq;

use super::super::*;

#[path = "budget_tests.rs"]
mod budget_tests;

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
            .filter(|event| event.event_type == "observation.batch_expired")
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
fn due_page_is_committed_as_one_bounded_atomic_batch() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let mut ids = Vec::new();
    let mut expiry = i64::MIN;
    for ordinal in 0..3 {
        let response = db
            .ingest("tenant", &format!("batch-{ordinal}"), input(0.7, None))
            .unwrap();
        let observation = db
            .state
            .read()
            .unwrap()
            .knowledge
            .observations
            .get(&response.external_observation_id)
            .unwrap()
            .clone();
        expiry = expiry.max(observation.quarantine.unwrap().expires_at);
        ids.push(response.external_observation_id);
    }
    wait_until(expiry);
    let result = db
        .reap_expired_observations(
            "tenant",
            &ObservationQuarantineReapRequest {
                cutoff: Some(expiry),
                max_items: 3,
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!(
        (result.scanned, result.reaped, result.concurrent_skips),
        (3, 3, 0)
    );
    assert_eq!(result.last_commit_seq, Some(4));
    let legacy = db.test_management_record(4).unwrap();
    assert_eq!(legacy.format_version, 1);
    assert!(legacy.outbox.hook.is_none());
    let state = db.state.read().unwrap();
    assert!(ids.iter().all(|id| {
        state
            .knowledge
            .observations
            .get(id)
            .is_some_and(|observation| observation.status == ObservationStatus::Expired)
    }));
    let audit = state.delivery.audits.last().unwrap();
    assert_eq!(audit.action, "knowledge.observation.batch_expire");
    assert_eq!(audit.object_ids.len(), 3);
    assert!(audit.object_ids.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(
        state.delivery.outbox.last().unwrap().event_type,
        "observation.batch_expired"
    );
}

#[test]
fn stale_member_is_filtered_without_blocking_the_rest_of_the_batch() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let first = db.ingest("tenant", "first", input(0.7, None)).unwrap();
    let second = db.ingest("tenant", "second", input(0.7, None)).unwrap();
    let expiry = db
        .state
        .read()
        .unwrap()
        .knowledge
        .observations
        .values()
        .map(|observation| observation.quarantine.as_ref().unwrap().expires_at)
        .max()
        .unwrap();
    wait_until(expiry);
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(expiry),
        max_items: 2,
        ..ObservationQuarantineReapRequest::default()
    };
    let mut page = db
        .select_observation_expiry_candidates(
            "tenant",
            expiry,
            None,
            &request,
            std::time::Instant::now(),
        )
        .unwrap();
    assert_eq!(page.candidates.len(), 2);
    let original_deadline = page.work.deadline();
    let io_before = db.resource_governor.device_io().snapshot();
    let promotion_started = std::time::Instant::now();
    db.promote(
        "tenant",
        &first.external_observation_id,
        "promote-first",
        &PromotionRequest {
            expected_commit_seq: first.commit_seq,
            reviewer: "reviewer".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    let promotion_ms = promotion_started.elapsed().as_millis();
    let expiry_started = std::time::Instant::now();
    let outcome = db
        .expire_observation_candidates(
            "tenant",
            expiry,
            &page.candidates,
            Deadline::after(Duration::from_secs(30)),
            &mut page.work,
        )
        .unwrap_or_else(|error| {
            panic!(
                "stale-expiry phase=filtered-commit original_endpoint_expired={} promotion_ms={promotion_ms} expiry_ms={} io_before={io_before:?} io_after={:?} error={error:?}",
                original_deadline.check().is_err(),
                expiry_started.elapsed().as_millis(),
                db.resource_governor.device_io().snapshot()
            )
        });
    assert_eq!((outcome.reaped, outcome.concurrent_skips), (1, 1));
    assert_eq!(outcome.commit_seq, Some(4));
    let state = db.state.read().unwrap();
    assert_eq!(
        state
            .knowledge
            .observations
            .get(&first.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Committed
    );
    assert_eq!(
        state
            .knowledge
            .observations
            .get(&second.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Expired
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
    let mut page = db
        .select_observation_expiry_candidates(
            "tenant",
            expiry,
            None,
            &request,
            std::time::Instant::now(),
        )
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
        db.expire_observation_candidate("tenant", expiry, &page.candidates[0], &mut page.work)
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
        .test_current_observation(&staged.external_observation_id)
        .unwrap();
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

#[test]
fn batch_validation_is_bounded_and_envelope_tampering_fails_closed() {
    let transitions = vec![
        ObservationExpiryTransition {
            observation_id: "observation-a".into(),
            expected_commit_seq: 1,
            expected_status: ObservationStatus::ReviewRequired,
            expected_expires_at: 10,
            expected_policy_version: 1,
        },
        ObservationExpiryTransition {
            observation_id: "observation-b".into(),
            expected_commit_seq: 2,
            expected_status: ObservationStatus::Rejected,
            expected_expires_at: 11,
            expected_policy_version: 1,
        },
    ];
    super::batch::validate_batch_shape(11, &transitions).unwrap();
    let mut reversed = transitions.clone();
    reversed.reverse();
    assert!(super::batch::validate_batch_shape(11, &reversed).is_err());
    assert!(super::batch::validate_batch_shape(9, &transitions).is_err());
    assert_eq!(super::batch::maximum_batch_size(770).unwrap(), 191);
    assert_eq!(super::batch::maximum_batch_size(302).unwrap(), 74);
    assert_eq!(super::batch::maximum_batch_size(1027).unwrap(), 256);
    assert_eq!(super::batch::maximum_batch_size(1026).unwrap(), 255);
    assert!(super::batch::maximum_batch_size(4).is_err());

    let batch_id = super::batch::batch_resource_id("tenant", 11, &transitions).unwrap();
    let mut record = ManagementRecord {
        format_version: 1,
        commit_seq: 3,
        committed_at: 11,
        tenant_id: "tenant".into(),
        idempotency_key: super::batch::expiry_batch_idempotency_key("tenant", 11, &transitions),
        operation: ManagementOperation::ExpireObservationBatch {
            cutoff: 11,
            transitions: transitions.clone(),
        },
        audit: AuditEvent {
            id: "audit".into(),
            tenant_id: "tenant".into(),
            action: "knowledge.observation.batch_expire".into(),
            subject: "observation-ttl-reaper".into(),
            object_ids: vec!["observation-a".into(), "observation-b".into()],
            outcome: "expired".into(),
            timestamp: 11,
            commit_seq: 3,
            hook: None,
        },
        outbox: OutboxEvent {
            id: "outbox".into(),
            tenant_id: "tenant".into(),
            event_type: "observation.batch_expired".into(),
            aggregate_id: batch_id,
            commit_seq: 3,
            created_at: 11,
            hook: None,
        },
    };
    super::batch::validate_batch_envelope(&record).unwrap();
    let original_key = record.idempotency_key.clone();
    record.idempotency_key = format!("{}fixture", super::internal_idempotency_prefix());
    assert!(super::batch::validate_batch_envelope(&record).is_err());
    record.idempotency_key = original_key;
    record.outbox.event_type = "observation.expired".into();
    assert!(super::batch::validate_batch_envelope(&record).is_err());
}

#[test]
fn batch_state_apply_prevalidates_every_member_before_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    db.ingest("tenant", "atomic-a", input(0.7, None)).unwrap();
    db.ingest("tenant", "atomic-b", input(0.7, None)).unwrap();
    let mut transitions = db
        .state
        .read()
        .unwrap()
        .knowledge
        .observations
        .values()
        .map(|observation| ObservationExpiryTransition {
            observation_id: observation.id.clone(),
            expected_commit_seq: observation.commit_seq,
            expected_status: observation.status,
            expected_expires_at: observation.quarantine.as_ref().unwrap().expires_at,
            expected_policy_version: observation.quarantine.as_ref().unwrap().policy_version,
        })
        .collect::<Vec<_>>();
    transitions.sort_by(|left, right| left.observation_id.cmp(&right.observation_id));
    let cutoff = transitions
        .iter()
        .map(|transition| transition.expected_expires_at)
        .max()
        .unwrap();
    transitions[1].expected_commit_seq += 1;
    let mut state = db.state.write().unwrap();
    assert!(
        super::batch::apply_expiry_batch(&mut state, "tenant", 3, cutoff, &transitions).is_err()
    );
    assert!(
        state
            .knowledge
            .observations
            .values()
            .all(|observation| observation.status == ObservationStatus::ReviewRequired)
    );
    assert_eq!(state.commit_seq, 2);

    transitions[1].expected_commit_seq -= 1;
    let expected: Vec<_> = transitions
        .iter()
        .map(|transition| {
            let current = &state.knowledge.observations[&transition.observation_id];
            (
                current.id.as_ptr(),
                current.tenant_id.as_ptr(),
                current.created_at,
            )
        })
        .collect();
    super::batch::apply_expiry_batch(&mut state, "tenant", 3, cutoff, &transitions).unwrap();
    for (transition, (original_id, original_tenant, created_at)) in transitions.iter().zip(expected)
    {
        let current = &state.knowledge.observations[&transition.observation_id];
        assert_eq!(current.id.as_ptr(), original_id);
        assert_eq!(current.tenant_id.as_ptr(), original_tenant);
        assert_eq!(current.created_at, created_at);
        assert_eq!(current.status, ObservationStatus::Expired);
        assert_eq!(current.commit_seq, 3);
        assert!(current.quarantine.is_none());
    }
}
