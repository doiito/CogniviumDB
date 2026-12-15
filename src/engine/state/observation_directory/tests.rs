use super::*;
use crate::model::AuditEvent;
use std::time::Duration;

fn record(status: ObservationStatus, seq: u64) -> TransactionRecord {
    TransactionRecord {
        format_version: 1,
        commit_seq: seq,
        committed_at: 0,
        knowledge_promotion_hook: None,
        observation: Observation {
            id: "observation:one".into(),
            tenant_id: "tenant-a".into(),
            idempotency_key: format!("key-{seq}"),
            status,
            input: crate::engine::tests::input(),
            violations: vec![],
            created_at: 0,
            commit_seq: seq,
            artifact_ref: None,
            quarantine: observation_quarantine::quarantine_for_status(
                Default::default(),
                status,
                0,
            )
            .unwrap(),
        },
        evidence: None,
        claim: None,
        outbox: None,
        audit: AuditEvent {
            id: "audit:one".into(),
            tenant_id: "tenant-a".into(),
            action: "knowledge.ingest".into(),
            subject: "test".into(),
            object_ids: vec![],
            outcome: "test".into(),
            timestamp: 0,
            commit_seq: seq,
            hook: None,
        },
    }
}

#[test]
fn unbound_default_cannot_allocate_or_become_a_live_production_directory() {
    let mut dir = ObservationDirectory::default();
    assert!(matches!(
        dir.prepare(0, &record(ObservationStatus::Committed, 1), None),
        Err(Error::Corruption { .. })
    ));
    assert!(matches!(dir.activate_live(), Err(Error::Corruption { .. })));
    assert_eq!(dir.len(), 0);
}

#[test]
fn constant_resident_charge_excludes_large_business_payload_and_still_binds_equality() {
    let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
    let mut small = ObservationDirectory::new(&parent).unwrap();
    let mut large = ObservationDirectory::new(&parent).unwrap();
    let a = record(ObservationStatus::ReviewRequired, 1);
    let mut b = a.clone();
    b.observation.input.text = "中文".repeat(128 * 1024);
    b.observation.input.attributes.insert(
        "body".into(),
        serde_json::Value::String("x".repeat(512 * 1024)),
    );
    b.observation.input.embedding = vec![1.0; 4096];
    assert_eq!(
        ObservationDirectory::charge(&a.observation).unwrap(),
        ObservationDirectory::charge(&b.observation).unwrap()
    );
    let ap = small.prepare_apply(0, &a).unwrap();
    small.finish(ap).unwrap();
    let bp = large.prepare_apply(0, &b).unwrap();
    large.finish(bp).unwrap();
    assert_eq!(
        small.owned.as_ref().unwrap().bytes(),
        large.owned.as_ref().unwrap().bytes()
    );
    assert!(
        large
            .get("observation:one")
            .unwrap()
            .agrees(large.capture_equality(&b.observation, None).unwrap())
    );
    assert!(
        !large
            .get("observation:one")
            .unwrap()
            .agrees(large.capture_equality(&a.observation, None).unwrap())
    );
    assert!(
        crate::engine::encrypted_database::observation_state_tests::debug_bytes(&large) < 16 * 1024
    );
    drop(small);
    drop(large);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn metadata_allocation_has_zero_one_short_and_exact_parent_boundaries() {
    let rec = record(ObservationStatus::Committed, 1);
    let charge = ObservationDirectory::charge(&rec.observation).unwrap();
    for (limit, succeeds) in [(0, false), (charge - 1, false), (charge, true)] {
        let parent = SharedMemoryBudget::new(limit);
        let dir = ObservationDirectory::new(&parent).unwrap();
        let admission = dir.prepare(0, &rec, None);
        assert_eq!(admission.is_ok(), succeeds, "limit={limit}: {admission:?}");
        drop(admission);
        drop(dir);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn review_workspace_is_paid_on_top_of_resident_metadata_before_allocation() {
    let rec = record(ObservationStatus::ReviewRequired, 1);
    let baseline = SharedMemoryBudget::new(1024 * 1024);
    let dir = ObservationDirectory::new(&baseline).unwrap();
    drop(dir.prepare(0, &rec, None).unwrap());
    let peak = baseline.usage().peak;
    assert!(peak > ObservationDirectory::charge(&rec.observation).unwrap());
    drop(dir);
    for (limit, succeeds) in [(peak - 1, false), (peak, true)] {
        let parent = SharedMemoryBudget::new(limit);
        let dir = ObservationDirectory::new(&parent).unwrap();
        let admission = dir.prepare(0, &rec, None);
        assert_eq!(admission.is_ok(), succeeds, "limit={limit}: {admission:?}");
        drop(admission);
        drop(dir);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn prepared_data_is_move_only_and_abandonment_returns_the_original_parent_charge() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let dir = ObservationDirectory::new(&parent).unwrap();
    let rec = record(ObservationStatus::ReviewRequired, 1);
    let admission = dir.prepare(0, &rec, None).unwrap();
    assert_eq!(
        parent.usage().used,
        ObservationDirectory::charge(&rec.observation).unwrap()
    );
    drop(admission);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn same_parent_does_not_authorize_foreign_directory_or_duplicate_pending_tickets() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut first = ObservationDirectory::new(&parent).unwrap();
    let mut second = ObservationDirectory::new(&parent).unwrap();
    first.activate_live().unwrap();
    second.activate_live().unwrap();
    let rec = record(ObservationStatus::Committed, 1);
    assert!(matches!(
        second.install(first.prepare(0, &rec, None).unwrap()),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(parent.usage().used, 0);
    let a = first.prepare(0, &rec, None).unwrap();
    let b = first.prepare(0, &rec, None).unwrap();
    first.install(a).unwrap();
    assert!(matches!(first.install(b), Err(Error::Corruption { .. })));
    assert_eq!(
        parent.usage().used,
        ObservationDirectory::charge(&rec.observation).unwrap()
    );
    drop(first);
    drop(second);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn original_head_and_identity_status_retention_and_idempotency_bind_apply() {
    type Mutation = fn(&mut TransactionRecord);
    for mutation in [
        |r: &mut TransactionRecord| r.observation.id.push('x'),
        |r| r.observation.tenant_id.push('x'),
        |r| r.observation.idempotency_key.push('x'),
        |r| r.observation.status = ObservationStatus::Rejected,
        |r| r.observation.created_at += 1,
        |r| r.observation.quarantine.as_mut().unwrap().expires_at += 1,
        |r| r.observation.commit_seq += 1,
    ] as [Mutation; 7]
    {
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let mut dir = ObservationDirectory::new(&parent).unwrap();
        dir.activate_live().unwrap();
        let rec = record(ObservationStatus::ReviewRequired, 1);
        dir.install(dir.prepare(0, &rec, None).unwrap()).unwrap();
        let mut other = rec.clone();
        mutation(&mut other);
        assert!(matches!(
            dir.prepare_apply(0, &other),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(dir.len(), 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn live_apply_requires_wal_preparation_and_rejects_reused_ticket() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = ObservationDirectory::new(&parent).unwrap();
    dir.activate_live().unwrap();
    let rec = record(ObservationStatus::ReviewRequired, 1);
    assert!(matches!(
        dir.prepare_apply(0, &rec),
        Err(Error::Corruption { .. })
    ));
    dir.install(dir.prepare(0, &rec, None).unwrap()).unwrap();
    let admission = dir.prepare_apply(0, &rec).unwrap();
    dir.finish(admission).unwrap();
    assert!(matches!(
        dir.prepare_apply(0, &rec),
        Err(Error::Corruption { .. })
    ));
    let admission = dir.prepare(0, &rec, None).unwrap();
    dir.install(admission).unwrap();
    assert!(matches!(
        dir.prepare_apply(1, &rec),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(dir.len(), 1);
    drop(dir);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn replacement_pays_old_and_new_then_releases_only_destroyed_predecessor() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = ObservationDirectory::new(&parent).unwrap();
    let first = record(ObservationStatus::ReviewRequired, 1);
    let ticket = dir.prepare_apply(0, &first).unwrap();
    dir.finish(ticket).unwrap();
    let old = parent.usage().used;
    dir.activate_live().unwrap();
    let next = record(ObservationStatus::Committed, 2);
    let new = ObservationDirectory::charge(&next.observation).unwrap();
    let ticket = dir.prepare(1, &next, None).unwrap();
    assert_eq!(parent.usage().used, old + new);
    dir.install(ticket).unwrap();
    let ticket = dir.prepare_apply(1, &next).unwrap();
    dir.finish(ticket).unwrap();
    assert_eq!(parent.usage().used, new);
    assert_eq!(dir.len(), 1);
    assert!(dir.get("observation:one").unwrap().equality.is_none());
    drop(dir);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn directories_compete_for_original_parent_without_independent_record_caps() {
    let rec = record(ObservationStatus::Committed, 1);
    let charge = ObservationDirectory::charge(&rec.observation).unwrap();
    let parent = SharedMemoryBudget::new(charge * 2);
    let mut first = ObservationDirectory::new(&parent).unwrap();
    let mut second = ObservationDirectory::new(&parent).unwrap();
    let a = first.prepare_apply(0, &rec).unwrap();
    first.finish(a).unwrap();
    let b = second.prepare_apply(0, &rec).unwrap();
    second.finish(b).unwrap();
    let next = record(ObservationStatus::Committed, 2);
    assert!(matches!(
        first.prepare(1, &next, None),
        Err(Error::Backpressure { .. })
    ));
    drop(second);
    drop(first.prepare(1, &next, None).unwrap());
    drop(first);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn expired_original_deadline_cancellation_and_unwind_refund_data_owners() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = ObservationDirectory::new(&parent).unwrap();
    dir.activate_live().unwrap();
    let rec = record(ObservationStatus::ReviewRequired, 1);
    for status in [
        ObservationStatus::ReviewRequired,
        ObservationStatus::Committed,
        ObservationStatus::Rejected,
    ] {
        let expired = Deadline::after(Duration::ZERO);
        assert!(matches!(
            dir.prepare(0, &record(status, 1), Some(expired)),
            Err(Error::DeadlineExceeded)
        ));
    }
    assert_eq!(parent.usage().used, 0);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dir.install(dir.prepare(0, &rec, None).unwrap()).unwrap();
        let _data = dir;
        panic!("cancelled workflow");
    }));
    assert!(result.is_err());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn expiry_keeps_identity_and_drops_quarantine_and_promotion_proof() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = ObservationDirectory::new(&parent).unwrap();
    let rec = record(ObservationStatus::ReviewRequired, 1);
    let a = dir.prepare_apply(0, &rec).unwrap();
    dir.finish(a).unwrap();
    let charge = parent.usage().used;
    let meta = dir.get_mut("observation:one").unwrap();
    meta.expire(2);
    assert_eq!(meta.status, ObservationStatus::Expired);
    assert_eq!(meta.commit_seq, 2);
    assert!(meta.quarantine.is_none());
    assert!(meta.equality.is_none());
    assert_eq!(parent.usage().used, charge);
    dir.clear();
    assert_eq!(parent.usage().used, 0);
}
