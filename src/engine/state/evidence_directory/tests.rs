use super::*;
use crate::model::{AuditEvent, Observation, ObservationStatus};
use std::time::{Duration, Instant};

pub(in crate::engine) fn record_with_evidence(evidence: Evidence) -> TransactionRecord {
    let seq = evidence.commit_seq;
    let tenant = evidence.tenant_id.clone();
    TransactionRecord {
        format_version: 1,
        commit_seq: seq,
        committed_at: 0,
        knowledge_promotion_hook: None,
        observation: Observation {
            id: "observation:one".into(),
            tenant_id: tenant.clone(),
            idempotency_key: format!("key-{seq}"),
            status: ObservationStatus::Committed,
            input: crate::engine::tests::input(),
            violations: vec![],
            created_at: 0,
            commit_seq: seq,
            artifact_ref: evidence.artifact_ref.clone(),
            quarantine: None,
        },
        evidence: Some(evidence),
        claim: None,
        outbox: None,
        audit: AuditEvent {
            id: "audit:one".into(),
            tenant_id: tenant,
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

fn record() -> TransactionRecord {
    record_with_evidence(Evidence {
        id: "evidence:one".into(),
        tenant_id: "tenant-a".into(),
        artifact_uri: "urn:artifact:文".into(),
        content_hash: "hash:一".into(),
        locator: "位置:1".into(),
        trust: 0.8,
        commit_seq: 1,
        artifact_ref: Some(ArtifactEvidenceRef {
            artifact_id: "artifact:one".into(),
            artifact_version: 2,
            artifact_system_from: 0,
        }),
    })
}

#[test]
fn unbound_default_cannot_admit_or_become_live() {
    let mut dir = EvidenceDirectory::default();
    assert!(matches!(
        dir.prepare(0, &record(), None),
        Err(Error::Corruption { .. })
    ));
    assert!(dir.activate_live().is_err());
    assert!(dir.is_empty());
}

#[test]
fn large_business_bodies_do_not_increase_resident_charge_or_debug_payload() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut small = EvidenceDirectory::new(&parent).unwrap();
    let mut large = EvidenceDirectory::new(&parent).unwrap();
    let a = record();
    let mut b = a.clone();
    let body = b.evidence.as_mut().unwrap();
    body.artifact_uri = "文".repeat(256 * 1024);
    body.content_hash = "哈".repeat(256 * 1024);
    body.locator = "位".repeat(256 * 1024);
    let body = b.evidence.as_ref().unwrap();
    let fee = EvidenceDirectory::charge(a.evidence.as_ref().unwrap()).unwrap();
    assert_eq!(
        fee,
        EvidenceDirectory::charge(b.evidence.as_ref().unwrap()).unwrap()
    );
    let ap = small.prepare_apply(0, &a).unwrap().unwrap();
    small.finish(ap).unwrap();
    let bp = large.prepare_apply(0, &b).unwrap().unwrap();
    large.finish(bp).unwrap();
    assert_eq!(parent.usage().used, fee * 2);
    assert_eq!(
        small.owned.as_ref().unwrap().bytes(),
        large.owned.as_ref().unwrap().bytes()
    );
    assert!(format!("{large:?}").len() < 4096);
    let metadata = large.get("evidence:one").unwrap();
    assert!(metadata.binds_artifact(&body.artifact_uri, &body.content_hash));
    assert!(!metadata.binds_artifact(
        &a.evidence.as_ref().unwrap().artifact_uri,
        &body.content_hash
    ));
    drop((small, large));
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn parent_zero_one_short_exact_and_competitor_retry() {
    let rec = record();
    let fee = EvidenceDirectory::charge(rec.evidence.as_ref().unwrap()).unwrap();
    for (limit, succeeds) in [(0, false), (fee - 1, false), (fee, true)] {
        let parent = SharedMemoryBudget::new(limit);
        let dir = EvidenceDirectory::new(&parent).unwrap();
        let result = dir.prepare(0, &rec, None);
        assert_eq!(result.is_ok(), succeeds, "limit={limit}: {result:?}");
        if !succeeds {
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "EVIDENCE_DIRECTORY_MEMORY")
            );
        }
        drop(result);
        assert_eq!(parent.usage().used, 0);
        assert!(dir.is_empty());
    }
    let parent = SharedMemoryBudget::new(fee);
    let dir = EvidenceDirectory::new(&parent).unwrap();
    let competition = parent.reserve(1).unwrap();
    assert!(dir.prepare(0, &rec, None).is_err());
    assert_eq!(parent.usage().used, 1);
    drop(competition);
    let ticket = dir.prepare(0, &rec, None).unwrap();
    assert_eq!(parent.usage().used, fee);
    drop(ticket);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn live_apply_needs_no_new_positive_admission_and_map_owns_until_drop() {
    let rec = record();
    let fee = EvidenceDirectory::charge(rec.evidence.as_ref().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(fee + 1);
    let mut dir = EvidenceDirectory::new(&parent).unwrap();
    dir.activate_live().unwrap();
    let ticket = dir.prepare(0, &rec, None).unwrap().unwrap();
    dir.install(ticket).unwrap();
    let competition = parent.reserve(1).unwrap();
    let apply = dir.prepare_apply(0, &rec).unwrap().unwrap();
    dir.finish(apply).unwrap();
    assert_eq!(parent.usage().used, fee + 1);
    assert_eq!(dir.len(), 1);
    drop(competition);
    assert_eq!(parent.usage().used, fee);
    drop(dir);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn live_missing_ticket_and_pending_without_body_fail_closed() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = EvidenceDirectory::new(&parent).unwrap();
    let mut rec = record();
    dir.activate_live().unwrap();
    assert!(matches!(
        dir.prepare_apply(0, &rec),
        Err(Error::Corruption { .. })
    ));
    let ticket = dir.prepare(0, &rec, None).unwrap().unwrap();
    dir.install(ticket).unwrap();
    rec.evidence = None;
    assert!(matches!(
        dir.prepare_apply(0, &rec),
        Err(Error::Corruption { .. })
    ));
    assert!(dir.is_empty());
    assert_eq!(parent.usage().used, 0);
    assert!(dir.prepare_apply(0, &rec).unwrap().is_none());
}

#[test]
fn foreign_directory_and_stale_head_release_original_owner() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let rec = record();
    let a = EvidenceDirectory::new(&parent).unwrap();
    let mut b = EvidenceDirectory::new(&parent).unwrap();
    b.activate_live().unwrap();
    assert!(
        b.install(a.prepare(0, &rec, None).unwrap().unwrap())
            .is_err()
    );
    assert_eq!(parent.usage().used, 0);
    let ticket = b.prepare(0, &rec, None).unwrap().unwrap();
    b.install(ticket).unwrap();
    assert!(b.prepare_apply(1, &rec).is_err());
    assert_eq!(parent.usage().used, 0);
    assert!(b.is_empty());
}

#[test]
fn every_body_and_reference_field_is_bound_to_the_pre_wal_ticket() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let rec = record();
    for case in 0..12 {
        let mut dir = EvidenceDirectory::new(&parent).unwrap();
        dir.activate_live().unwrap();
        let ticket = dir.prepare(0, &rec, None).unwrap().unwrap();
        dir.install(ticket).unwrap();
        let mut changed = rec.clone();
        let e = changed.evidence.as_mut().unwrap();
        match case {
            0 => e.id.push('x'),
            1 => e.tenant_id.push('x'),
            2 => e.commit_seq += 1,
            3 => e.artifact_uri.push('x'),
            4 => e.content_hash.push('x'),
            5 => e.locator.push('x'),
            6 => e.trust = -0.0,
            7 => e.artifact_ref.as_mut().unwrap().artifact_id.push('x'),
            8 => e.artifact_ref.as_mut().unwrap().artifact_version += 1,
            9 => e.artifact_ref.as_mut().unwrap().artifact_system_from += 1,
            10 => e.artifact_ref = None,
            11 => changed.observation.tenant_id.push('x'),
            _ => unreachable!(),
        }
        assert!(dir.prepare_apply(0, &changed).is_err(), "field={case}");
        assert!(dir.is_empty());
        assert_eq!(parent.usage().used, 0, "field={case}");
    }
}

#[test]
fn binding_is_domain_separated_and_length_delimited() {
    assert_ne!(artifact_binding("ab", "c"), artifact_binding("a", "bc"));
    assert_ne!(artifact_binding("文", "哈"), artifact_binding("哈", "文"));
    let rec = record();
    let e = rec.evidence.unwrap();
    assert_ne!(
        artifact_binding(&e.artifact_uri, &e.content_hash),
        fingerprint(&e)
    );
    let mut other = e.clone();
    other.trust = 0.0;
    let positive = fingerprint(&other);
    other.trust = -0.0;
    assert_ne!(positive, fingerprint(&other));
}

#[test]
fn duplicate_immutable_identity_preserves_original_metadata_and_charge() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut dir = EvidenceDirectory::new(&parent).unwrap();
    let mut rec = record();
    let apply = dir.prepare_apply(0, &rec).unwrap().unwrap();
    dir.finish(apply).unwrap();
    let used = parent.usage().used;
    rec.commit_seq = 2;
    rec.evidence.as_mut().unwrap().commit_seq = 2;
    assert!(dir.prepare_apply(1, &rec).is_err());
    assert_eq!(dir["evidence:one"].commit_seq, 1);
    assert_eq!(parent.usage().used, used);
    dir.clear();
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn expired_original_deadline_allocates_nothing() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let dir = EvidenceDirectory::new(&parent).unwrap();
    let deadline = Deadline::at(Instant::now().checked_sub(Duration::from_secs(1)).unwrap());
    assert!(matches!(
        dir.prepare(0, &record(), Some(deadline)),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(parent.usage().peak, 0);
    assert!(dir.is_empty());
}

#[test]
fn recovery_and_live_build_identical_paid_metadata() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let rec = record();
    let mut recovery = EvidenceDirectory::new(&parent).unwrap();
    let mut live = EvidenceDirectory::new(&parent).unwrap();
    let apply = recovery.prepare_apply(0, &rec).unwrap().unwrap();
    recovery.finish(apply).unwrap();
    live.activate_live().unwrap();
    let ticket = live.prepare(0, &rec, None).unwrap().unwrap();
    live.install(ticket).unwrap();
    let apply = live.prepare_apply(0, &rec).unwrap().unwrap();
    live.finish(apply).unwrap();
    let a = recovery.get("evidence:one").unwrap();
    let b = live.get("evidence:one").unwrap();
    assert_eq!(
        (
            &a.id,
            &a.tenant_id,
            a.commit_seq,
            a.trust.to_bits(),
            &a.artifact_ref,
            a.binding
        ),
        (
            &b.id,
            &b.tenant_id,
            b.commit_seq,
            b.trust.to_bits(),
            &b.artifact_ref,
            b.binding
        )
    );
    assert_eq!(
        recovery.owned.as_ref().unwrap().bytes(),
        live.owned.as_ref().unwrap().bytes()
    );
    drop((recovery, live));
    assert_eq!(parent.usage().used, 0);
}
