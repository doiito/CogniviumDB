use super::*;
use crate::model::DeleteRequest;

#[test]
fn resource_rotation_controlled_full_segment_preserves_original_neutral_confirmation_and_receipt() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture_before_bind_using(|_| {}, |_| {}, |config| config.wal.segment_bytes = 1024);
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let old_pointer = fs::read(f.root.path().join("db/wal/MANIFEST.head")).unwrap();
    let create = request("rotating-controlled");
    let receipt = cap
        .upsert_with_receipt(&f.db, "rotating-create", &create)
        .unwrap();
    assert_eq!(receipt.response().commit_seq, before + 1);
    assert_ne!(
        fs::read(f.root.path().join("db/wal/MANIFEST.head")).unwrap(),
        old_pointer
    );
    assert!(
        cap.upsert_with_receipt(&f.db, "rotating-create", &create)
            .unwrap()
            .response()
            .idempotent_replay
    );
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (1, 0)
    );
    data(&f).unwrap();
    let mut update = create;
    update.expected_version = Some(1);
    assert_eq!(
        cap.upsert(&f.db, "rotating-update", &update)
            .unwrap()
            .commit_seq,
        before + 2
    );
    assert_eq!(
        cap.delete(
            &f.db,
            "rotating-controlled",
            "rotating-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "controlled rotation".into()
            }
        )
        .unwrap()
        .commit_seq,
        before + 3
    );
    data(&f).unwrap();
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (1, 0)
    );
    assert!(!f.db.metrics().unwrap().storage.prepared_write_pending);
}

pub(super) fn request(id: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Resource {
            iri: format!("urn:native-control:{id}"),
            types: vec!["note".into()],
            scope: "test".into(),
        },
        attributes: Default::default(),
        expected_version: None,
    }
}
pub(super) fn identity(
    authority: &Arc<QueryIdentityAuthority>,
    tenant: &str,
    subject: &str,
    expires_at: Deadline,
) -> SecurityQueryPrincipal {
    authority
        .issue(
            tenant,
            subject,
            7,
            [0x61; 32],
            QueryIdentityGrant {
                capabilities: BTreeSet::from(["resource.write".to_owned()]),
                agent: Some("host-adapter".into()),
                purpose: Some("administration".into()),
                workspace: Some("space-a".into()),
                sources: Some(BTreeSet::from(["tenant-config".to_owned()])),
                classifications: Some(BTreeSet::from(["internal".to_owned()])),
                targets: None,
                expires_at,
            },
        )
        .unwrap()
}
pub(super) fn assert_uncommitted(f: &Fixture, before: u64) {
    let snapshot = f.db.metrics().unwrap();
    assert_eq!(
        (
            snapshot.wal_head,
            snapshot.storage_head,
            snapshot.state_head
        ),
        (before, before, before)
    );
    assert!(!snapshot.storage.prepared_write_pending);
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a")
            .1,
        0
    );
}

#[test]
fn encrypted_control_native_write_513_creates_confirm_with_original_63_64_publication_threshold() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let _phase = crate::engine::test_native_phase::enter("controlled-513-create");
    let f = fixture();
    let mut published_head = fs::read(head(&f)).unwrap();
    let initial = f.db.commit_seq().unwrap();
    let total = std::time::Instant::now();
    let mut last_maintenance = total;
    let mut last_refresh = total;
    for i in 0..513 {
        // The host refresh cadence and the 64-step publication threshold are
        // independent. Keep the original receipt alive between requests, just
        // as the production host does, without publishing the partial prefix.
        if last_refresh.elapsed() >= f.control.refresh_interval() {
            let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
            assert_eq!(
                (report.current, report.failed, report.activation_attempts),
                (1, 0, 0)
            );
            assert_eq!(fs::read(head(&f)).unwrap(), published_head);
            assert_eq!(f.db.commit_seq().unwrap(), initial + i);
            eprintln!(
                "native-create-host-refresh count={i} since_refresh_ms={} total_ms={}",
                last_refresh.elapsed().as_millis(),
                total.elapsed().as_millis()
            );
            last_refresh = std::time::Instant::now();
        }
        let id = format!("actual-create-{i}");
        let operation = std::time::Instant::now();
        let response = writer(&f.db, &f.control)
            .upsert(&f.db, &id, &request(&id))
            .unwrap_or_else(|error| panic!("native controlled create {i}: {error:?}; operation_ms={} since_maintenance_ms={} total_ms={}", operation.elapsed().as_millis(), last_maintenance.elapsed().as_millis(), total.elapsed().as_millis()));
        assert_eq!(response.commit_seq, initial + i + 1);
        assert!(!response.idempotent_replay);
        data(&f).unwrap();
        assert_eq!(
            f.control
                .inner_for_test()
                .test_neutral_proof_counts("tenant-a"),
            (1, 0)
        );
        assert_eq!(fs::read(head(&f)).unwrap(), published_head);
        // Normal host maintenance runs outside requests. Preserve the existing
        // 30-second receipts and 64-step publication policy for this long run.
        if (i + 1) % 64 == 0 {
            let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
            assert_eq!(
                (report.current, report.failed, report.activation_attempts),
                (1, 0, 1)
            );
            let next_head = fs::read(head(&f)).unwrap();
            assert_ne!(next_head, published_head);
            published_head = next_head;
            check(&f).unwrap();
            eprintln!(
                "native-create-prefix count={} since_maintenance_ms={} total_ms={}",
                i + 1,
                last_maintenance.elapsed().as_millis(),
                total.elapsed().as_millis()
            );
            last_maintenance = std::time::Instant::now();
            last_refresh = last_maintenance;
        }
    }
    assert_eq!(fs::read(head(&f)).unwrap(), published_head);
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 0)
    );
    assert!(check(&f).is_err());
    data(&f).unwrap();
    assert_eq!(fs::read(head(&f)).unwrap(), published_head);
}

#[test]
fn encrypted_control_native_write_create_update_delete_replay_and_exact_receipt() {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let create = request("receipt");
    let receipt = cap.upsert_with_receipt(&f.db, "create", &create).unwrap();
    let seq = receipt.response().commit_seq;
    assert!(!receipt.response().idempotent_replay);
    assert_eq!(receipt.audit().action, "resource.create_labeled");
    assert_eq!(receipt.resource().id, "receipt");
    assert_eq!(receipt.resource().version, 1);
    let replay = cap.upsert_with_receipt(&f.db, "create", &create).unwrap();
    assert!(replay.response().idempotent_replay);
    assert_eq!(replay.response().commit_seq, seq);
    let security = state(&f.db, "admin-a");
    let mut update = create;
    update.expected_version = Some(1);
    update.payload = ResourcePayload::Resource {
        iri: "urn:native-control:changed".into(),
        types: vec!["note".into()],
        scope: "test".into(),
    };
    let receipt = cap.upsert_with_receipt(&f.db, "update", &update).unwrap();
    assert_eq!(
        (receipt.response().commit_seq, receipt.resource().version),
        (seq + 1, 2)
    );
    assert_eq!(receipt.audit().action, "resource.upsert");
    let delete = DeleteRequest {
        expected_version: 2,
        reason: "test controlled delete".into(),
    };
    let deleted = cap.delete(&f.db, "receipt", "delete", &delete).unwrap();
    assert_eq!((deleted.version, deleted.commit_seq), (3, seq + 2));
    assert!(
        cap.delete(&f.db, "receipt", "delete", &delete)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(f.db.commit_seq().unwrap(), seq + 2);
    assert_eq!(state(&f.db, "admin-a"), security);
    data(&f).unwrap();
}

#[test]
fn encrypted_control_native_write_capability_issued_before_binding_cannot_bypass_control_even_on_replay()
 {
    let mut old = None;
    let f = fixture_before_bind(
        |_| {},
        |db| {
            old = Some(
                db.resource_write_capability(writer_principal(Deadline::after(
                    Duration::from_secs(30),
                )))
                .unwrap(),
            );
        },
    );
    let old = old.unwrap();
    let before = f.db.commit_seq().unwrap();
    let value = request("guarded");
    for _ in 0..2 {
        assert!(matches!(old.upsert(&f.db, "create", &value),
            Err(Error::CodedConflict { ref code, .. }) if code == "OBJECT_SECURITY_CURRENT_SOURCE_REQUIRED"));
        assert_uncommitted(&f, before);
    }
    writer(&f.db, &f.control)
        .upsert(&f.db, "create", &value)
        .unwrap();
    let committed = f.db.commit_seq().unwrap();
    assert!(matches!(old.upsert_with_receipt(&f.db, "create", &value),
        Err(Error::CodedConflict { ref code, .. }) if code == "OBJECT_SECURITY_CURRENT_SOURCE_REQUIRED"));
    assert!(
        matches!(old.delete(&f.db, "guarded", "delete", &DeleteRequest { expected_version: 1, reason: "deny".into() }),
        Err(Error::CodedConflict { ref code, .. }) if code == "OBJECT_SECURITY_CURRENT_SOURCE_REQUIRED")
    );
    assert_uncommitted(&f, committed);
}

#[test]
fn encrypted_control_native_write_foreign_owner_tenant_actor_and_expired_identity_fail_before_wal()
{
    let f = fixture();
    let other = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    assert!(
        matches!(cap.upsert(&other.db, "foreign", &request("foreign")),
        Err(Error::CodedConflict { ref code, .. }) if code == "ENCRYPTED_RESOURCE_CAPABILITY_DATABASE_MISMATCH")
    );
    assert!(
        f.db.resource_write_capability_with_control(
            writer_principal(Deadline::after(Duration::from_secs(30))),
            other.control.clone()
        )
        .is_err()
    );
    let authority = QueryIdentityAuthority::trusted_host();
    let until = Deadline::after(Duration::from_secs(30));
    assert!(
        f.db.resource_write_capability_with_control(
            identity(&authority, "tenant-b", "admin-a", until),
            f.control.clone()
        )
        .is_err()
    );
    let actor =
        f.db.resource_write_capability_with_control(
            identity(&authority, "tenant-a", "admin-b", until),
            f.control.clone(),
        )
        .unwrap();
    assert!(matches!(
        actor.upsert(&f.db, "actor", &request("actor")),
        Err(Error::Forbidden)
    ));
    let until = Deadline::after(Duration::from_secs(1));
    let expired = writer_principal(until);
    std::thread::sleep(until.remaining() + Duration::from_millis(10));
    assert!(
        f.db.resource_write_capability_with_control(expired, f.control.clone())
            .is_err()
    );
    assert_uncommitted(&f, before);
    assert_uncommitted(&other, before);
}

#[test]
fn encrypted_control_native_write_reauthorizes_policy_and_only_new_operation_captures_refreshed_source()
 {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let create = request("reauthorize");
    cap.upsert(&f.db, "create", &create).unwrap();
    publish(&f, 2, "admin-a");
    let before = f.db.commit_seq().unwrap();
    assert!(cap.upsert(&f.db, "create", &create).is_err());
    assert!(cap.upsert(&f.db, "next", &request("next")).is_err());
    assert_uncommitted(&f, before);
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert!(
        cap.upsert(&f.db, "create", &create)
            .unwrap()
            .idempotent_replay
    );
    cap.upsert(&f.db, "next", &request("next")).unwrap();
    data(&f).unwrap();
}

#[test]
fn encrypted_control_native_write_original_query_subpool_cannot_be_bypassed_by_parent_budget() {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let pool = &f.db.resources.query_memory;
    let baseline = pool.usage().used;
    let held = pool.reserve(pool.usage().limit - baseline).unwrap();
    assert!(
        cap.upsert(&f.db, "query-limit", &request("query-limit"))
            .is_err()
    );
    drop(held);
    assert_eq!(pool.usage().used, baseline);
    assert_uncommitted(&f, before);
    cap.upsert(&f.db, "query-limit", &request("query-limit"))
        .unwrap();
    data(&f).unwrap();
}
