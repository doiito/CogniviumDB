use super::super::rotation_test_support::{Call, RotationProvider};
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::sync::mpsc;

fn fixture() -> (
    tempfile::TempDir,
    Arc<EncryptedDatabase>,
    Arc<RotationProvider>,
    Arc<QueryIdentityAuthority>,
) {
    let root = tempfile::tempdir().unwrap();
    let mut config = encrypted_config(root.path());
    config.wal.segment_bytes = 1024;
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    publish_policy(&db);
    (root, db, provider, QueryIdentityAuthority::trusted_host())
}
fn assert_head(db: &EncryptedDatabase, head: u64) {
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (head, head, head)
    );
    assert!(!metrics.storage.prepared_write_pending);
}

#[test]
fn resource_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let (_root, db, provider, authority) = fixture();
            let cap = capability(&db, &authority);
            provider.arm(call, offset);
            let writing = db.clone();
            let first = std::thread::spawn(move || {
                cap.upsert(&writing, "paused-create", &create_request("urn:paused"))
            });
            if !provider.wait() {
                provider.release();
                panic!(
                    "Resource rotation pause not reached: {:?}",
                    first.join().unwrap()
                );
            }
            let (sender, receiver) = mpsc::channel();
            let independent = db.clone();
            let writer = std::thread::spawn(move || {
                let pending = independent
                    .metrics()
                    .map(|metrics| metrics.storage.prepared_write_pending);
                let result = independent.ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                );
                let _ = sender.send((pending, result));
            });
            let concurrent = receiver.recv_timeout(Duration::from_secs(5));
            provider.release();
            writer.join().unwrap();
            let original = first.join().unwrap();
            let (pending, concurrent) =
                concurrent.expect("provider phase retained transaction or Storage admission");
            assert!(!pending.unwrap());
            assert_eq!(concurrent.unwrap().commit_seq, 2);
            assert!(
                matches!(original, Err(Error::Backpressure { .. })),
                "call={call:?} offset={offset}: {original:?}"
            );
            assert_head(&db, 2);
        }
    }
}

#[test]
fn resource_rotation_local_publication_preserves_create_update_delete_and_replay_without_provider()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, provider, authority) = fixture();
    let cap = capability(&db, &authority);
    let mut request = create_request("urn:local");
    for version in 1..=3 {
        provider.forbidden.store(false, Ordering::SeqCst);
        provider.forbid_after_decrypt.store(
            provider.decrypts.load(Ordering::SeqCst) + 6,
            Ordering::SeqCst,
        );
        if version < 3 {
            request.expected_version = (version == 2).then_some(1);
            let key = format!("upsert-{version}");
            assert_eq!(cap.upsert(&db, &key, &request).unwrap().version, version);
            assert!(provider.forbidden.load(Ordering::SeqCst));
            assert!(cap.upsert(&db, &key, &request).unwrap().idempotent_replay);
        } else {
            let delete = DeleteRequest {
                expected_version: 2,
                reason: "local publication".into(),
            };
            assert_eq!(cap.delete(&db, "r", "delete", &delete).unwrap().version, 3);
            assert!(provider.forbidden.load(Ordering::SeqCst));
            assert!(
                cap.delete(&db, "r", "delete", &delete)
                    .unwrap()
                    .idempotent_replay
            );
        }
    }
    assert_head(&db, 4);
    provider.forbidden.store(false, Ordering::SeqCst);
    drop(cap);
    drop(db);
    let mut config = encrypted_config(root.path());
    config.wal.segment_bytes = 1024;
    let reopened = EncryptedDatabase::open(
        config,
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap(),
    )
    .unwrap();
    assert_head(&reopened, 4);
    assert!(
        capability(&reopened, &authority)
            .delete(
                &reopened,
                "r",
                "delete",
                &DeleteRequest {
                    expected_version: 2,
                    reason: "local publication".into()
                }
            )
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn resource_rotation_all_key_failures_keep_heads_pointer_and_permit_retryable() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let (root, db, provider, authority) = fixture();
            let cap = capability(&db, &authority);
            let before = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
            let (counter, target) = match call {
                Call::Generate => (&provider.generates, &provider.deny_generate),
                Call::Decrypt => (&provider.decrypts, &provider.deny_decrypt),
            };
            target.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
            assert!(
                cap.upsert(&db, "retry", &create_request("urn:retry"))
                    .is_err()
            );
            assert_head(&db, 1);
            assert_eq!(
                std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
                before
            );
            target.store(0, Ordering::SeqCst);
            assert_eq!(
                cap.upsert(&db, "retry", &create_request("urn:retry"))
                    .unwrap()
                    .commit_seq,
                2
            );
            assert_head(&db, 2);
        }
    }
}

#[test]
fn resource_rotation_identity_revocation_during_provider_precedes_physical_publication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, provider, authority) = fixture();
    let cap = capability(&db, &authority);
    let before = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    provider.arm(Call::Generate, 1);
    let writing = db.clone();
    let first =
        std::thread::spawn(move || cap.upsert(&writing, "revoked", &create_request("urn:revoked")));
    if !provider.wait() {
        provider.release();
        panic!(
            "Resource rotation pause not reached: {:?}",
            first.join().unwrap()
        );
    }
    let revoked = authority.invalidate();
    provider.release();
    let result = first.join().unwrap();
    assert!(revoked);
    assert!(matches!(
        result,
        Err(Error::Forbidden) | Err(Error::CodedConflict { .. })
    ));
    assert_head(&db, 1);
    assert_eq!(
        std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
        before
    );
    assert!(authority.recover());
    assert_eq!(
        capability(&db, &authority)
            .upsert(&db, "revoked", &create_request("urn:revoked"))
            .unwrap()
            .commit_seq,
        2
    );
}

#[test]
fn resource_rotation_original_request_deadline_cannot_be_renewed_after_provider_pause() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, provider, authority) = fixture();
    let mut grant = grant("tenant-config");
    let expires = Deadline::after(Duration::from_secs(2));
    grant.expires_at = expires;
    let principal = authority
        .issue("tenant-a", "writer-a", 11, [0x61; 32], grant)
        .unwrap();
    let cap = db.resource_write_capability(principal).unwrap();
    let before = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    provider.arm(Call::Generate, 1);
    let writing = db.clone();
    let first =
        std::thread::spawn(move || cap.upsert(&writing, "expired", &create_request("urn:expired")));
    if !provider.wait() {
        provider.release();
        panic!(
            "Resource rotation pause not reached: {:?}",
            first.join().unwrap()
        );
    }
    std::thread::sleep(expires.remaining());
    provider.release();
    assert!(matches!(
        first.join().unwrap(),
        Err(Error::DeadlineExceeded)
    ));
    assert_head(&db, 1);
    assert_eq!(
        std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
        before
    );
}

#[test]
fn resource_rotation_provider_unwind_refunds_admission_without_poisoning_runtime() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, provider, authority) = fixture();
    let cap = capability(&db, &authority);
    let before = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    provider.panic_generate.store(
        provider.generates.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cap.upsert(
            &db,
            "unwind",
            &create_request("urn:unwind")
        )))
        .is_err()
    );
    assert_head(&db, 1);
    assert_eq!(
        std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
        before
    );
    provider.panic_generate.store(0, Ordering::SeqCst);
    assert_eq!(
        cap.upsert(&db, "unwind", &create_request("urn:unwind"))
            .unwrap()
            .commit_seq,
        2
    );
}
