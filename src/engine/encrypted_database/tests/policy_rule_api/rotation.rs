use super::super::rotation_test_support::{Call, RotationProvider};
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::{
    sync::{atomic::Ordering, mpsc},
    time::Duration,
};

#[derive(Clone, Copy, Debug)]
enum Kind {
    Policy,
    Hook,
    Binding,
    Bootstrap,
}

enum Request {
    Policy {
        request: ObjectPolicyPublishRequest,
        bootstrap: bool,
    },
    Hook(HookRulePublishRequest),
    Binding,
}
impl Request {
    fn apply(
        &self,
        db: &EncryptedDatabase,
        key: &str,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let admin = principal("admin-a", false);
        match self {
            Self::Policy { request, bootstrap } => {
                db.publish_object_policy(&principal("admin-a", *bootstrap), key, request)
            }
            Self::Hook(request) => db.publish_hook_rule(&admin, key, request),
            Self::Binding => db
                .bind_object_security_anchor(
                    &admin,
                    &ObjectSecurityAnchorAuthority::trusted_host("rotation-security-authority")
                        .unwrap(),
                    key,
                    30_000,
                )
                .map(|registration| {
                    assert_eq!(
                        registration.activation,
                        ObjectSecurityAnchorActivation::DurableStaged
                    );
                    registration.result
                }),
        }
    }
}

struct Fixture {
    db: Arc<EncryptedDatabase>,
    provider: Arc<RotationProvider>,
    request: Arc<Request>,
    _root: tempfile::TempDir,
}
fn fixture(kind: Kind) -> Fixture {
    fixture_adjust(kind, |_| {})
}
fn fixture_adjust(kind: Kind, adjust: impl FnOnce(&mut DatabaseConfig)) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[91; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = encrypted_config(root.path(), roots);
    config.wal.segment_bytes = 1024;
    adjust(&mut config);
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    if matches!(kind, Kind::Bootstrap) {
        db.ingest("tenant-independent", "seed", crate::engine::tests::input())
            .unwrap();
    } else {
        db.publish_object_policy(
            &principal("admin-a", true),
            "seed-policy",
            &policy_request(1, None, "admin-a"),
        )
        .unwrap();
    }
    let request = Arc::new(match kind {
        Kind::Policy => Request::Policy {
            request: policy_request(2, Some(1), "admin-a"),
            bootstrap: false,
        },
        Kind::Bootstrap => Request::Policy {
            request: policy_request(1, None, "admin-a"),
            bootstrap: true,
        },
        Kind::Hook => Request::Hook(signed_rule_request(
            &key,
            Stage::Event,
            vec![Clause {
                field: Field::EventType,
                equals: "claim.transitioned".into(),
            }],
            Action::RouteOutbox {
                route: "rotation-index".into(),
            },
        )),
        Kind::Binding => Request::Binding,
    });
    Fixture {
        db,
        provider,
        request,
        _root: root,
    }
}
fn assert_head(db: &EncryptedDatabase, expected: u64) {
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (expected, expected, expected)
    );
    assert!(!metrics.storage.prepared_write_pending);
}
fn pause_and_advance(kind: Kind, call: Call, offset: usize) {
    let f = fixture(kind);
    f.provider.arm(call, offset);
    let db = f.db.clone();
    let request = f.request.clone();
    let first = std::thread::spawn(move || request.apply(&db, "paused-management"));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "management pause not reached ({kind:?}/{call:?}/{offset}): {:?}",
            first.join().unwrap()
        );
    }
    let (sender, receiver) = mpsc::channel();
    let independent = f.db.clone();
    let writer = std::thread::spawn(move || {
        let pending = independent
            .metrics()
            .map(|m| m.storage.prepared_write_pending);
        let result = independent.ingest(
            "tenant-independent",
            "advance",
            crate::engine::tests::input(),
        );
        let _ = sender.send((pending, result));
    });
    let concurrent = receiver.recv_timeout(Duration::from_secs(5));
    // Every assertion follows release/join, including a failed old-code probe.
    f.provider.release();
    writer.join().unwrap();
    let original = first.join().unwrap();
    let (pending, result) =
        concurrent.expect("management KMS retained Engine or Storage admission");
    assert!(!pending.unwrap());
    assert_eq!(result.unwrap().commit_seq, 2);
    assert!(
        matches!(
            original,
            Err(Error::Backpressure { .. }) | Err(Error::CodedConflict { .. })
        ),
        "{kind:?}/{call:?}/{offset}: {original:?}"
    );
    assert_head(&f.db, 2);
}

#[test]
fn policy_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            pause_and_advance(Kind::Policy, call, offset);
        }
    }
}

#[test]
fn policy_rotation_hook_and_binding_release_first_generate_and_last_decrypt() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Hook, Kind::Binding] {
        for (call, offset) in [(Call::Generate, 1), (Call::Decrypt, 6)] {
            pause_and_advance(kind, call, offset);
        }
    }
}

#[test]
fn policy_rotation_three_apis_publish_replay_and_reopen_without_provider_after_authentication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Policy, Kind::Hook, Kind::Binding] {
        let f = fixture(kind);
        let before = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
        f.provider.forbid_after_decrypt.store(
            f.provider.decrypts.load(Ordering::SeqCst) + 6,
            Ordering::SeqCst,
        );
        assert_eq!(
            f.request
                .apply(&f.db, "local-management")
                .unwrap()
                .commit_seq,
            2
        );
        assert!(
            f.provider.forbidden.load(Ordering::SeqCst),
            "{kind:?} did not consume final authentication"
        );
        assert!(
            f.request
                .apply(&f.db, "local-management")
                .unwrap()
                .idempotent_replay
        );
        assert_head(&f.db, 2);
        assert_ne!(
            std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
            before
        );
        f.provider.forbidden.store(false, Ordering::SeqCst);
        let cfg = f.db.config.clone();
        let runtime = f.db.device_runtime.clone();
        let Fixture {
            db, request, _root, ..
        } = f;
        drop(db);
        let reopened = EncryptedDatabase::open(cfg, runtime).unwrap();
        assert_head(&reopened, 2);
        assert!(
            request
                .apply(&reopened, "local-management")
                .unwrap()
                .idempotent_replay
        );
        assert!(_root.path().exists());
    }
}

#[test]
fn policy_rotation_key_rejections_preserve_three_heads_pointer_permit_and_exact_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Policy, Kind::Hook, Kind::Binding] {
        for call in [Call::Generate, Call::Decrypt] {
            let f = fixture(kind);
            let before = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
            let memory = f.db.metrics().unwrap().transaction_memory.used;
            match call {
                Call::Generate => f.provider.deny_generate.store(
                    f.provider.generates.load(Ordering::SeqCst) + 1,
                    Ordering::SeqCst,
                ),
                Call::Decrypt => f.provider.deny_decrypt.store(
                    f.provider.decrypts.load(Ordering::SeqCst) + 6,
                    Ordering::SeqCst,
                ),
            }
            assert!(
                f.request.apply(&f.db, "retry-management").is_err(),
                "{kind:?}/{call:?}"
            );
            assert_head(&f.db, 1);
            assert_eq!(f.db.metrics().unwrap().transaction_memory.used, memory);
            assert_eq!(
                std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                before
            );
            assert_eq!(
                f.request
                    .apply(&f.db, "retry-management")
                    .unwrap()
                    .commit_seq,
                2
            );
        }
    }
}

#[test]
fn policy_rotation_original_request_deadline_is_not_renewed_after_provider_pause() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let mut f = fixture(Kind::Policy);
    let Request::Policy { request, .. } = Arc::get_mut(&mut f.request).unwrap() else {
        unreachable!()
    };
    request.deadline_ms = 2_000;
    let before = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
    f.provider.arm(Call::Generate, 1);
    let db = f.db.clone();
    let request = f.request.clone();
    let first = std::thread::spawn(move || request.apply(&db, "expired-management"));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "deadline probe missed provider pause: {:?}",
            first.join().unwrap()
        );
    }
    std::thread::sleep(Duration::from_millis(2_100));
    f.provider.release();
    assert!(matches!(
        first.join().unwrap(),
        Err(Error::DeadlineExceeded)
    ));
    assert_head(&f.db, 1);
    assert_eq!(
        std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
        before
    );
}

#[test]
fn policy_rotation_provider_unwind_refunds_original_admission_without_poisoning_runtime() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture(Kind::Policy);
    let before = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
    let memory = f.db.metrics().unwrap().transaction_memory.used;
    f.provider.panic_generate.store(
        f.provider.generates.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f
            .request
            .apply(&f.db, "unwind-management")))
        .is_err()
    );
    assert_head(&f.db, 1);
    assert_eq!(f.db.metrics().unwrap().transaction_memory.used, memory);
    assert_eq!(
        std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
        before
    );
    f.provider.panic_generate.store(0, Ordering::SeqCst);
    assert_eq!(
        f.request
            .apply(&f.db, "unwind-management")
            .unwrap()
            .commit_seq,
        2
    );
}

#[test]
fn policy_rotation_actual_management_revocation_rejects_each_original_plan() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Policy, Kind::Hook, Kind::Binding] {
        let f = fixture(kind);
        f.provider.arm(Call::Generate, 1);
        let db = f.db.clone();
        let request = f.request.clone();
        let first = std::thread::spawn(move || request.apply(&db, "revoked-management"));
        if !f.provider.wait() {
            f.provider.release();
            panic!(
                "revocation probe missed provider: {:?}",
                first.join().unwrap()
            );
        }
        let (send, receive) = mpsc::channel();
        let db = f.db.clone();
        let revoking = std::thread::spawn(move || {
            let result = db.publish_object_policy(
                &principal("admin-a", false),
                "revocation",
                &policy_request(2, Some(1), "admin-b"),
            );
            let _ = send.send(result);
        });
        let independent = receive.recv_timeout(Duration::from_secs(5));
        f.provider.release();
        revoking.join().unwrap();
        let result = first.join().unwrap();
        assert_eq!(
            independent
                .expect("revocation blocked by original KMS")
                .unwrap()
                .commit_seq,
            2
        );
        assert!(
            matches!(
                result,
                Err(Error::Backpressure { .. }) | Err(Error::CodedConflict { .. })
            ),
            "{kind:?}: {result:?}"
        );
        assert_head(&f.db, 2);
        assert!(matches!(
            f.request.apply(&f.db, "revoked-management"),
            Err(Error::Forbidden)
        ));
        assert_head(&f.db, 2);
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn policy_rotation_hook_before_and_after_wal_preserve_fault_and_reopen_boundaries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for point in [
        HookCommitFaultPoint::BeforeWal,
        HookCommitFaultPoint::AfterWal,
    ] {
        let faults = HookRuleCommitFaultController::default();
        faults.arm(point, 1, FaultAction::Error).unwrap();
        let f = fixture_adjust(Kind::Hook, |config| {
            config.hook_rule_commit_faults = Some(faults.clone())
        });
        let before = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
        assert!(matches!(
            f.request.apply(&f.db, "fault-management"),
            Err(Error::RecoveryRequired { .. })
        ));
        assert!(faults.was_triggered());
        if point == HookCommitFaultPoint::BeforeWal {
            assert_head(&f.db, 1);
            assert_eq!(
                std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                before
            );
            assert_eq!(
                f.request
                    .apply(&f.db, "fault-management")
                    .unwrap()
                    .commit_seq,
                2
            );
        } else {
            assert!(matches!(
                f.db.commit_seq(),
                Err(Error::RecoveryRequired { .. })
            ));
            let cfg = f.db.config.clone();
            let runtime = f.db.device_runtime.clone();
            let Fixture {
                db, request, _root, ..
            } = f;
            drop(db);
            let reopened = EncryptedDatabase::open(cfg, runtime).unwrap();
            assert_head(&reopened, 2);
            assert!(
                request
                    .apply(&reopened, "fault-management")
                    .unwrap()
                    .idempotent_replay
            );
            assert!(_root.path().exists());
        }
    }
}

#[test]
fn policy_rotation_bootstrap_without_lease_rejects_a_real_competing_first_publication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture(Kind::Bootstrap);
    f.provider.arm(Call::Generate, 1);
    let db = f.db.clone();
    let request = f.request.clone();
    let first = std::thread::spawn(move || request.apply(&db, "old-bootstrap"));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "bootstrap probe missed provider: {:?}",
            first.join().unwrap()
        );
    }
    let (send, receive) = mpsc::channel();
    let db = f.db.clone();
    let request = f.request.clone();
    let winner = std::thread::spawn(move || {
        let _ = send.send(request.apply(&db, "winning-bootstrap"));
    });
    let result = receive.recv_timeout(Duration::from_secs(5));
    f.provider.release();
    winner.join().unwrap();
    let stale = first.join().unwrap();
    assert_eq!(
        result
            .expect("bootstrap retained Engine or Storage")
            .unwrap()
            .commit_seq,
        2
    );
    assert!(
        matches!(
            stale,
            Err(Error::Backpressure { .. }) | Err(Error::CodedConflict { .. })
        ),
        "{stale:?}"
    );
    assert_head(&f.db, 2);
    assert!(
        f.request
            .apply(&f.db, "winning-bootstrap")
            .unwrap()
            .idempotent_replay
    );
}
