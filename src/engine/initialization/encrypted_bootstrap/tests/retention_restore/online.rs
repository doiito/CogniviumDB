//! Actual Some Active history followed by public encrypted writers, no rebuild.
use super::*;
use crate::engine::{
    DatabaseEncryptionConfig, DatabaseRuntime, EncryptedDatabase, RetentionManageScope,
};
use crate::model::{MemoryKind, MemoryWriteRequest};
use std::sync::Arc;

#[path = "online/boundaries.rs"]
mod boundaries;
#[path = "online/catch_up.rs"]
mod catch_up;
#[cfg(feature = "fault-injection")]
#[path = "online/durable_failure.rs"]
mod durable_failure;
#[path = "online/http.rs"]
mod http;
#[path = "online/process.rs"]
mod process;
#[path = "online/switch_visibility.rs"]
mod switch_visibility;
#[path = "online/typed.rs"]
mod typed;

fn public(f: &Seeded) -> (Arc<EncryptedDatabase>, DatabaseConfig, DatabaseRuntime) {
    let config = f.config.clone().with_encryption(
        DatabaseEncryptionConfig::new(
            f.resources.root.database_id,
            f.resources.root.security_domain,
            f.resources.root.active_key_id.clone(),
        )
        .unwrap(),
    );
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(f.provider.clone())
        .unwrap();
    (
        Arc::new(EncryptedDatabase::open(config.clone(), resources.clone()).unwrap()),
        config,
        resources,
    )
}

fn pending(error: Error) {
    assert!(
        matches!(error, Error::Backpressure {ref code, ..} if code == "ENCRYPTED_RETENTION_COMMIT_PENDING"),
        "{error:?}"
    );
}

#[test]
fn actual_some_active_original_business_semantic_and_governance_families_preserve_native_requests_and_replay()
 {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for (family, count) in [("business", 10), ("semantic", 12), ("governance", 11)] {
        for index in 0..count {
            let mut f = seed(true, 0);
            if family == "governance" {
                f.config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
                f.config.observation_quarantine.rejected_ttl = Some(Duration::from_secs(1));
            }
            let (db, config, resources) = public(&f);
            type OriginalCase = Box<dyn Fn(&EncryptedDatabase, &str) -> Result<(u64, bool)>>;
            let case: OriginalCase = match family {
                "business" => Box::new(db.active_business_case_for_test(index)),
                "semantic" => Box::new(db.active_semantic_case_for_test(index)),
                "governance" => Box::new(db.active_governance_case_for_test(index)),
                _ => unreachable!(),
            };
            let head = db.commit_seq().unwrap();
            assert_eq!(
                case(&db, "active-original-native").unwrap(),
                (head + 1, false),
                "{family}/{index}"
            );
            assert_eq!(
                case(&db, "active-original-native").unwrap(),
                (head + 1, true),
                "{family}/{index}"
            );
            db.ready().unwrap();
            assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
            drop(db);
            let reopened = EncryptedDatabase::open(config, resources).unwrap();
            reopened.ready().unwrap();
            assert_eq!(reopened.commit_seq().unwrap(), head + 1);
            assert_eq!(
                case(&reopened, "active-original-native").unwrap(),
                (head + 1, true),
                "{family}/{index} after reopen"
            );
        }
    }
}

#[test]
fn actual_after_authority_reentry_rejects_ready_reads_writes_and_backups_without_holding_locks() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let (db, _, _) = public(&f);
    let called = Arc::new(AtomicBool::new(false));
    let hook_db = db.clone();
    let hook_called = called.clone();
    let output = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let path = output.path().join("must-not-be-created");
    let hook_path = path.clone();
    let result = crate::engine::authority::with_evidence_read_hook(
        Box::new(move || {
            assert_eq!(hook_db.active_retention_window_for_test(), (true, true));
            let metrics = hook_db.metrics().unwrap();
            assert!(!metrics.ready && !metrics.storage.prepared_write_pending);
            assert_eq!(
                (metrics.wal_head, metrics.storage_head, metrics.state_head),
                (4, 4, 4)
            );
            pending(hook_db.ready().unwrap_err());
            pending(
                hook_db
                    .ingest(
                        "tenant",
                        "reentrant-must-refuse",
                        crate::engine::tests::input(),
                    )
                    .unwrap_err(),
            );
            pending(hook_db.key_dependency_snapshot().unwrap_err());
            pending(hook_db.backup(&hook_path).unwrap_err());
            hook_called.store(true, Ordering::SeqCst);
        }),
        || {
            db.ingest(
                "tenant",
                "actual-point-reentry",
                crate::engine::tests::input(),
            )
        },
    );
    assert_eq!(result.unwrap().commit_seq, 4);
    assert!(called.load(Ordering::SeqCst));
    assert!(!path.exists());
    db.ready().unwrap();
    assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
    assert_eq!(
        db.ingest(
            "tenant",
            "reentrant-must-refuse",
            crate::engine::tests::input()
        )
        .unwrap()
        .commit_seq,
        5
    );
}

#[test]
fn durable_actual_after_authority_panic_or_external_fence_keeps_engine_usable_and_reopens_original_record()
 {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for unwind in [false, true] {
        let f = seed(true, 0);
        let (db, config, resources) = public(&f);
        let hook_db = db.clone();
        let called = Arc::new(AtomicBool::new(false));
        let hook_called = called.clone();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::engine::authority::with_evidence_read_hook(
                Box::new(move || {
                    assert_eq!(hook_db.active_retention_window_for_test(), (true, true));
                    pending(hook_db.ready().unwrap_err());
                    hook_called.store(true, Ordering::SeqCst);
                    if unwind {
                        panic!("actual encrypted post-durable authority point unwind");
                    }
                    hook_db.fence_active_retention_for_test().unwrap();
                }),
                || {
                    db.ingest(
                        "tenant",
                        "durable-point-fault",
                        crate::engine::tests::input(),
                    )
                },
            )
        }));
        if unwind {
            assert!(outcome.is_err());
        } else {
            assert!(matches!(
                outcome.unwrap(),
                Err(Error::RecoveryRequired { .. })
            ));
        }
        assert!(called.load(Ordering::SeqCst));
        assert_eq!(db.active_retention_window_for_test(), (true, true));
        assert!(matches!(db.ready(), Err(Error::RecoveryRequired { .. })));
        assert!(!db.metrics().unwrap().ready);
        drop(db);
        let reopened = EncryptedDatabase::open(config, resources).unwrap();
        reopened.ready().unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 4);
        let replay = reopened
            .ingest(
                "tenant",
                "durable-point-fault",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert!(replay.idempotent_replay && replay.commit_seq == 4);
        assert_eq!(
            reopened
                .ingest("tenant", "after-recovery", crate::engine::tests::input())
                .unwrap()
                .commit_seq,
            5
        );
    }
}

#[test]
fn actual_some_active_root_commits_original_business_and_noop_without_rebuilding() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for participants in [None, Some(4)] {
        let f = seed(true, 0);
        let mut config = f.config.clone().with_encryption(
            DatabaseEncryptionConfig::new(
                f.resources.root.database_id,
                f.resources.root.security_domain,
                f.resources.root.active_key_id.clone(),
            )
            .unwrap(),
        );
        config.retention_runtime.build_sync_participants = participants;
        let resources = DatabaseRuntime::default()
            .with_encryption_key_provider(f.provider.clone())
            .unwrap();
        let db = EncryptedDatabase::open(config.clone(), resources.clone()).unwrap();
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), 3);
        let first = db
            .ingest(
                "tenant",
                "actual-active-ingest",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert_eq!(first.commit_seq, 4);
        let replayed = db
            .ingest(
                "tenant",
                "actual-active-ingest",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert!(replayed.idempotent_replay);
        assert_eq!(replayed.commit_seq, 4);
        let memory = MemoryWriteRequest {
            id: Some("active-memory".into()),
            kind: MemoryKind::Episodic,
            agent_id: "active-agent".into(),
            content: serde_json::json!({"text":"无关大正文"}),
            text: "无关大正文".into(),
            source_digest: Some("sha256:active-memory-source".into()),
            provenance_ids: Vec::new(),
            event_time: None,
            expires_at: None,
            expected_version: None,
        };
        assert_eq!(
            db.upsert_memory("tenant", "actual-active-memory", &memory)
                .unwrap()
                .commit_seq,
            5
        );
        let scope = RetentionManageScope::new("active-admin", 1, [7; 32]).unwrap();
        let registered = db
            .register_retention_generation(
                "system",
                "beside-active-register",
                &serde_json::from_str(
                    r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
                )
                .unwrap(),
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        let generation = registered.view().generation;
        assert_eq!(registered.view().commit_seq, 6);
        drop(registered);
        let built = db
            .build_retention_generation(
                "system",
                generation,
                "beside-active-build",
                &Default::default(),
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(built.view().commit_seq, 7);
        drop(built);
        db.ready().unwrap();
        let out = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let backup = out.path().join("backup");
        assert_eq!(db.backup(&backup).unwrap().commit_seq, 7);
        let mut target = config.clone();
        target.data_dir = out.path().join("restored");
        EncryptedDatabase::restore(&backup, target.clone(), resources.clone()).unwrap();
        EncryptedDatabase::finalize_restore(&backup, target.clone(), resources.clone()).unwrap();
        let restored = EncryptedDatabase::open(target, resources.clone()).unwrap();
        restored.ready().unwrap();
        assert_eq!(restored.commit_seq().unwrap(), 7);
        assert!(
            restored
                .ingest(
                    "tenant",
                    "actual-active-ingest",
                    crate::engine::tests::input()
                )
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(
            restored
                .ingest(
                    "tenant",
                    "restored-active-next",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            8
        );
        drop((restored, db));
        let reopened = EncryptedDatabase::open(config, resources).unwrap();
        reopened.ready().unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 7);
        assert_eq!(
            reopened
                .ingest(
                    "tenant",
                    "reopened-active-next",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            8
        );
    }
}
