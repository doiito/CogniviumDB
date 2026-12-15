//! Exercise the public encrypted switch API with real durable generations.
use super::*;
use cognivium_retention_control_api::RetentionSwitchRequest;
mod admissions;

fn request(generation: u64, expected_active: Option<u64>) -> RetentionSwitchRequest {
    RetentionSwitchRequest {
        generation,
        expected_active,
        limits: Default::default(),
    }
}

pub(super) fn second_ready(f: &Fixture) {
    drop(
        f.db.register_retention_generation(
            "system",
            "native-second-register",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    drop(
        f.db.build_retention_generation(
            "system",
            2,
            "native-second-ready",
            &build(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
}

fn call(
    db: &EncryptedDatabase,
    key: &str,
    request: &RetentionSwitchRequest,
    rollback: bool,
) -> Result<RetentionWriteReceipt> {
    if rollback {
        db.rollback_retention_generation("system", key, request, &scope(), Deadline::unbounded())
    } else {
        db.activate_retention_generation("system", key, request, &scope(), Deadline::unbounded())
    }
}

fn operations() -> [(RetentionSwitchRequest, bool, &'static str); 3] {
    [
        (request(1, None), false, "native-first"),
        (request(2, Some(1)), false, "native-second"),
        (request(1, Some(2)), true, "native-rollback"),
    ]
}

#[test]
fn public_first_some_and_rollback_preserve_receipts_runtime_writes_and_authenticated_reopen() {
    let _physical = physical();
    for empty in [true, false] {
        let f = Fixture::new(empty, None, false);
        first_activation::prepare(&f);
        let mut original = None;
        let mut seqs = Vec::new();
        for (req, rollback, key) in operations() {
            if req.generation == 2 {
                second_ready(&f);
            }
            let head = f.db.commit_seq().unwrap();
            let outputs = f.provider.outputs.load(Ordering::Relaxed);
            let receipt = call(&f.db, key, &req, rollback).unwrap();
            assert_eq!(receipt.view().commit_seq, head + 1);
            assert_eq!(receipt.view().generation, req.generation);
            assert_eq!(receipt.view().state, RetentionLifecycleState::Active);
            assert!(!receipt.view().idempotent_replay);
            assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
            let record = f.db.runtime.test_integration_record(head + 1).unwrap();
            assert_eq!(record.audit.subject, scope().subject());
            assert_eq!(
                record.request_digest.as_deref(),
                Some(write::switch_digest(&scope(), req, rollback).as_str())
            );
            let runtime =
                f.db.runtime
                    .test_retention_original_runtime()
                    .unwrap()
                    .unwrap();
            if let Some(original) = &original {
                assert!(Arc::ptr_eq(original, &runtime));
            } else {
                original = Some(runtime.clone());
            }
            assert!(runtime.test_switch_slot().is_none());
            seqs.push(receipt.view().commit_seq);
            drop(receipt);
            f.db.ready().unwrap();
        }
        let written =
            f.db.ingest(
                "tenant",
                "native-after-switch",
                crate::engine::tests::input(),
            )
            .unwrap();
        let head = written.commit_seq;
        for ((req, rollback, key), seq) in operations().into_iter().zip(&seqs) {
            let replay = call(&f.db, key, &req, rollback).unwrap();
            assert!(replay.view().idempotent_replay);
            assert_eq!(replay.view().commit_seq, *seq);
        }
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        drop(original);
        drop(f.db);
        let db = EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap();
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), head);
        for ((req, rollback, key), seq) in operations().into_iter().zip(seqs) {
            let replay = call(&db, key, &req, rollback).unwrap();
            assert!(replay.view().idempotent_replay);
            assert_eq!(replay.view().commit_seq, seq);
        }
        assert!(
            db.ingest(
                "tenant",
                "native-after-switch",
                crate::engine::tests::input()
            )
            .unwrap()
            .idempotent_replay
        );
    }
}
