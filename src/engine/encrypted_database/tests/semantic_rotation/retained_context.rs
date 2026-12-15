//! Diagnose an ambiguous HTTP retry by authenticating a copy of the failed database.
use super::*;
use std::sync::atomic::Ordering;

#[test]
#[ignore = "requires a checked working copy of the retained split-deadline retry failure"]
fn authenticate_and_retry_original_context_after_503() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target/verification/adr-0774/split-retry-recovery/working-root");
    assert!(root.is_dir());
    let mut original_trace = None;
    for round in 1..=2 {
        let provider = Arc::new(RotationProvider::default());
        let db = EncryptedDatabase::open(
            config(&root),
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap(),
        )
        .unwrap();
        let head = db.commit_seq().unwrap();
        assert!(head == 1 || head == 2);
        assert_head(&db, head);
        if round == 2 {
            assert_eq!(head, 2);
        }
        // The seed occupies commit 1. If the original retry reached commit 2,
        // this call must replay its receipt without accessing the provider.
        provider.forbidden.store(head == 2, Ordering::SeqCst);
        let mut request = context();
        request.deadline_ms = 3000;
        let result = db.register_context("tenant-a", "split", &request).unwrap();
        assert_eq!(result.idempotent_replay, head == 2);
        assert_eq!(result.commit_seq, 2);
        assert_head(&db, 2);
        eprintln!(
            "split-retry-recovery round={round} recovered_head={head} replay={} final_head=2",
            result.idempotent_replay
        );
        if let Some(trace) = original_trace.as_ref() {
            assert_eq!(&result.trace_id, trace);
        }
        original_trace = Some(result.trace_id);
    }
}
