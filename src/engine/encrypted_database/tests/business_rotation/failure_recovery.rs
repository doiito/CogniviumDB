//! Explicit inspection of the actual retained failure's isolated working copy.
use super::*;
use std::sync::atomic::Ordering;

#[test]
#[ignore = "requires the explicitly sealed business provider failure working copy"]
fn retained_business_provider_failure_copy_authenticates_and_replays_only_existing_independent_commit()
 {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let owned = std::env::current_dir()
        .unwrap()
        .join("target/verification/adr-0723/lease-consumers-l2-r1/business-provider-failure-input-r1/working-root")
        .canonicalize()
        .unwrap();
    let selected = std::path::PathBuf::from(
        std::env::var_os("COGNIVIUM_BUSINESS_FAILURE_ROOT").expect("sealed diagnostic copy"),
    )
    .canonicalize()
    .unwrap();
    assert_eq!(
        selected, owned,
        "only the sealed working copy may be opened"
    );
    let mut previous = None;
    for round in 1..=2 {
        let provider = Arc::new(RotationProvider::default());
        let db = EncryptedDatabase::open(
            config(&selected),
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap(),
        )
        .unwrap();
        let metrics = db.metrics().unwrap();
        let head = metrics.state_head;
        assert!(head > 0 && metrics.ready);
        assert_eq!((metrics.wal_head, metrics.storage_head), (head, head));
        assert!(!metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
        let independent = db
            .runtime
            .test_recovered_ingest_commit("tenant-independent", "advance")
            .unwrap();
        if let Some(seq) = independent {
            assert!((1..=head).contains(&seq));
            let calls = (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            );
            let response = db
                .ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                )
                .unwrap();
            assert!(response.idempotent_replay);
            assert_eq!(response.commit_seq, seq);
            assert_eq!(db.commit_seq().unwrap(), head);
            assert_eq!(
                (
                    provider.generates.load(Ordering::SeqCst),
                    provider.decrypts.load(Ordering::SeqCst)
                ),
                calls
            );
        }
        let observation = (head, independent);
        eprintln!(
            "retained-business-auth round={round} head={head} cached_independent={independent:?}"
        );
        if let Some(expected) = previous {
            assert_eq!(
                observation, expected,
                "authenticated recovery must be stable"
            );
        }
        previous = Some(observation);
        drop(db);
    }
}
