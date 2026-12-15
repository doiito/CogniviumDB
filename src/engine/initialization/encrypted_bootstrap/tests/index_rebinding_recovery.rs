//! Authenticate the independent writer and finish the interrupted active-index migration.
use super::*;
use crate::engine::{DatabaseRuntime, EncryptedDatabase};
use std::path::Path;

fn open_for_index_maintenance(root: &Path) -> EncryptedDatabase {
    let mut config = reopen_config(root);
    config.index_reencryption.enabled = true;
    config.index_reencryption.catalog_scan_candidates = 1;
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(BridgeProvider::default()))
        .unwrap();
    EncryptedDatabase::open(config, resources).unwrap()
}

fn assert_heads(db: &EncryptedDatabase, head: u64) {
    let state = db.metrics().unwrap();
    assert!(state.ready);
    assert_eq!(
        (state.wal_head, state.storage_head, state.state_head),
        (head, head, head)
    );
}

fn replay_independent(db: &EncryptedDatabase) -> crate::model::IngestResponse {
    let receipt = db
        .ingest(
            "tenant-independent",
            "advance-rebind-parent",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert_eq!(receipt.commit_seq, 5);
    assert!(receipt.idempotent_replay);
    receipt
}

fn verify_recovery(root: &Path) {
    let db = open_for_index_maintenance(root);
    assert_heads(&db, 5);
    let receipt = replay_independent(&db);
    assert_heads(&db, 5);
    let active = db
        .active_index_generation("system", "claim-fulltext")
        .unwrap()
        .unwrap();
    assert_eq!(active.generation, 2);
    assert_eq!(
        db.key_dependency_snapshot()
            .unwrap()
            .index_historical_generations,
        1
    );

    let mut migrations = 0;
    for _ in 0..16 {
        let step = db.run_background_maintenance().unwrap().unwrap();
        if step.index_migrated {
            assert!(step.index_active_handle_replaced);
            migrations += 1;
        }
        assert_heads(&db, 5 + migrations);
        if step.index_retirement_ready == Some(true) {
            break;
        }
    }
    assert_eq!(migrations, 1);
    let ready = db.run_background_maintenance().unwrap().unwrap();
    assert_eq!(ready.index_retirement_ready, Some(true));
    assert!(!ready.index_migrated);
    assert_heads(&db, 6);
    drop(db);

    let reopened = open_for_index_maintenance(root);
    assert_heads(&reopened, 6);
    assert_eq!(
        reopened
            .active_index_generation("system", "claim-fulltext")
            .unwrap()
            .unwrap(),
        active
    );
    assert_eq!(
        reopened
            .key_dependency_snapshot()
            .unwrap()
            .index_historical_generations,
        0
    );
    let replay = replay_independent(&reopened);
    assert_eq!(receipt.trace_id, replay.trace_id);
    assert_eq!(receipt.claim_ids, replay.claim_ids);
    assert_heads(&reopened, 6);
}

#[test]
fn recovered_writer_receipt_survives_active_index_key_migration() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let fixture = Kind::Active.fixture();
    let receipt = fixture
        .runtime
        .ingest(
            "tenant-independent",
            "advance-rebind-parent",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert_eq!(receipt.commit_seq, 5);
    assert!(!receipt.idempotent_replay);
    let directory = fixture.directory;
    drop(fixture.runtime);
    verify_recovery(directory.path());
}

#[test]
#[ignore = "requires a manifest-verified working copy of the retained rebind timeout"]
fn authenticate_and_finish_retained_active_rebind() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target/verification/adr-0778/active-rebind-recovery/working-root");
    assert!(root.is_dir());
    verify_recovery(&root);
}
