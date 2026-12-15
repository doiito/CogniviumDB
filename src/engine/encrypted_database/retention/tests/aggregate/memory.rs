//! Combined actual producer/root/transaction/cleanup and response ownership.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use std::sync::Mutex;

type Held = Arc<Mutex<Option<MemoryReservation>>>;

fn register_original(f: &Fixture) -> u64 {
    let receipt =
        f.db.register_retention_generation(
            "system",
            "aggregate-parent-register",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    receipt.view().commit_seq
}

fn build_original(
    db: &EncryptedDatabase,
) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
    db.build_retention_generation(
        "system",
        1,
        "aggregate-parent-build",
        &build(),
        &scope(),
        Deadline::unbounded(),
    )
}

fn fill_original(parent: &SharedMemoryBudget, held: &Held) {
    let reservation = parent.reserve(parent.available_bytes()).unwrap();
    assert!(reservation.bytes() > 0);
    assert!(held.lock().unwrap().replace(reservation).is_none());
    assert_eq!(parent.available_bytes(), 0);
}

fn release_response_and_pressure<T>(parent: &SharedMemoryBudget, held: &Held, response: T) {
    let pressure = held.lock().unwrap().as_ref().unwrap().bytes();
    assert_eq!(
        parent.usage().used,
        pressure + 1024,
        "only original response and pressure survive DB"
    );
    drop(response);
    assert_eq!(parent.usage().used, pressure);
    drop(held.lock().unwrap().take());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn actual_publication_pressure_uses_original_ancestor_and_prepaid_compensation() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = Fixture::new(false, participants, false);
        let head = register_original(&f);
        let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
        let held: Held = Arc::new(Mutex::new(None));
        let account = parent.clone();
        let block = held.clone();
        let failure =
            f.db.runtime
                .test_at_retention_publication(
                    move || fill_original(&account, &block),
                    || build_original(&f.db),
                )
                .unwrap_err();
        assert!(
            matches!(failure.error(), Error::Backpressure { .. }),
            "pre-WAL aggregate refusal: {failure:?}"
        );
        assert!(failure.progress().physical_observation.is_some());
        assert!(failure.progress().io.is_some());
        assert_eq!(f.db.commit_seq().unwrap(), head);
        f.db.ready().unwrap();
        let quarantine = f.config.data_dir.join("index-artifacts/quarantine");
        assert_eq!(
            std::fs::read_dir(quarantine).unwrap().count(),
            1,
            "prepaid compensation completed"
        );
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        drop(f.db);
        release_response_and_pressure(&parent, &held, failure);
        let db = EncryptedDatabase::open(config, runtime).unwrap();
        assert_eq!(db.commit_seq().unwrap(), head);
        let receipt = build_original(&db).unwrap();
        assert_eq!(receipt.view().commit_seq, head + 1);
        assert!(!receipt.view().idempotent_replay);
        db.ready().unwrap();
        eprintln!(
            "ENCRYPTED_RETENTION_AGGREGATE_MEMORY {}",
            serde_json::json!({"phase":"published-before-root","participants":participants,"final_head":head+1,"original_parent_refunded":true,"prepaid_compensation":true})
        );
    }
}

#[test]
fn actual_durable_ready_tail_needs_no_new_parent_admission_and_keeps_original_response_fee() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = Fixture::new(false, participants, false);
        let head = register_original(&f);
        let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
        let held: Held = Arc::new(Mutex::new(None));
        let account = parent.clone();
        let block = held.clone();
        let weak = Arc::downgrade(&f.db);
        let observation =
            f.db.runtime
                .test_retention_durable_scope(Arc::new(move |_| {
                    assert!(
                        weak.upgrade()
                            .unwrap()
                            .runtime
                            .test_retention_engine_available()
                    );
                    fill_original(&account, &block);
                }));
        let receipt = build_original(&f.db).unwrap();
        assert_eq!(receipt.view().commit_seq, head + 1);
        let logical = receipt.view().clone();
        f.db.ready().unwrap();
        drop(observation);
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        f.provider.deny_outputs.store(true, Ordering::SeqCst);
        drop(f.db);
        release_response_and_pressure(&parent, &held, receipt);
        let db = EncryptedDatabase::open(config, runtime).unwrap();
        let replay = build_original(&db).unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().commit_seq, logical.commit_seq);
        assert_eq!(replay.view().trace_id, logical.trace_id);
        assert_eq!(replay.view().generation, logical.generation);
        db.ready().unwrap();
        eprintln!(
            "ENCRYPTED_RETENTION_AGGREGATE_MEMORY {}",
            serde_json::json!({"phase":"durable-before-apply","participants":participants,"final_head":head+1,"trace_id":logical.trace_id,"original_parent_refunded":true,"prepaid_tail_completed":true})
        );
    }
}
