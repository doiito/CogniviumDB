use super::*;

const NAME: &str = "claim-fulltext";

fn activate(db: &Database, tag: &str, expected: Option<u64>) -> u64 {
    let built = db
        .build_index_generation(
            "system",
            &format!("open-build-{tag}"),
            &IndexBuildRequest {
                index_id: NAME.into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    db.activate_index_generation(
        "system",
        NAME,
        &format!("open-activate-{tag}"),
        &IndexActivationRequest {
            generation: built.version,
            expected_active_generation: expected,
        },
    )
    .unwrap();
    built.version
}

#[test]
fn failed_opener_unpins_and_retry_regains_the_same_budget() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let generation = activate(&db, "retry", None);
    let used = db.metrics().unwrap().query_result_memory.used;
    let failed = db.frozen_claim_index_with("tenant-a", NAME, generation, || {
        Err(Error::Conflict("test I/O failure".into()))
    });
    assert!(matches!(failed, Err(Error::Conflict(_))));
    assert!(db.frozen_claim_indexes.lock().unwrap().is_empty());
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
    let lease = db.frozen_claim_index("tenant-a", NAME, generation).unwrap();
    assert_eq!(lease.generation(), generation);
    drop(lease);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
}

#[test]
fn concurrent_requests_share_one_open_and_keep_tenant_identity() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let generation = activate(&db, "shared", None);
    let opens = AtomicUsize::new(0);
    let barrier = std::sync::Barrier::new(4);
    let acquire = |tenant: &str| {
        barrier.wait();
        db.frozen_claim_index_with(tenant, NAME, generation, || {
            opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap()
    };
    std::thread::scope(|s| {
        let leases = ["a", "b", "c", "d"]
            .map(|name| s.spawn(move || acquire(name)))
            .map(|t| t.join().unwrap());
        for (lease, tenant) in leases.iter().zip(["a", "b", "c", "d"]) {
            assert_eq!(lease.tenant_id(), tenant);
            assert!(std::ptr::eq(lease.runtime(), leases[0].runtime()));
        }
        assert_eq!(opens.load(Ordering::SeqCst), 1);
    });
    assert!(db.frozen_claim_indexes.lock().unwrap().is_empty());
}

#[test]
fn opening_does_not_block_commits_or_let_reclaim_pass_a_pending_reader() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let first = activate(&db, "old", None);
    let reclaim = |tag| {
        db.reclaim_index_generations(
            "system",
            NAME,
            tag,
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 256,
                quarantine_grace_seconds: 3600,
            },
        )
        .unwrap()
    };
    let lease = db
        .frozen_claim_index_with("tenant-a", NAME, first, || {
            assert!(
                db.commit_lock.try_lock().is_ok(),
                "artifact open holds the commit lock"
            );
            assert!(db.state.try_write().is_ok(), "artifact open holds State");
            assert!(
                db.frozen_claim_indexes.try_lock().is_ok(),
                "artifact open holds the registry"
            );
            activate(&db, "new", Some(first));
            let during = reclaim("during-open");
            assert!(during.leased_generations.contains(&first));
            assert!(!during.reclaimed_generations.contains(&first));
            Ok(())
        })
        .unwrap();
    assert_eq!(lease.generation(), first);
    assert_eq!(lease.snapshot_seq(), 0);
    drop(lease);
    assert!(reclaim("after-open").reclaimed_generations.contains(&first));
}
