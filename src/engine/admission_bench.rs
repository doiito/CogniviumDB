//! Opt-in, default-feature admission and recovery I/O component costs.
use super::*;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_storage_bytes, report_from_env, write_report,
};
use serde_json::json;

fn nanos(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap()
}

#[test]
#[ignore = "requires new COGNIVIUM_RECOVERY_BENCH_REPORT on persistent storage; run without fault-injection"]
fn publication_recovery_cost() {
    let report_path = PathBuf::from(std::env::var("COGNIVIUM_RECOVERY_BENCH_REPORT").unwrap());
    let (report, mut environment) = report_from_env("COGNIVIUM_RECOVERY_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "warm OS cache, fresh decoded cache on each open; no cache eviction; not verified physical HDD"
    );
    let parent = report_path.parent().unwrap().canonicalize().unwrap();
    let directory = tempfile::tempdir_in(&parent).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    const ITERATIONS: usize = 1_000_000;
    let mut baseline = Vec::new();
    let mut admitted = Vec::new();
    for sample in 0..30 {
        let mut pair = [0; 2];
        for arm in if sample % 2 == 0 { [0, 1] } else { [1, 0] } {
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                let guard = if arm == 0 {
                    db.commit_lock.lock().unwrap()
                } else {
                    db.lock_commit().unwrap()
                };
                std::hint::black_box(&guard);
                drop(guard);
            }
            pair[arm] = nanos(start);
        }
        baseline.push(pair[0]);
        admitted.push(pair[1]);
    }
    drop(db);
    let mut cases = Vec::new();
    for rows in [0, 1024] {
        let fixture = tempfile::tempdir_in(&parent).unwrap();
        let storage = LocalStorage::open(fixture.path()).unwrap();
        if rows > 0 {
            let batch = MutationBatch {
                mutations: (0..rows)
                    .map(|id| Mutation {
                        resource_id: ResourceId::parse(format!("r-{id:06}")).unwrap(),
                        type_url: "benchmark".into(),
                        schema_version: 1,
                        operation: MutationOperation::Put,
                        payload: vec![id as u8; 4096],
                    })
                    .collect(),
            };
            storage
                .publish(
                    storage.prepare(&batch).unwrap(),
                    cognivium_storage_api::CommitReceipt {
                        commit_seq: CommitSeq(1),
                        durable_lsn: 1,
                    },
                )
                .unwrap();
            storage.checkpoint(CommitSeq(1)).unwrap();
        } else {
            storage.checkpoint(CommitSeq(0)).unwrap();
        }
        drop(storage);
        let mut open = Vec::new();
        let mut seal = Vec::new();
        let before = process_storage_bytes();
        for sample in 0..30 {
            for arm in if sample % 2 == 0 { [0, 1] } else { [1, 0] } {
                let start = Instant::now();
                if arm == 0 {
                    let reopened = LocalStorage::open(fixture.path()).unwrap();
                    open.push(nanos(start));
                    assert_eq!(reopened.head().unwrap(), CommitSeq(u64::from(rows > 0)));
                    assert!(reopened.is_write_healthy());
                    if rows > 0 {
                        assert_eq!(
                            reopened
                                .snapshot(CommitSeq(1))
                                .unwrap()
                                .get(&ResourceId::parse("r-000511").unwrap())
                                .unwrap(),
                            Some(vec![255; 4096])
                        );
                    }
                    drop(reopened);
                } else {
                    // Cost of the two explicit recovery-barrier syscalls, including opens/closes.
                    fs::File::open(fixture.path().join("base/MANIFEST.json"))
                        .unwrap()
                        .sync_all()
                        .unwrap();
                    fs::File::open(fixture.path().join("base"))
                        .unwrap()
                        .sync_all()
                        .unwrap();
                    seal.push(nanos(start));
                }
            }
        }
        cases.push(json!({"rows":rows, "payload_bytes":4096, "compression":"raw", "filter":"off",
            "full_open":distribution(&open), "isolated_manifest_and_directory_sync":distribution(&seal),
            "io_before":before, "io_after":process_storage_bytes(),
            "scope":"full validated LocalStorage::open includes recovery barrier and startup reconciliation; fixture/oracle/drop excluded; isolated sync is not an incremental regression estimate"}));
    }
    write_report(report, &json!({
        "schema":1, "code_sha":command("git", &["rev-parse","HEAD"]).unwrap(), "environment":environment,
        "build":"cargo test --profile production --lib; default features; optimized test harness uses unwind, not the deployed abort binary",
        "admission":{"iterations_per_sample":ITERATIONS,"samples":30,"mutex_only":distribution(&baseline),
            "actual_commit_gate":distribution(&admitted),"paired_change_ci95":paired_change_ci95(&baseline,&admitted),
            "scope":"uncontended actual Engine gate vs prior mutex-only admission; CPU component, not end-to-end transaction throughput"},
        "recovery":cases
    })).unwrap();
}
