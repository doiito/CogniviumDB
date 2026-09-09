//! Separate pre-receipt allocation work from reserved root installation.
use super::*;
use cognivium_storage_api::Mutation;
use cognivium_types::ResourceId;
use serde_json::{Value, json};
use std::fs::OpenOptions;
use std::io::Write;
use std::process::Command;
use std::time::Instant;

fn command(program: &str, args: &[&str]) -> String {
    let result = Command::new(program).args(args).output().unwrap();
    assert!(result.status.success());
    String::from_utf8(result.stdout).unwrap().trim().to_owned()
}

fn samples(values: &[u64]) -> Value {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    json!({"samples_ns":values,"p50_ns":sorted[sorted.len()/2],"p95_ns":sorted[(sorted.len()*95).div_ceil(100)-1],"max_ns":sorted[sorted.len()-1]})
}

fn mutation(ordinal: usize, value: u8, bytes: usize) -> Mutation {
    Mutation {
        resource_id: ResourceId::parse(format!("r-{ordinal:06}")).unwrap(),
        type_url: "bench".into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: vec![value; bytes],
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_ADMISSION_BENCH_REPORT on persistent storage"]
fn prepared_publication_cost() {
    let path = PathBuf::from(std::env::var("COGNIVIUM_ADMISSION_BENCH_REPORT").unwrap());
    let root = path.parent().unwrap().canonicalize().unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let mount = command(
        "findmnt",
        &[
            "-T",
            root.to_str().unwrap(),
            "-n",
            "-o",
            "SOURCE,FSTYPE,TARGET",
        ],
    );
    assert!(!mount.contains("tmpfs") && !mount.contains("ramfs"));
    let mut report = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let mut cases = Vec::new();
    for count in [1000, 10000] {
        for bytes in [128, 4096] {
            let dir = tempfile::tempdir_in(&root).unwrap();
            let storage = LocalStorage::open(dir.path()).unwrap();
            let initial = MutationBatch {
                mutations: (0..count).map(|id| mutation(id, 1, bytes)).collect(),
            };
            storage
                .publish(
                    storage.prepare(&initial).unwrap(),
                    CommitReceipt {
                        commit_seq: CommitSeq(1),
                        durable_lsn: 1,
                    },
                )
                .unwrap();
            drop(initial);
            let pin = storage.snapshot(CommitSeq(1)).unwrap();
            let mut prepare_ns = Vec::new();
            let mut publish_ns = Vec::new();
            let mut cancel_ns = Vec::new();
            for sample in 0..30 {
                let batch = MutationBatch {
                    mutations: vec![mutation(sample, sample as u8 + 2, bytes)],
                };
                let before = storage.delta_budget.usage().used;
                let cancelled = storage.prepare(&batch).unwrap();
                let start = Instant::now();
                drop(cancelled);
                cancel_ns.push(start.elapsed().as_nanos() as u64);
                assert_eq!(storage.delta_budget.usage().used, before);
                let start = Instant::now();
                let write = storage.prepare(&batch).unwrap();
                prepare_ns.push(start.elapsed().as_nanos() as u64);
                assert_eq!(storage.head().unwrap(), CommitSeq(sample as u64 + 1));
                let reserved_peak = storage.delta_budget.usage().peak;
                let receipt = CommitReceipt {
                    commit_seq: write.commit_seq(),
                    durable_lsn: sample as u64 + 2,
                };
                let start = Instant::now();
                storage.publish(write, receipt).unwrap();
                publish_ns.push(start.elapsed().as_nanos() as u64);
                assert_eq!(storage.delta_budget.usage().peak, reserved_peak);
                assert_eq!(
                    pin.get(&batch.mutations[0].resource_id).unwrap(),
                    Some(vec![1; bytes])
                );
                assert_eq!(
                    storage
                        .snapshot(receipt.commit_seq)
                        .unwrap()
                        .get(&batch.mutations[0].resource_id)
                        .unwrap(),
                    Some(batch.mutations[0].payload.clone())
                );
            }
            let rows = storage
                .snapshot(CommitSeq(31))
                .unwrap()
                .scan_type("bench")
                .unwrap();
            assert_eq!(rows.len(), count);
            for (id, (key, payload)) in rows.iter().enumerate() {
                assert_eq!(key.as_str(), format!("r-{id:06}"));
                assert_eq!(
                    *payload,
                    vec![if id < 30 { id as u8 + 2 } else { 1 }; bytes]
                );
            }
            let metrics = storage.maintenance_snapshot().unwrap();
            assert_eq!(metrics.freezes_total, 0);
            assert_eq!(metrics.memtable_rows, count + 30);
            assert!(!metrics.prepared_write_pending);
            cases.push(json!({"initial_rows":count,"payload_bytes":bytes,"samples":30,
                "prepare":samples(&prepare_ns),"publish":samples(&publish_ns),"cancel":samples(&cancel_ns),
                "retained_used":metrics.memtable_retained_bytes,"retained_peak":metrics.memtable_retained_peak_bytes,
                "limit":metrics.memtable_retained_limit_bytes,"freezes":metrics.freezes_total}));
        }
    }
    let output = json!({"schema":1,"architecture":std::env::consts::ARCH,"timestamp":command("date", &["-u","+%FT%TZ"]),
        "compiler":command("rustc", &["-Vv"]),"cpu":command("lscpu", &[]),"mount":mount,
        "scope":"CPU path separation, one warmed process per case; no WAL/fsync or automatic maintenance in timing. Persistent directory open/close excluded. One old snapshot pinned. All current/historical/full-scan results checked outside timing. No HDD or HTTP SLA claim.","cases":cases});
    serde_json::to_writer_pretty(&mut report, &output).unwrap();
    report.write_all(b"\n").unwrap();
    report.sync_all().unwrap();
}
