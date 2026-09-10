//! Full Engine backup costs for a declared resource-history workload.
use cognivium_backup_local::{BackupLimits, verify};
use cognivium_storage_columnar::PayloadCompression;
use cognivium_testkit::benchmark::{
    command, distribution, process_io_counters, report_from_env, write_report,
};
use cogniviumdb::{Database, DatabaseConfig, model::ResourceWriteRequest};
use serde_json::json;
use std::time::Instant;

#[test]
#[ignore = "requires COGNIVIUM_BACKUP_ENGINE_REPORT on persistent media; 30 full Engine backups per policy"]
fn backup_engine_snapshot_publication_and_verified_restore_cost() {
    let (report, mut environment) = report_from_env("COGNIVIUM_BACKUP_ENGINE_REPORT").unwrap();
    environment["cache_state"] = json!("warm OS cache; no eviction or device isolation");
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let report_path =
        std::path::PathBuf::from(std::env::var("COGNIVIUM_BACKUP_ENGINE_REPORT").unwrap());
    let root = tempfile::tempdir_in(report_path.parent().unwrap()).unwrap();
    let mut cases = Vec::new();
    for adaptive in [false, true] {
        let mut config = DatabaseConfig::new(root.path().join(format!("source-{adaptive}")));
        config.wal.segment_bytes = 64 * 1024;
        config.storage.columnar.payload_compression = if adaptive {
            PayloadCompression::AdaptiveZstdLevel1
        } else {
            PayloadCompression::Raw
        };
        let db = Database::open(config).unwrap();
        for ordinal in 0..128 {
            let request: ResourceWriteRequest = serde_json::from_value(json!({"id":format!("resource-{ordinal}"),
                "payload":{"kind":"resource","iri":format!("urn:resource-{ordinal}"),"scope":"backup-benchmark"},
                "attributes":{"data":"x".repeat(4096),"ordinal":ordinal}})).unwrap();
            db.upsert_resource("tenant", &format!("key-{ordinal}"), &request)
                .unwrap();
        }
        db.checkpoint().unwrap();
        let update: ResourceWriteRequest =
            serde_json::from_value(json!({"id":"resource-0", "expected_version":1,
            "payload":{"kind":"resource","iri":"urn:resource-0","scope":"backup-benchmark"},
            "attributes":{"tail":true,"data":"y".repeat(4096)}}))
            .unwrap();
        db.upsert_resource("tenant", "tail-key", &update).unwrap();
        let expected: Vec<_> = (0..128)
            .map(|ordinal| {
                serde_json::to_value(
                    db.resource("tenant", &format!("resource-{ordinal}"), None)
                        .unwrap(),
                )
                .unwrap()
            })
            .collect();
        let history =
            serde_json::to_value(db.resource("tenant", "resource-0", Some(128)).unwrap()).unwrap();
        let mut samples = Vec::new();
        let mut verify_samples = Vec::new();
        let mut restore_samples = Vec::new();
        let mut io_samples = Vec::new();
        let mut file_counts = Vec::new();
        let mut backup_bytes = Vec::new();
        for sample in 0..30 {
            let output = root.path().join(format!("backup-{adaptive}-{sample}"));
            let before = process_io_counters();
            let start = Instant::now();
            let manifest = db.backup(&output).unwrap();
            samples.push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            io_samples.push(before.zip(process_io_counters()).map(|(a,b)| json!({
                "storage_bytes":[b.storage_bytes[0].saturating_sub(a.storage_bytes[0]),b.storage_bytes[1].saturating_sub(a.storage_bytes[1])],
                "read_write_calls":[b.read_write_calls[0].saturating_sub(a.read_write_calls[0]),b.read_write_calls[1].saturating_sub(a.read_write_calls[1])]
            })));
            assert_eq!(manifest.commit_seq, 129);
            file_counts.push(manifest.files.len());
            backup_bytes.push(manifest.files.values().map(|file| file.bytes).sum::<u64>());
            let start = Instant::now();
            assert_eq!(
                verify(&output, &BackupLimits::default())
                    .unwrap()
                    .commit_seq,
                129
            );
            verify_samples.push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            let start = Instant::now();
            let restored = Database::open(DatabaseConfig::new(&output)).unwrap();
            assert_eq!(restored.verify().unwrap().commit_seq, 129);
            restore_samples.push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            for (ordinal, expected) in expected.iter().enumerate() {
                assert_eq!(
                    serde_json::to_value(
                        restored
                            .resource("tenant", &format!("resource-{ordinal}"), None)
                            .unwrap()
                    )
                    .unwrap(),
                    *expected
                );
            }
            assert_eq!(
                serde_json::to_value(
                    restored
                        .resource("tenant", "resource-0", Some(128))
                        .unwrap()
                )
                .unwrap(),
                history
            );
            assert!(
                restored
                    .upsert_resource("tenant", "tail-key", &update)
                    .unwrap()
                    .idempotent_replay
            );
        }
        cases.push(json!({"adaptive":adaptive,"resources":128,"versions":129,"payload_bytes":4096,
            "checkpoint_head":128,"snapshot":129,"file_counts":file_counts,"backup_bytes":backup_bytes,
            "backup_call":distribution(&samples),"backup_call_io":io_samples,
            "file_integrity":distribution(&verify_samples),"restore_open_and_wal_verify":distribution(&restore_samples)}));
    }
    write_report(report, &json!({"schema":"cognivium.backup-engine-cost.v1","source_commit":source_commit,"source_dirty":source_dirty,
        "environment":environment,"cases":cases,
        "scope":"Full Engine backup with 128 resource rows, one checkpoint and one uncheckpointed update; no populated FTS/ANN/graph artifacts. Backup call includes source proof, copy/readback, target WAL validation and all publication barriers; under no concurrent writers it bounds commit-lock occupancy, not measured contention or foreground P99. Restore is local warm open+WAL verify, not remote RTO or media-loss recovery. All current resources, historical version and original idempotency verified outside timing."})).unwrap();
}
