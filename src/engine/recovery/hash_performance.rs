use super::*;
use cognivium_common::stream_io::DigestWriter;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;
use std::{
    hint::black_box,
    io::{BufWriter, Write},
};

fn digest(record: &DurableRecord, capacity: usize) -> ([u8; 32], u64) {
    let mut sink = DigestWriter::default();
    if capacity == 0 {
        serde_json::to_writer(&mut sink, record).unwrap();
    } else {
        let mut writer = BufWriter::with_capacity(capacity, &mut sink);
        serde_json::to_writer(&mut writer, record).unwrap();
        writer.flush().unwrap();
    }
    sink.finish()
}

#[test]
#[ignore = "requires COGNIVIUM_RECOVERY_HASH_REPORT; CPU-only 30-pair serialization buffer experiment"]
fn recovery_canonical_hash_buffer_cost() {
    let (report, environment) = report_from_env("COGNIVIUM_RECOVERY_HASH_REPORT").unwrap();
    let commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let request: ResourceWriteRequest = serde_json::from_value(json!({"id":"hash-probe",
        "payload":{"kind":"resource","iri":"urn:hash-probe","scope":"recovery-hash-bench"},
        "attributes":{"data":"x".repeat(4096)}}))
    .unwrap();
    db.upsert_resource("t", "key", &request).unwrap();
    drop(db);
    let record = wal::verify_database(directory.path()).unwrap().remove(0);
    let canonical = serde_json::to_vec(&record).unwrap();
    let expected = digest(&record, 0);
    assert_eq!(
        Digest::blake3(&canonical).value,
        expected
            .0
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    assert_eq!(expected.1, canonical.len() as u64);
    let iterations = 256;
    let mut cases = Vec::new();
    for capacity in [4096, 8192, 65536] {
        for _ in 0..10 {
            assert_eq!(digest(&record, capacity), expected);
        }
        let mut old = Vec::new();
        let mut new = Vec::new();
        for round in 0..30 {
            for buffered in if round % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let start = Instant::now();
                for _ in 0..iterations {
                    assert_eq!(
                        black_box(digest(
                            black_box(&record),
                            if buffered { capacity } else { 0 }
                        )),
                        expected
                    );
                }
                let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
                if buffered {
                    new.push(ns);
                } else {
                    old.push(ns);
                }
            }
        }
        cases.push(json!({"buffer_capacity":capacity,"iterations_per_sample":iterations,
            "direct":distribution(&old),"buffered":distribution(&new),"paired_change_ci95":paired_change_ci95(&old,&new)}));
    }
    write_report(report, &json!({"format_version":1,"source_commit":commit,"source_dirty":dirty,"environment":environment,
        "scope":"CPU-resident DurableRecord serialization and BLAKE3, per-call allocation included; no HDD/full-recovery latency claim", "canonical_bytes":canonical.len(),"cases":cases})).unwrap();
}
