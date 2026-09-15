use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, write_report,
};
use cognivium_types::CommitSeq;
use serde_json::{Value, json};

use super::*;

const RELATIONS: usize = 128;
const SAMPLES: usize = 30;

#[test]
#[ignore = "requires a new COGNIVIUM_CONTRADICTION_HDD_ROOT and persistent report path"]
fn endpoint_directory_vs_full_relation_scan_on_persistent_media() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_CONTRADICTION_HDD_ROOT")
            .expect("persistent contradiction benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let (report, mut environment) = report_from_env("COGNIVIUM_CONTRADICTION_HDD_REPORT").unwrap();
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    environment["cache_state"] =
        json!("alternating warm queries after checkpoint and reopen; no host cache eviction");
    let directory = tempfile::Builder::new()
        .prefix("contradiction-hdd-")
        .tempdir_in(&root)
        .unwrap();
    let (database, target_claim, expected_relation) = fixture(directory.path());
    database.checkpoint().unwrap();
    drop(database);
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expected = vec![expected_relation];

    assert_eq!(full_scan(&database, &target_claim), expected);
    let warm = endpoint_query(&database, &target_claim);
    assert_eq!(warm.0, expected);
    assert_eq!(warm.1.relations.len(), 1);

    let mut full_wall = Vec::with_capacity(SAMPLES);
    let mut endpoint_wall = Vec::with_capacity(SAMPLES);
    let mut full_cpu = Vec::with_capacity(SAMPLES);
    let mut endpoint_cpu = Vec::with_capacity(SAMPLES);
    let mut full_io = Vec::with_capacity(SAMPLES);
    let mut endpoint_io = Vec::with_capacity(SAMPLES);
    let mut endpoint_receipts = Vec::with_capacity(SAMPLES);
    for sample in 0..SAMPLES {
        let (full, endpoint) = if sample % 2 == 0 {
            (
                measure_full(&database, &target_claim, &expected),
                measure_endpoint(&database, &target_claim, &expected),
            )
        } else {
            let endpoint = measure_endpoint(&database, &target_claim, &expected);
            let full = measure_full(&database, &target_claim, &expected);
            (full, endpoint)
        };
        full_wall.push(full.wall_ns);
        endpoint_wall.push(endpoint.wall_ns);
        full_cpu.push(full.cpu_ns);
        endpoint_cpu.push(endpoint.cpu_ns);
        full_io.push(full.io);
        endpoint_io.push(endpoint.io);
        endpoint_receipts.push(endpoint.receipt.unwrap());
    }
    let cpu_relative = full_cpu
        .iter()
        .all(|value| *value > 0)
        .then(|| paired_change_ci95(&full_cpu, &endpoint_cpu));

    write_report(
        report,
        &json!({
            "schema":"cognivium.contradiction-endpoint-hdd.v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":!command("git", &["status", "--porcelain"]).unwrap().is_empty(),
            "environment":environment,
            "relations":RELATIONS,
            "target_degree":1,
            "samples_per_strategy":SAMPLES,
            "alternating_order":true,
            "oracle":"both strategies return the same canonical relation ID on every sample",
            "full_domain_scan":{
                "rows_decoded_per_query":RELATIONS,
                "wall":distribution(&full_wall),
                "thread_execution":distribution(&full_cpu),
                "process_io_deltas":full_io,
            },
            "endpoint_range_plus_batch_point":{
                "maximum_endpoint_rows":16,
                "maximum_materialized_bytes":1024 * 1024,
                "deadline_ms":5_000,
                "wall":distribution(&endpoint_wall),
                "thread_execution":distribution(&endpoint_cpu),
                "process_io_deltas":endpoint_io,
                "storage_read_receipts":endpoint_receipts,
            },
            "endpoint_relative_to_full_scan":{
                "wall_ci95":paired_change_ci95(&full_wall, &endpoint_wall),
                "thread_execution_ci95":cpu_relative,
                "thread_execution_note":"null when schedstat resolution reports any zero-duration baseline sample",
            },
            "limitations":[
                "shared host and warm page cache; process counters are not device service time",
                "device identification determines whether this is physical or virtual HDD evidence",
                "no cache eviction, foreground interference, queue-depth sweep, soak or native ARM64 timing",
                "128 small relations do not certify an over-memory production data set"
            ]
        }),
    )
    .unwrap();
}

#[derive(Debug)]
struct Measurement {
    wall_ns: u64,
    cpu_ns: u64,
    io: Value,
    receipt: Option<cognivium_storage_api::StorageReadReceipt>,
}

fn measure_full(database: &Database, target: &str, expected: &[String]) -> Measurement {
    let io_before = process_io_counters();
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let result = black_box(full_scan(database, target));
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    assert_eq!(result, expected);
    Measurement {
        wall_ns,
        cpu_ns: cpu.execution_ns,
        io: io_delta(io_before, process_io_counters()),
        receipt: None,
    }
}

fn measure_endpoint(database: &Database, target: &str, expected: &[String]) -> Measurement {
    let io_before = process_io_counters();
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let (result, page) = black_box(endpoint_query(database, target));
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    assert_eq!(result, expected);
    Measurement {
        wall_ns,
        cpu_ns: cpu.execution_ns,
        io: io_delta(io_before, process_io_counters()),
        receipt: Some(page.read),
    }
}

fn full_scan(database: &Database, target: &str) -> Vec<String> {
    let head = database.metrics().unwrap().commit_seq;
    let reader = database.storage.snapshot(CommitSeq(head)).unwrap();
    let mut ids = Vec::new();
    let mut visited = 0_usize;
    reader
        .scan_type_batches(format::RELATION_TYPE_URL, 32, &mut |rows| {
            for row in rows {
                visited += 1;
                let relation = format::decode_relation_row(row).unwrap();
                if relation.left_claim_id == target || relation.right_claim_id == target {
                    ids.push(relation.id);
                }
            }
            Ok(true)
        })
        .unwrap();
    assert_eq!(visited, RELATIONS);
    ids.sort();
    ids
}

fn endpoint_query(database: &Database, target: &str) -> (Vec<String>, ContradictionPage) {
    let page = database
        .contradictions_for_claim(
            "benchmark",
            &ContradictionPageRequest {
                claim_id: target.into(),
                snapshot_seq: None,
                include_resolved: false,
                after: None,
                max_rows: 16,
                max_materialized_bytes: 1024 * 1024,
                deadline_ms: 5_000,
            },
        )
        .unwrap();
    let mut ids = page
        .relations
        .iter()
        .map(|relation| relation.id.clone())
        .collect::<Vec<_>>();
    ids.sort();
    (ids, page)
}

fn fixture(path: &Path) -> (Database, String, String) {
    let database = Database::open(DatabaseConfig::new(path)).unwrap();
    let mut target = None;
    let mut relation = None;
    for ordinal in 0..RELATIONS {
        let subject = format!("entity:{ordinal}");
        let left = create_claim(&database, ordinal, 0, &subject, "online");
        let right = create_claim(&database, ordinal, 1, &subject, "offline");
        let left_evidence = evidence_id(&database, &left.claim_id);
        let right_evidence = evidence_id(&database, &right.claim_id);
        let opened = database
            .open_contradiction(
                "benchmark",
                &format!("open-{ordinal}"),
                &OpenContradictionRequest {
                    claims: [left.clone(), right.clone()],
                    evidence_links: vec![
                        ContradictionEvidenceLink {
                            claim_id: left.claim_id.clone(),
                            evidence_id: left_evidence.clone(),
                            polarity: ContradictionEvidencePolarity::Support,
                        },
                        ContradictionEvidenceLink {
                            claim_id: left.claim_id.clone(),
                            evidence_id: right_evidence.clone(),
                            polarity: ContradictionEvidencePolarity::Refute,
                        },
                        ContradictionEvidenceLink {
                            claim_id: right.claim_id.clone(),
                            evidence_id: right_evidence,
                            polarity: ContradictionEvidencePolarity::Support,
                        },
                    ],
                    expected_relation_system_from: None,
                    actor: "benchmark".into(),
                    reason_code: "VALUE_CONFLICT".into(),
                    reason: "benchmark sources disagree".into(),
                },
            )
            .unwrap();
        if ordinal == 0 {
            target = Some(left.claim_id);
            relation = Some(opened.resource_id);
        }
    }
    (database, target.unwrap(), relation.unwrap())
}

fn create_claim(
    database: &Database,
    ordinal: usize,
    side: usize,
    subject: &str,
    value: &str,
) -> ContradictionClaimRef {
    let response = database
        .ingest(
            "benchmark",
            &format!("claim-{ordinal}-{side}"),
            ObservationInput {
                subject: subject.into(),
                predicate: "state".into(),
                object: TypedValue::String(value.into()),
                valid_from: 0,
                valid_to: None,
                confidence: 0.99,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: format!("urn:contradiction-bench:{ordinal}:{side}"),
                    content_hash: format!("sha256:contradiction-bench-{ordinal}-{side}"),
                    locator: "line:1".into(),
                    trust: 0.99,
                },
                text: format!("contradiction benchmark {ordinal} {side}"),
                embedding: vec![1.0, 0.0],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
    ContradictionClaimRef {
        claim_id: response.claim_ids[0].clone(),
        expected_system_from: response.commit_seq,
    }
}

fn evidence_id(database: &Database, claim_id: &str) -> String {
    database.state.read().unwrap().knowledge.claims[claim_id].evidence_ids[0].clone()
}

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
}

fn io_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    before.zip(after).map_or(Value::Null, |(before, after)| {
        json!({
            "read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        })
    })
}
