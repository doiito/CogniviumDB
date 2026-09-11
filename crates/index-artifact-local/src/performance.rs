//! Opt-in persistent-file measurements for governed artifact loading.
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, FormatVersion, IndexWatermark,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoContext};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
use serde_json::{Value, json};

use super::*;

const SAMPLES: usize = 30;
const LOAD_LIMIT: usize = 64 * 1024 * 1024;
const RESERVATION_ITERATIONS: usize = 4_096;

#[derive(Debug, Clone)]
struct FileOracle {
    bytes: usize,
    digest: Digest,
}

#[test]
#[ignore = "requires a new COGNIVIUM_ARTIFACT_LOAD_REPORT and persistent COGNIVIUM_ARTIFACT_LOAD_ROOT"]
fn persistent_governed_artifact_load_cost() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_ARTIFACT_LOAD_ROOT")
            .expect("persistent artifact benchmark root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_ARTIFACT_LOAD_REPORT").unwrap();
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
    environment["cache_state"] = json!(
        "alternating setup-free warm opens after durable publication; no cache eviction or physical-HDD certification"
    );
    let directory = tempfile::Builder::new()
        .prefix("artifact-load-")
        .tempdir_in(&root)
        .unwrap();
    let mut cases = Vec::new();
    for (ordinal, (name, file_count, payload_bytes)) in [
        ("one-small", 1usize, 64 * 1024usize),
        ("many-medium", 64, 8 * 1024 * 1024),
        ("maximum-files-near-limit", 4_096, 56 * 1024 * 1024),
    ]
    .into_iter()
    .enumerate()
    {
        cases.push(run_case(
            directory.path(),
            ordinal as u64 + 1,
            name,
            file_count,
            payload_bytes,
        ));
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-index-artifact-load-memory-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":!command("git", &["status", "--porcelain"]).unwrap().is_empty(),
            "environment":environment,
            "samples_per_case":SAMPLES,
            "load_memory_limit_bytes":LOAD_LIMIT,
            "alternating_reservation_ablation_order":true,
            "timed_scope":"production metadata validation, governed manifest/payload reads, digest verification, allocation and snapshot ownership; setup, publication and independent oracle checks excluded",
            "counter_scope":"software governor and Linux process counters; process physical bytes may be zero under warm cache and are not per-device requests",
            "invariants":"same immutable bytes and manifest digest; exactly one successful manifest and one successful snapshot admission per complete open; used returns to zero after every owner drop",
            "limitations":["shared virtual persistent disk is not certified physical HDD","no cache eviction, concurrent query/rebuild, power-cut or long-duration result","reservation-only ablation measures parent+child atomic ownership bookkeeping without allocation or I/O"],
            "cases":cases,
        }),
    )
    .unwrap();
}

fn run_case(
    root: &Path,
    generation: u64,
    name: &str,
    file_count: usize,
    payload_bytes: usize,
) -> Value {
    let case_root = root.join(name);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let parent = SharedMemoryBudget::new(2 * LOAD_LIMIT);
    let load_memory = ArtifactLoadMemory::new(parent.child(LOAD_LIMIT));
    let store =
        LocalArtifactStore::open_with_resources(&case_root, governor.clone(), load_memory.clone())
            .unwrap()
            .with_limits(LOAD_LIMIT as u64, LOAD_LIMIT as u64)
            .unwrap();
    let key = ArtifactKey {
        index_id: IndexId::parse("benchmark-artifact").unwrap(),
        generation: Generation(generation),
    };
    let (files, oracle) = make_files(file_count, payload_bytes);
    let manifest = store.publish(seed(key.clone()), files).unwrap();
    File::open(&case_root).unwrap().sync_all().unwrap();
    let manifest_bytes = usize::try_from(
        fs::metadata(store.generation_path(&key).unwrap().join(MANIFEST_FILE))
            .unwrap()
            .len(),
    )
    .unwrap();
    let charge = memory::snapshot_charge(
        manifest.body.total_bytes,
        manifest_bytes,
        manifest.body.files.len(),
    )
    .unwrap();
    assert!(charge <= LOAD_LIMIT);

    let mut latency = Vec::with_capacity(SAMPLES);
    let mut io = Vec::with_capacity(SAMPLES);
    for sample in 0..SAMPLES {
        let scope = IoContext::commit_recovery().enter().unwrap();
        let before_process = process_io_counters();
        let before_io = governor.snapshot().unwrap();
        let before_memory = load_memory.snapshot();
        let started = Instant::now();
        let snapshot = store.open(&key, &manifest.manifest_digest).unwrap();
        latency.push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
        let after_io = governor.snapshot().unwrap();
        let after_process = process_io_counters();
        let held_memory = load_memory.snapshot();
        assert_eq!(held_memory.memory.used, charge);
        assert_eq!(parent.usage().used, charge);
        assert_eq!(
            held_memory.manifest_admissions - before_memory.manifest_admissions,
            1
        );
        assert_eq!(
            held_memory.snapshot_admissions - before_memory.snapshot_admissions,
            1
        );
        assert_eq!(held_memory.rejections, before_memory.rejections);
        assert_snapshot(
            &snapshot.files,
            &oracle,
            sample == 0 || sample + 1 == SAMPLES,
        );
        drop(snapshot);
        drop(scope);
        assert_eq!(load_memory.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
        io.push(io_evidence(
            &before_io,
            &after_io,
            before_process,
            after_process,
        ));
    }
    let final_memory = load_memory.snapshot();
    assert_eq!(final_memory.manifest_admissions, SAMPLES as u64);
    assert_eq!(final_memory.snapshot_admissions, SAMPLES as u64);
    assert_eq!(final_memory.rejections, 0);
    let reservation = reservation_ablation(charge);
    json!({
        "name":name,
        "files":file_count,
        "payload_bytes":payload_bytes,
        "manifest_encoded_bytes":manifest_bytes,
        "snapshot_charge_bytes":charge,
        "charge_over_payload_bytes":charge-payload_bytes,
        "manifest_digest":manifest.manifest_digest,
        "complete_open_latency":distribution(&latency),
        "complete_open_io":io,
        "memory":{"final":final_memory.memory,"parent_peak_bytes":parent.usage().peak,
            "manifest_admissions_total":final_memory.manifest_admissions,
            "snapshot_admissions_total":final_memory.snapshot_admissions,
            "rejections_total":final_memory.rejections},
        "reservation_only_ablation":reservation,
    })
}

fn reservation_ablation(charge: usize) -> Value {
    let parent = SharedMemoryBudget::new(charge.saturating_mul(2));
    let memory = ArtifactLoadMemory::new(parent.child(charge));
    let mut baseline = Vec::with_capacity(SAMPLES);
    let mut governed = Vec::with_capacity(SAMPLES);
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let started = Instant::now();
            for _ in 0..RESERVATION_ITERATIONS {
                if mode == 0 {
                    black_box(charge);
                } else {
                    let reservation = memory.reserve_snapshot(black_box(charge)).unwrap();
                    black_box(&reservation);
                    drop(reservation);
                }
            }
            let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if mode == 0 {
                baseline.push(elapsed);
            } else {
                governed.push(elapsed);
            }
        }
    }
    let snapshot = memory.snapshot();
    assert_eq!(snapshot.memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(
        snapshot.snapshot_admissions,
        (SAMPLES * RESERVATION_ITERATIONS) as u64
    );
    let baseline_distribution = distribution(&baseline);
    let governed_distribution = distribution(&governed);
    let per_operation = |field: &str| {
        governed_distribution[field].as_u64().unwrap() as f64 / RESERVATION_ITERATIONS as f64
    };
    json!({
        "iterations_per_sample":RESERVATION_ITERATIONS,
        "no_reservation":baseline_distribution,
        "parent_child_reservation":governed_distribution,
        "parent_child_ns_per_reservation":{"p50":per_operation("p50_ns"),
            "p95":per_operation("p95_ns"),"p99":per_operation("p99_ns")},
        "governed_relative_change_ci95":paired_change_ci95(&baseline, &governed),
        "successful_snapshot_admissions":snapshot.snapshot_admissions,
        "rejections":snapshot.rejections,
    })
}

fn seed(key: ArtifactKey) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key,
        provider: ProviderId::parse("benchmark.provider").unwrap(),
        descriptor_digest: Digest::blake3(b"benchmark-descriptor"),
        config_digest: Digest::blake3(b"benchmark-config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(100),
            delta_seq: CommitSeq(100),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    }
}

fn make_files(
    file_count: usize,
    payload_bytes: usize,
) -> (BTreeMap<String, Vec<u8>>, BTreeMap<String, FileOracle>) {
    assert!(file_count > 0 && payload_bytes >= file_count);
    let base = payload_bytes / file_count;
    let remainder = payload_bytes % file_count;
    let mut files = BTreeMap::new();
    let mut oracle = BTreeMap::new();
    for index in 0..file_count {
        let length = base + usize::from(index < remainder);
        let bytes: Vec<_> = (0..length)
            .map(|offset| ((offset.wrapping_mul(31) + index.wrapping_mul(17)) & 0xff) as u8)
            .collect();
        let name = format!("part-{index:04}.bin");
        oracle.insert(
            name.clone(),
            FileOracle {
                bytes: length,
                digest: Digest::blake3(&bytes),
            },
        );
        files.insert(name, bytes);
    }
    (files, oracle)
}

fn assert_snapshot(
    files: &BTreeMap<String, Vec<u8>>,
    oracle: &BTreeMap<String, FileOracle>,
    verify_digest: bool,
) {
    assert_eq!(files.len(), oracle.len());
    for (name, bytes) in files {
        let expected = &oracle[name];
        assert_eq!(bytes.len(), expected.bytes);
        if verify_digest {
            assert_eq!(Digest::blake3(bytes), expected.digest);
        }
    }
}

fn io_evidence(
    before: &cognivium_resource_governor::DeviceIoSnapshot,
    after: &cognivium_resource_governor::DeviceIoSnapshot,
    before_process: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after_process: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    let before_class = &before.classes[&IoClass::CommitRecovery];
    let after_class = &after.classes[&IoClass::CommitRecovery];
    let process = before_process.zip(after_process).map(|(before, after)| {
        json!({
            "read_write_calls":[
                after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                after.read_write_calls[1].saturating_sub(before.read_write_calls[1])
            ],
            "storage_bytes":[
                after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                after.storage_bytes[1].saturating_sub(before.storage_bytes[1])
            ]
        })
    });
    json!({
        "governor_completed_bytes":after_class.completed_bytes_total-before_class.completed_bytes_total,
        "governor_data_admissions":after_class.data_admitted_total-before_class.data_admitted_total,
        "governor_metadata_admissions":after_class.metadata_admitted_total-before_class.metadata_admitted_total,
        "process":process,
    })
}
