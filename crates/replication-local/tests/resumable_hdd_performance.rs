#![cfg(feature = "fault-injection")]
//! Opt-in paired persistent-media benchmark. Candidate reports are not certification.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_replication_api::{
    LineageId, PackageSink, PackageWriter, REPLICATION_FORMAT_VERSION, ReplicationBatch, SourceId,
};
use cognivium_replication_local::{
    DownloadObserver, DownloadStage, DownloadStageEvent, EncodedRawPage, LocalPackageStore,
    LocalReplicationConfig, ReplicationRecord, encode_raw_page,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_testkit::benchmark::block_device::{
    BlockStatSnapshot, LeafBlockTopology, PhysicalHddRequirements,
};
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, write_report,
};
use serde_json::{Value, json};

const REPORT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_REPORT";
const ROOT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_ROOT";
const DEFAULT_PAGE_BYTES: &str = "16384,65536,262144,1048576,4194304,16777216";
const DEFAULT_PACKAGE_BYTES: u64 = 256 * 1024 * 1024;
const CERTIFICATION_PACKAGE_BYTES: u64 = 1024 * 1024 * 1024;
const CERTIFICATION_SAMPLES: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Arm {
    FinalSync,
    Resumable,
    ResumeHalf,
}

impl Arm {
    const ALL: [Self; 3] = [Self::FinalSync, Self::Resumable, Self::ResumeHalf];

    const fn name(self) -> &'static str {
        match self {
            Self::FinalSync => "final_sync",
            Self::Resumable => "resumable",
            Self::ResumeHalf => "resume_half",
        }
    }
}

#[derive(Debug, Default)]
struct StageObserver(Mutex<BTreeMap<DownloadStage, Vec<DownloadStageEvent>>>);

impl DownloadObserver for StageObserver {
    fn record(&self, event: DownloadStageEvent) {
        self.0
            .lock()
            .unwrap()
            .entry(event.stage)
            .or_default()
            .push(event);
    }
}

impl StageObserver {
    fn report(&self) -> Value {
        let stages = self.0.lock().unwrap();
        let mut report = serde_json::Map::new();
        for (stage, events) in stages.iter() {
            let elapsed = events
                .iter()
                .map(|event| event.elapsed_nanos)
                .collect::<Vec<_>>();
            let bytes = events.iter().try_fold(0_u64, |total, event| {
                total.checked_add(event.bytes).ok_or("stage bytes overflow")
            });
            report.insert(
                stage_name(*stage).to_owned(),
                json!({
                    "count": events.len(),
                    "bytes": bytes.expect("stage bytes must not overflow"),
                    "failures": events.iter().filter(|event| !event.success).count(),
                    "latency": compact_distribution(&elapsed),
                    "max_ns": elapsed.iter().max(),
                    "sum_ns": elapsed.iter().try_fold(0_u64, |total, value| total.checked_add(*value)).expect("stage time must not overflow"),
                }),
            );
        }
        Value::Object(report)
    }
}

#[derive(Debug)]
struct ArmResult {
    total_ns: u64,
    report: Value,
}

#[test]
#[ignore = "requires persistent HDD benchmark root/report; certification requires 30 paired samples"]
fn persistent_resumable_hdd_paired_matrix() {
    assert!(
        Path::new(&std::env::var(REPORT_ENV).unwrap()).is_absolute()
            && Path::new(&std::env::var(ROOT_ENV).unwrap()).is_absolute(),
        "benchmark root and report must be absolute paths"
    );
    let report_path = PathBuf::from(std::env::var(REPORT_ENV).unwrap());
    let report_parent = report_path.parent().unwrap().canonicalize().unwrap();
    let root = PathBuf::from(std::env::var(ROOT_ENV).expect("benchmark root is required"))
        .canonicalize()
        .unwrap();
    validate_persistent_root(&root, &report_parent);
    let (report_file, mut environment) = report_from_env(REPORT_ENV).unwrap();

    let samples = env_usize("COGNIVIUM_REPLICATION_HDD_SAMPLES", 3);
    let package_bytes = env_u64(
        "COGNIVIUM_REPLICATION_HDD_PACKAGE_BYTES",
        DEFAULT_PACKAGE_BYTES,
    );
    let page_bytes = page_sizes();
    let certification_requested = env_bool("COGNIVIUM_REPLICATION_HDD_CERTIFY", false);
    let host_exclusive = env_bool("COGNIVIUM_REPLICATION_HDD_HOST_EXCLUSIVE", false);
    let cache_protocol = std::env::var("COGNIVIUM_REPLICATION_HDD_CACHE_PROTOCOL").ok();
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let topology = LeafBlockTopology::discover(&root).unwrap();
    let physical_rejections = PhysicalHddRequirements {
        host_exclusive,
        cache_protocol: cache_protocol.as_deref(),
    }
    .rejections(&topology);
    let certification_rejections = certification_rejections(
        samples,
        package_bytes,
        &page_bytes,
        source_dirty,
        &physical_rejections,
    );
    if certification_requested {
        assert!(
            certification_rejections.is_empty(),
            "physical HDD certification rejected: {certification_rejections:?}"
        );
    }

    let workspace = root.join(format!(
        ".replication-resumable-hdd-{}-{}",
        std::process::id(),
        uuid::Uuid::now_v7()
    ));
    fs::create_dir(&workspace).unwrap();
    let mut cases = Vec::new();
    for &page_bytes in &page_bytes {
        assert!(page_bytes >= 16 && package_bytes.is_multiple_of(page_bytes));
        let page_count = usize::try_from(package_bytes / page_bytes).unwrap();
        assert!((1..=cognivium_replication_api::MAX_REPLICATION_PAGES).contains(&page_count));
        let mut totals = BTreeMap::<Arm, Vec<u64>>::new();
        let mut raw_samples = Vec::new();
        for sample in 0..samples {
            let first_commit = 1_u64.checked_add((sample * page_count) as u64).unwrap();
            let batch = build_batch(first_commit, page_bytes as usize, page_count);
            let mut arms = Vec::new();
            for offset in 0..Arm::ALL.len() {
                let arm = Arm::ALL[(sample + offset) % Arm::ALL.len()];
                let result = run_arm(&workspace, &batch, page_bytes as usize, arm, &topology);
                totals.entry(arm).or_default().push(result.total_ns);
                arms.push(json!({"arm":arm.name(), "measurement":result.report}));
            }
            raw_samples.push(json!({
                "sample": sample,
                "first_commit_seq": first_commit,
                "package_digest": batch.package_digest,
                "arm_order_and_measurements": arms,
            }));
        }
        let final_sync = &totals[&Arm::FinalSync];
        let resumable = &totals[&Arm::Resumable];
        let resume_half = &totals[&Arm::ResumeHalf];
        cases.push(json!({
            "page_bytes": page_bytes,
            "page_count": page_count,
            "payload_bytes": package_bytes,
            "raw_samples": raw_samples,
            "summary": {
                "final_sync": distribution(final_sync),
                "resumable": distribution(resumable),
                "resume_half": distribution(resume_half),
                "resumable_vs_final_sync": paired_change_ci95(final_sync, resumable),
                "resume_half_vs_resumable": paired_change_ci95(resumable, resume_half),
            }
        }));
    }
    environment["cache_state"] = json!(cache_protocol.as_deref().unwrap_or("unknown"));
    environment["host_exclusive"] = json!(host_exclusive);
    let report = json!({
        "schema_version": 1,
        "benchmark": "replication_resumable_hdd_paired_matrix",
        "evidence_class": if certification_requested { "native_physical_hdd_component" } else { "candidate" },
        "cross_architecture_status": "external x86-64/ARM64 interchange gate required",
        "source_revision": source_commit,
        "source_dirty": source_dirty,
        "profile": "production",
        "environment": environment,
        "root": root,
        "report_parent": report_parent,
        "same_filesystem": true,
        "samples_per_case": samples,
        "package_bytes": package_bytes,
        "page_bytes": page_bytes,
        "leaf_topology": topology,
        "physical_hdd_rejections": physical_rejections,
        "certification_rejections": certification_rejections,
        "cases": cases,
        "scope": "paired Raw final-sync/resumable/resume-half durability; candidate unless every physical HDD and native architecture gate is independently satisfied"
    });
    write_report(report_file, &report).unwrap();
    fs::remove_dir_all(workspace).unwrap();
}

fn run_arm(
    workspace: &Path,
    batch: &ReplicationBatch,
    page_bytes: usize,
    arm: Arm,
    topology: &LeafBlockTopology,
) -> ArmResult {
    let root = workspace.join(format!("{}-{}", arm.name(), uuid::Uuid::now_v7()));
    fs::create_dir(&root).unwrap();
    let store = LocalPackageStore::open(
        &root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        LocalReplicationConfig::default(),
    )
    .unwrap();
    let observer = Arc::new(StageObserver::default());
    let process_before = process_io_counters();
    let sched_before = current_thread_schedstat().ok();
    let block_before = BlockStatSnapshot::capture(topology).ok();
    let started = Instant::now();
    let mut encode_ns = Vec::with_capacity(batch.pages.len());
    let mut recovery_open_ns = None;
    match arm {
        Arm::FinalSync => {
            let mut writer = store.begin(batch).unwrap();
            write_range(
                writer.as_mut(),
                batch,
                page_bytes,
                0,
                batch.pages.len(),
                &mut encode_ns,
            );
            writer.finish().unwrap();
        }
        Arm::Resumable => {
            let mut writer = store
                .begin_resumable_observed(batch, observer.clone())
                .unwrap();
            write_range(
                &mut writer,
                batch,
                page_bytes,
                0,
                batch.pages.len(),
                &mut encode_ns,
            );
            Box::new(writer).finish().unwrap();
        }
        Arm::ResumeHalf => {
            let split = batch.pages.len() / 2;
            let mut writer = store
                .begin_resumable_observed(batch, observer.clone())
                .unwrap();
            write_range(&mut writer, batch, page_bytes, 0, split, &mut encode_ns);
            drop(writer);
            let recovery_started = Instant::now();
            let mut writer = store
                .begin_resumable_observed(batch, observer.clone())
                .unwrap();
            recovery_open_ns = Some(nanos(recovery_started));
            assert_eq!(writer.verified_pages() as usize, split);
            write_range(
                &mut writer,
                batch,
                page_bytes,
                split,
                batch.pages.len(),
                &mut encode_ns,
            );
            Box::new(writer).finish().unwrap();
        }
    }
    let total_ns = nanos(started);
    let block_after = BlockStatSnapshot::capture(topology).ok();
    let sched_after = current_thread_schedstat().ok();
    let process_after = process_io_counters();
    let verify_started = Instant::now();
    assert_eq!(store.verify(&batch.package_digest).unwrap(), *batch);
    let verify_ns = nanos(verify_started);
    let report = json!({
        "total_ns": total_ns,
        "verify_ns": verify_ns,
        "encode": distribution(&encode_ns),
        "recovery_open_ns": recovery_open_ns,
        "stages": observer.report(),
        "thread_schedstat": sched_before.zip(sched_after).map(|(before, after)| thread_schedstat_delta(before, after).unwrap()),
        "process_io": process_before.zip(process_after).map(process_io_delta),
        "leaf_block_delta": block_before.zip(block_after).map(|(before, after)| after.checked_delta(&before).unwrap()),
    });
    drop(store);
    fs::remove_dir_all(root).unwrap();
    ArmResult { total_ns, report }
}

fn write_range(
    writer: &mut dyn PackageWriter,
    batch: &ReplicationBatch,
    page_bytes: usize,
    start: usize,
    end: usize,
    encode_ns: &mut Vec<u64>,
) {
    for descriptor in &batch.pages[start..end] {
        let started = Instant::now();
        let encoded = encoded_page(descriptor.first_commit_seq, page_bytes);
        encode_ns.push(nanos(started));
        writer.write_page(descriptor, &encoded).unwrap();
    }
}

fn build_batch(first_commit: u64, page_bytes: usize, page_count: usize) -> ReplicationBatch {
    let mut pages = Vec::with_capacity(page_count);
    let mut payload_hasher = blake3::Hasher::new();
    for ordinal in 0..page_count {
        let commit_seq = first_commit + ordinal as u64;
        let encoded = encoded_raw_page(commit_seq, page_bytes);
        payload_hasher.update(&encoded.bytes);
        pages.push(
            encoded
                .descriptor(ordinal as u32, ordinal as u64 * page_bytes as u64)
                .unwrap(),
        );
    }
    let payload_bytes = (page_bytes * page_count) as u64;
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("resumable-hdd-lineage").unwrap(),
        source_id: SourceId::parse("resumable-hdd-source").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"resumable-hdd-seed"),
        first_commit_seq: first_commit,
        last_commit_seq: first_commit + page_count as u64 - 1,
        record_count: page_count as u64,
        previous_package_digest: Digest::blake3(b"resumable-hdd-previous"),
        payload_bytes,
        payload_digest: Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes()),
        pages,
        package_digest: Digest::blake3(b"resumable-hdd-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    batch
}

fn encoded_page(commit_seq: u64, page_bytes: usize) -> Vec<u8> {
    encoded_raw_page(commit_seq, page_bytes).bytes
}

fn encoded_raw_page(commit_seq: u64, page_bytes: usize) -> EncodedRawPage {
    let mut payload = vec![0_u8; page_bytes - 16];
    let mut state = commit_seq ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in payload.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    encode_raw_page(&[ReplicationRecord {
        commit_seq,
        payload,
    }])
    .unwrap()
}

fn process_io_delta(
    (before, after): (
        cognivium_testkit::benchmark::ProcessIoCounters,
        cognivium_testkit::benchmark::ProcessIoCounters,
    ),
) -> Value {
    json!({
        "storage_bytes_read_write": [
            after.storage_bytes[0].checked_sub(before.storage_bytes[0]).unwrap(),
            after.storage_bytes[1].checked_sub(before.storage_bytes[1]).unwrap(),
        ],
        "read_write_calls": [
            after.read_write_calls[0].checked_sub(before.read_write_calls[0]).unwrap(),
            after.read_write_calls[1].checked_sub(before.read_write_calls[1]).unwrap(),
        ]
    })
}

fn certification_rejections(
    samples: usize,
    package_bytes: u64,
    page_bytes: &[u64],
    source_dirty: bool,
    physical: &[String],
) -> Vec<String> {
    let mut reasons = physical.to_vec();
    if samples < CERTIFICATION_SAMPLES {
        reasons.push("certification requires at least 30 paired samples".into());
    }
    if package_bytes < CERTIFICATION_PACKAGE_BYTES {
        reasons.push("certification requires at least 1 GiB per arm".into());
    }
    let required = parse_page_sizes(DEFAULT_PAGE_BYTES);
    if !required.iter().all(|size| page_bytes.contains(size)) {
        reasons.push("certification requires the complete page-size matrix".into());
    }
    if source_dirty {
        reasons.push("certification requires a clean source revision".into());
    }
    reasons
}

fn validate_persistent_root(root: &Path, report_parent: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    assert_eq!(
        fs::metadata(root).unwrap().dev(),
        fs::metadata(report_parent).unwrap().dev(),
        "benchmark root and report must share one filesystem"
    );
    let mount = command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "FSTYPE"],
    )
    .unwrap();
    assert!(!matches!(mount.as_str(), "tmpfs" | "ramfs"));
}

fn page_sizes() -> Vec<u64> {
    parse_page_sizes(
        &std::env::var("COGNIVIUM_REPLICATION_HDD_PAGE_BYTES")
            .unwrap_or_else(|_| DEFAULT_PAGE_BYTES.to_owned()),
    )
}

fn parse_page_sizes(value: &str) -> Vec<u64> {
    let mut values = value
        .split(',')
        .map(|value| value.parse::<u64>().expect("page size must be u64"))
        .collect::<Vec<_>>();
    values.sort_unstable();
    values.dedup();
    assert!(!values.is_empty());
    values
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name).map_or(default, |value| match value.as_str() {
        "0" | "false" => false,
        "1" | "true" => true,
        _ => panic!("{name} must be true/false or 1/0"),
    })
}

fn nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn compact_distribution(samples: &[u64]) -> Value {
    assert!(!samples.is_empty());
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let percentile = |percent: usize| sorted[(sorted.len() * percent).div_ceil(100) - 1];
    json!({
        "p50_ns": percentile(50),
        "p95_ns": percentile(95),
        "p99_ns": percentile(99),
    })
}

fn stage_name(stage: DownloadStage) -> &'static str {
    match stage {
        DownloadStage::DecodeAndCrc => "decode_and_crc",
        DownloadStage::PayloadAppend => "payload_append",
        DownloadStage::PayloadSync => "payload_sync",
        DownloadStage::LedgerEncode => "ledger_encode",
        DownloadStage::LedgerCreate => "ledger_create",
        DownloadStage::LedgerWrite => "ledger_write",
        DownloadStage::LedgerSync => "ledger_sync",
        DownloadStage::LedgerReplace => "ledger_replace",
        DownloadStage::RecoveryVerify => "recovery_verify",
        DownloadStage::FinalPayloadSync => "final_payload_sync",
        DownloadStage::FinalRename => "final_rename",
        DownloadStage::StageDirectorySync => "stage_directory_sync",
        DownloadStage::PackagesDirectorySync => "packages_directory_sync",
        DownloadStage::DownloadsDirectorySync => "downloads_directory_sync",
        _ => panic!("benchmark schema does not recognize stage {stage:?}"),
    }
}

#[test]
fn certification_gate_requires_full_clean_physical_matrix() {
    let complete = parse_page_sizes(DEFAULT_PAGE_BYTES);
    assert!(
        certification_rejections(
            CERTIFICATION_SAMPLES,
            CERTIFICATION_PACKAGE_BYTES,
            &complete,
            false,
            &[],
        )
        .is_empty()
    );
    let rejected = certification_rejections(
        CERTIFICATION_SAMPLES - 1,
        CERTIFICATION_PACKAGE_BYTES - 1,
        &complete[..complete.len() - 1],
        true,
        &["not an exclusive physical HDD".into()],
    );
    assert_eq!(rejected.len(), 5);
}
