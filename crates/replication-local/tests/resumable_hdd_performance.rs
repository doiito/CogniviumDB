#![cfg(feature = "fault-injection")]
//! Opt-in paired persistent-media benchmark. Candidate reports are not certification.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_replication_api::{
    LineageId, MAX_REPLICATION_PAGE_BYTES, MAX_REPLICATION_RECORD_BYTES, PackageSink,
    PackageWriter, REPLICATION_FORMAT_VERSION, ReplicationBatch, ReplicationCodec, ReplicationPage,
    SourceId,
};
use cognivium_replication_local::{
    DownloadFaultController, DownloadFaultPoint, DownloadObserver, DownloadStage,
    DownloadStageEvent, FaultAction, LocalPackageStore, LocalReplicationConfig, ReplicationRecord,
    encode_raw_page,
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
const DEFAULT_CODECS: &str = "raw,adaptive_lz4_fast,adaptive_zstd_level1";
const DEFAULT_DATASETS: &str = "low_entropy,mixed,high_entropy";
const DEFAULT_PACKAGE_BYTES: u64 = 256 * 1024 * 1024;
const CERTIFICATION_PACKAGE_BYTES: u64 = 1024 * 1024 * 1024;
const CERTIFICATION_SAMPLES: usize = 30;
const MINIMUM_COMPRESSION_SAVINGS_BASIS_POINTS: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Arm {
    FinalSync,
    Resumable,
    Resume25,
    Resume50,
    Resume75,
    ResumeUnledgeredTail,
}

impl Arm {
    const ALL: [Self; 6] = [
        Self::FinalSync,
        Self::Resumable,
        Self::Resume25,
        Self::Resume50,
        Self::Resume75,
        Self::ResumeUnledgeredTail,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::FinalSync => "final_sync",
            Self::Resumable => "resumable",
            Self::Resume25 => "resume_25",
            Self::Resume50 => "resume_50",
            Self::Resume75 => "resume_75",
            Self::ResumeUnledgeredTail => "resume_unledgered_tail",
        }
    }

    const fn split_numerator(self) -> Option<usize> {
        match self {
            Self::Resume25 => Some(1),
            Self::Resume50 | Self::ResumeUnledgeredTail => Some(2),
            Self::Resume75 => Some(3),
            Self::FinalSync | Self::Resumable => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RequestedCodec {
    Raw,
    AdaptiveLz4Fast,
    AdaptiveZstdLevel1,
}

impl RequestedCodec {
    const ALL: [Self; 3] = [Self::Raw, Self::AdaptiveLz4Fast, Self::AdaptiveZstdLevel1];

    const fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::AdaptiveLz4Fast => "adaptive_lz4_fast",
            Self::AdaptiveZstdLevel1 => "adaptive_zstd_level1",
        }
    }

    const fn replication_codec(self) -> ReplicationCodec {
        match self {
            Self::Raw => ReplicationCodec::Raw,
            Self::AdaptiveLz4Fast => ReplicationCodec::AdaptiveLz4Fast,
            Self::AdaptiveZstdLevel1 => ReplicationCodec::AdaptiveZstdLevel1,
        }
    }

    const fn codec_key(self) -> Option<PageCodecKey> {
        match self {
            Self::Raw => None,
            Self::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
            Self::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Dataset {
    LowEntropy,
    Mixed,
    HighEntropy,
}

impl Dataset {
    const ALL: [Self; 3] = [Self::LowEntropy, Self::Mixed, Self::HighEntropy];

    const fn name(self) -> &'static str {
        match self {
            Self::LowEntropy => "low_entropy",
            Self::Mixed => "mixed",
            Self::HighEntropy => "high_entropy",
        }
    }
}

#[derive(Debug)]
struct BenchmarkBatch {
    manifest: ReplicationBatch,
    requested_codec: RequestedCodec,
    dataset: Dataset,
    page_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
struct CaseShape {
    page_bytes: usize,
    page_count: usize,
    decoded_payload_bytes: u64,
    maximum_atomic_record: bool,
}

#[derive(Debug)]
struct CertificationInput<'a> {
    samples: usize,
    package_bytes: u64,
    page_bytes: &'a [u64],
    codecs: &'a [RequestedCodec],
    datasets: &'a [Dataset],
    include_max_record: bool,
    source_dirty: bool,
    physical_rejections: &'a [String],
    platform_rejections: &'a [String],
}

#[derive(Debug, Default)]
struct GenerationMetrics {
    raw_encode_ns: Vec<u64>,
    probe_ns: Vec<u64>,
    codec_encode_ns: Vec<u64>,
    compression_attempts: u64,
    compressed_pages: u64,
    decoded_bytes: u64,
    encoded_bytes: u64,
}

impl GenerationMetrics {
    fn report(&self) -> Value {
        let total_pages = u64::try_from(self.raw_encode_ns.len()).unwrap();
        json!({
            "raw_encode": sample_report(&self.raw_encode_ns),
            "probe": optional_sample_report(&self.probe_ns),
            "codec_encode": optional_sample_report(&self.codec_encode_ns),
            "compression_attempts": self.compression_attempts,
            "compressed_pages": self.compressed_pages,
            "raw_pages": total_pages.checked_sub(self.compressed_pages).expect("compressed pages cannot exceed generated pages"),
            "decoded_bytes": self.decoded_bytes,
            "encoded_bytes": self.encoded_bytes,
            "encoded_to_decoded_basis_points": self.encoded_bytes.checked_mul(10_000).unwrap() / self.decoded_bytes,
        })
    }
}

#[derive(Debug)]
struct MaterializedPage {
    bytes: Vec<u8>,
    codec: ReplicationCodec,
    decoded_bytes: u32,
    decoded_crc32: u32,
}

#[derive(Debug)]
struct PageMaterializer {
    requested_codec: RequestedCodec,
    dataset: Dataset,
    page_bytes: usize,
    encoders: PageCodecEncoderPool,
    metrics: GenerationMetrics,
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
    let codecs = requested_codecs();
    let datasets = requested_datasets();
    let include_max_record = env_bool("COGNIVIUM_REPLICATION_HDD_INCLUDE_MAX_RECORD", true);
    let certification_requested = env_bool("COGNIVIUM_REPLICATION_HDD_CERTIFY", false);
    let host_exclusive = env_bool("COGNIVIUM_REPLICATION_HDD_HOST_EXCLUSIVE", false);
    let cache_protocol = std::env::var("COGNIVIUM_REPLICATION_HDD_CACHE_PROTOCOL").ok();
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let (native_architecture, platform_rejections) = native_architecture_evidence();
    let topology = LeafBlockTopology::discover(&root).unwrap();
    let physical_rejections = PhysicalHddRequirements {
        host_exclusive,
        cache_protocol: cache_protocol.as_deref(),
    }
    .rejections(&topology);
    let certification_rejections = certification_rejections(&CertificationInput {
        samples,
        package_bytes,
        page_bytes: &page_bytes,
        codecs: &codecs,
        datasets: &datasets,
        include_max_record,
        source_dirty,
        physical_rejections: &physical_rejections,
        platform_rejections: &platform_rejections,
    });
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
    for shape in case_shapes(package_bytes, &page_bytes, include_max_record) {
        for &requested_codec in &codecs {
            for &dataset in &datasets {
                let mut totals = BTreeMap::<Arm, Vec<u64>>::new();
                let mut raw_samples = Vec::new();
                for sample in 0..samples {
                    let sample_offset = sample.checked_mul(shape.page_count).unwrap();
                    let first_commit = 1_u64
                        .checked_add(u64::try_from(sample_offset).unwrap())
                        .unwrap();
                    let batch = build_batch(
                        first_commit,
                        shape.page_bytes,
                        shape.page_count,
                        requested_codec,
                        dataset,
                    );
                    let mut arms = Vec::new();
                    for offset in 0..Arm::ALL.len() {
                        let arm = Arm::ALL[(sample + offset) % Arm::ALL.len()];
                        let result = run_arm(&workspace, &batch, arm, &topology);
                        totals.entry(arm).or_default().push(result.total_ns);
                        arms.push(json!({"arm":arm.name(), "measurement":result.report}));
                    }
                    raw_samples.push(json!({
                        "sample": sample,
                        "first_commit_seq": first_commit,
                        "package_digest": batch.manifest.package_digest,
                        "arm_order_and_measurements": arms,
                    }));
                }
                let final_sync = &totals[&Arm::FinalSync];
                let resumable = &totals[&Arm::Resumable];
                cases.push(json!({
                    "page_bytes": shape.page_bytes,
                    "page_count": shape.page_count,
                    "decoded_payload_bytes": shape.decoded_payload_bytes,
                    "record_payload_bytes": shape.page_bytes - 16,
                    "maximum_atomic_record": shape.maximum_atomic_record,
                    "requested_codec": requested_codec.name(),
                    "dataset": dataset.name(),
                    "raw_samples": raw_samples,
                    "summary": {
                        "final_sync": distribution(final_sync),
                        "resumable": distribution(resumable),
                        "resume_25": distribution(&totals[&Arm::Resume25]),
                        "resume_50": distribution(&totals[&Arm::Resume50]),
                        "resume_75": distribution(&totals[&Arm::Resume75]),
                        "resume_unledgered_tail": distribution(&totals[&Arm::ResumeUnledgeredTail]),
                        "resumable_vs_final_sync": paired_change_ci95(final_sync, resumable),
                        "resume_25_vs_resumable": paired_change_ci95(resumable, &totals[&Arm::Resume25]),
                        "resume_50_vs_resumable": paired_change_ci95(resumable, &totals[&Arm::Resume50]),
                        "resume_75_vs_resumable": paired_change_ci95(resumable, &totals[&Arm::Resume75]),
                        "resume_unledgered_tail_vs_resumable": paired_change_ci95(resumable, &totals[&Arm::ResumeUnledgeredTail]),
                    }
                }));
            }
        }
    }
    environment["cache_state"] = json!(cache_protocol.as_deref().unwrap_or("unknown"));
    environment["host_exclusive"] = json!(host_exclusive);
    environment["crc32_kernel"] = json!(cognivium_common::checksum::process_kernel().info());
    let report = json!({
        "schema_version": 2,
        "benchmark": "replication_resumable_hdd_paired_matrix",
        "evidence_class": if certification_requested { "native_physical_hdd_component" } else { "candidate" },
        "cross_architecture_status": "external x86-64/ARM64 interchange gate required",
        "native_architecture": native_architecture,
        "source_revision": source_commit,
        "source_dirty": source_dirty,
        "profile": "production",
        "environment": environment,
        "root": root,
        "report_parent": report_parent,
        "same_filesystem": true,
        "samples_per_case": samples,
        "decoded_package_bytes": package_bytes,
        "page_bytes": page_bytes,
        "include_maximum_atomic_record": include_max_record,
        "requested_codecs": codecs.iter().map(|value| value.name()).collect::<Vec<_>>(),
        "datasets": datasets.iter().map(|value| value.name()).collect::<Vec<_>>(),
        "leaf_topology": topology,
        "physical_hdd_rejections": physical_rejections,
        "platform_rejections": platform_rejections,
        "certification_rejections": certification_rejections,
        "cases": cases,
        "scope": "six-arm Raw/adaptive-LZ4/adaptive-Zstandard durability across deterministic entropy classes, 25/50/75 percent reopen, unledgered durable-tail recovery, and the maximum atomic WAL record; candidate unless every physical HDD and native architecture gate is independently satisfied"
    });
    write_report(report_file, &report).unwrap();
    fs::remove_dir_all(workspace).unwrap();
}

fn run_arm(
    workspace: &Path,
    batch: &BenchmarkBatch,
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
    let mut materializer = PageMaterializer::new(batch);
    let mut recovery_open_ns = None;
    let mut recovery_verified_pages = None;
    let mut retransmitted_encoded_bytes = 0_u64;
    match arm {
        Arm::FinalSync => {
            let mut writer = store.begin(&batch.manifest).unwrap();
            write_range(
                writer.as_mut(),
                batch,
                &mut materializer,
                0,
                batch.manifest.pages.len(),
            );
            writer.finish().unwrap();
        }
        Arm::Resumable => {
            let mut writer = store
                .begin_resumable_observed(&batch.manifest, observer.clone())
                .unwrap();
            write_range(
                &mut writer,
                batch,
                &mut materializer,
                0,
                batch.manifest.pages.len(),
            );
            Box::new(writer).finish().unwrap();
        }
        Arm::Resume25 | Arm::Resume50 | Arm::Resume75 => {
            let split = recovery_split(batch.manifest.pages.len(), arm.split_numerator().unwrap());
            let mut writer = store
                .begin_resumable_observed(&batch.manifest, observer.clone())
                .unwrap();
            write_range(&mut writer, batch, &mut materializer, 0, split);
            drop(writer);
            let recovery_started = Instant::now();
            let mut writer = store
                .begin_resumable_observed(&batch.manifest, observer.clone())
                .unwrap();
            recovery_open_ns = Some(nanos(recovery_started));
            assert_eq!(writer.verified_pages() as usize, split);
            recovery_verified_pages = Some(writer.verified_pages());
            write_range(
                &mut writer,
                batch,
                &mut materializer,
                split,
                batch.manifest.pages.len(),
            );
            Box::new(writer).finish().unwrap();
        }
        Arm::ResumeUnledgeredTail => {
            let split = recovery_split(batch.manifest.pages.len(), 2);
            let mut writer = store
                .begin_resumable_observed(&batch.manifest, observer.clone())
                .unwrap();
            write_range(&mut writer, batch, &mut materializer, 0, split);
            drop(writer);

            let controller = DownloadFaultController::default();
            controller
                .arm(DownloadFaultPoint::PagePayloadSynced, 1, FaultAction::Error)
                .unwrap();
            let mut writer = store
                .begin_resumable_observed_with_faults(
                    &batch.manifest,
                    observer.clone(),
                    controller.clone(),
                )
                .unwrap();
            assert_eq!(writer.verified_pages() as usize, split);
            let descriptor = &batch.manifest.pages[split];
            let page = materializer.materialize(descriptor.first_commit_seq);
            let error = writer.write_page(descriptor, &page.bytes).unwrap_err();
            assert_eq!(error.code, "INJECTED_IO_ERROR");
            assert!(controller.was_triggered());
            retransmitted_encoded_bytes = u64::from(descriptor.encoded_bytes);
            drop(writer);

            let recovery_started = Instant::now();
            let mut writer = store
                .begin_resumable_observed(&batch.manifest, observer.clone())
                .unwrap();
            recovery_open_ns = Some(nanos(recovery_started));
            assert_eq!(writer.verified_pages() as usize, split);
            recovery_verified_pages = Some(writer.verified_pages());
            write_range(
                &mut writer,
                batch,
                &mut materializer,
                split,
                batch.manifest.pages.len(),
            );
            Box::new(writer).finish().unwrap();
        }
    }
    let total_ns = nanos(started);
    let block_after = BlockStatSnapshot::capture(topology).ok();
    let sched_after = current_thread_schedstat().ok();
    let process_after = process_io_counters();
    let verify_started = Instant::now();
    assert_eq!(
        store.verify(&batch.manifest.package_digest).unwrap(),
        batch.manifest
    );
    let verify_ns = nanos(verify_started);
    let report = json!({
        "total_ns": total_ns,
        "verify_ns": verify_ns,
        "generation": materializer.metrics.report(),
        "recovery_open_ns": recovery_open_ns,
        "recovery_verified_pages": recovery_verified_pages,
        "requested_recovery_percent": arm.split_numerator().map(|value| value * 25),
        "retransmitted_encoded_bytes": retransmitted_encoded_bytes,
        "stages": observer.report(),
        "thread_schedstat": sched_before.zip(sched_after).map(|(before, after)| thread_schedstat_delta(before, after).unwrap()),
        "process_io": process_before.zip(process_after).map(process_io_delta),
        "leaf_block_delta": block_before.zip(block_after).map(|(before, after)| after.checked_delta(&before).unwrap()),
    });
    drop(store);
    fs::remove_dir_all(root).unwrap();
    ArmResult { total_ns, report }
}

fn recovery_split(page_count: usize, numerator: usize) -> usize {
    page_count
        .checked_mul(numerator)
        .unwrap()
        .div_ceil(4)
        .clamp(1, page_count - 1)
}

fn write_range(
    writer: &mut dyn PackageWriter,
    batch: &BenchmarkBatch,
    materializer: &mut PageMaterializer,
    start: usize,
    end: usize,
) {
    for descriptor in &batch.manifest.pages[start..end] {
        let page = materializer.materialize(descriptor.first_commit_seq);
        assert_eq!(page.codec, descriptor.codec);
        assert_eq!(page.bytes.len(), descriptor.encoded_bytes as usize);
        assert_eq!(page.decoded_bytes, descriptor.decoded_bytes);
        assert_eq!(page.decoded_crc32, descriptor.decoded_crc32);
        writer.write_page(descriptor, &page.bytes).unwrap();
    }
}

fn build_batch(
    first_commit: u64,
    page_bytes: usize,
    page_count: usize,
    requested_codec: RequestedCodec,
    dataset: Dataset,
) -> BenchmarkBatch {
    let mut pages = Vec::with_capacity(page_count);
    let mut payload_hasher = blake3::Hasher::new();
    let mut materializer = PageMaterializer::with_shape(requested_codec, dataset, page_bytes);
    let mut encoded_bytes = 0_u64;
    for ordinal in 0..page_count {
        let commit_seq = first_commit + ordinal as u64;
        let encoded = materializer.materialize(commit_seq);
        let offset = encoded_bytes;
        encoded_bytes = encoded_bytes
            .checked_add(u64::try_from(encoded.bytes.len()).unwrap())
            .unwrap();
        payload_hasher.update(&encoded.bytes);
        pages.push(ReplicationPage {
            ordinal: u32::try_from(ordinal).unwrap(),
            first_commit_seq: commit_seq,
            last_commit_seq: commit_seq,
            encoded_offset: offset,
            encoded_bytes: u32::try_from(encoded.bytes.len()).unwrap(),
            decoded_bytes: encoded.decoded_bytes,
            codec: encoded.codec,
            decoded_crc32: encoded.decoded_crc32,
        });
    }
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
        payload_bytes: encoded_bytes,
        payload_digest: Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes()),
        pages,
        package_digest: Digest::blake3(b"resumable-hdd-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    BenchmarkBatch {
        manifest: batch,
        requested_codec,
        dataset,
        page_bytes,
    }
}

impl PageMaterializer {
    fn new(batch: &BenchmarkBatch) -> Self {
        Self::with_shape(batch.requested_codec, batch.dataset, batch.page_bytes)
    }

    fn with_shape(requested_codec: RequestedCodec, dataset: Dataset, page_bytes: usize) -> Self {
        Self {
            requested_codec,
            dataset,
            page_bytes,
            encoders: PageCodecEncoderPool::with_runtime(PageCodecRuntime::isolated_with_builtins()),
            metrics: GenerationMetrics::default(),
        }
    }

    fn materialize(&mut self, commit_seq: u64) -> MaterializedPage {
        let raw_started = Instant::now();
        let raw = encode_raw_page(&[ReplicationRecord {
            commit_seq,
            payload: benchmark_payload(self.dataset, commit_seq, self.page_bytes - 16),
        }])
        .unwrap();
        self.metrics.raw_encode_ns.push(nanos(raw_started));
        assert_eq!(raw.bytes.len(), self.page_bytes);
        let decoded_bytes = u32::try_from(raw.bytes.len()).unwrap();
        let decoded_crc32 = raw.decoded_crc32;
        let (bytes, codec) = self.compress_or_raw(raw.bytes);
        self.metrics.decoded_bytes = self
            .metrics
            .decoded_bytes
            .checked_add(u64::from(decoded_bytes))
            .unwrap();
        self.metrics.encoded_bytes = self
            .metrics
            .encoded_bytes
            .checked_add(u64::try_from(bytes.len()).unwrap())
            .unwrap();
        if codec != ReplicationCodec::Raw {
            self.metrics.compressed_pages = self.metrics.compressed_pages.checked_add(1).unwrap();
        }
        MaterializedPage {
            bytes,
            codec,
            decoded_bytes,
            decoded_crc32,
        }
    }

    fn compress_or_raw(&mut self, raw: Vec<u8>) -> (Vec<u8>, ReplicationCodec) {
        let Some(key) = self.requested_codec.codec_key() else {
            return (raw, ReplicationCodec::Raw);
        };
        let probe_started = Instant::now();
        let should_attempt = self
            .encoders
            .runtime()
            .compression_probe(CompressionProbeKey::sampled_correlation())
            .unwrap()
            .should_attempt(&raw);
        self.metrics.probe_ns.push(nanos(probe_started));
        if !should_attempt {
            return (raw, ReplicationCodec::Raw);
        }
        self.metrics.compression_attempts =
            self.metrics.compression_attempts.checked_add(1).unwrap();
        let bound = self
            .encoders
            .runtime()
            .registry()
            .require(key)
            .unwrap()
            .maximum_encoded_bytes(raw.len())
            .unwrap();
        let codec_started = Instant::now();
        let candidate = self.encoders.encode(key, &raw, raw.len(), bound).unwrap();
        self.metrics.codec_encode_ns.push(nanos(codec_started));
        let retained_basis_points = candidate
            .len()
            .checked_mul(10_000)
            .map(|value| value.div_ceil(raw.len()))
            .unwrap_or(usize::MAX);
        if candidate.len() < raw.len()
            && retained_basis_points <= 10_000 - MINIMUM_COMPRESSION_SAVINGS_BASIS_POINTS
        {
            (candidate, self.requested_codec.replication_codec())
        } else {
            (raw, ReplicationCodec::Raw)
        }
    }
}

fn benchmark_payload(dataset: Dataset, seed: u64, payload_bytes: usize) -> Vec<u8> {
    let mut payload = vec![0_u8; payload_bytes];
    let low_bytes = match dataset {
        Dataset::LowEntropy => payload_bytes,
        Dataset::Mixed => payload_bytes / 2,
        Dataset::HighEntropy => 0,
    };
    for (index, byte) in payload[..low_bytes].iter_mut().enumerate() {
        *byte = (index % 17) as u8;
    }
    fill_high_entropy(&mut payload[low_bytes..], seed);
    payload
}

fn fill_high_entropy(output: &mut [u8], seed: u64) {
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in output.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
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

fn certification_rejections(input: &CertificationInput<'_>) -> Vec<String> {
    let mut reasons = input.physical_rejections.to_vec();
    reasons.extend_from_slice(input.platform_rejections);
    if input.samples < CERTIFICATION_SAMPLES {
        reasons.push("certification requires at least 30 paired samples".into());
    }
    if input.package_bytes < CERTIFICATION_PACKAGE_BYTES {
        reasons.push("certification requires at least 1 GiB per arm".into());
    }
    let required = parse_page_sizes(DEFAULT_PAGE_BYTES);
    if !required.iter().all(|size| input.page_bytes.contains(size)) {
        reasons.push("certification requires the complete page-size matrix".into());
    }
    if !RequestedCodec::ALL
        .iter()
        .all(|codec| input.codecs.contains(codec))
    {
        reasons.push("certification requires the complete codec matrix".into());
    }
    if !Dataset::ALL
        .iter()
        .all(|dataset| input.datasets.contains(dataset))
    {
        reasons.push("certification requires the complete entropy matrix".into());
    }
    if !input.include_max_record {
        reasons.push("certification requires the maximum atomic record case".into());
    }
    if input.source_dirty {
        reasons.push("certification requires a clean source revision".into());
    }
    reasons
}

fn native_architecture_evidence() -> (Value, Vec<String>) {
    let target = std::env::consts::ARCH;
    let kernel_machine = command("uname", &["-m"]).unwrap();
    let compiler = command("rustc", &["-vV"]).unwrap();
    let rust_host = compiler
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap_or("missing");
    let target_arch = normalize_architecture(target);
    let kernel_arch = normalize_architecture(&kernel_machine);
    let rust_arch = normalize_architecture(rust_host.split('-').next().unwrap_or(""));
    let mut rejections = Vec::new();
    if target_arch.is_none() || kernel_arch.is_none() || rust_arch.is_none() {
        rejections
            .push("native certification requires supported x86-64 or ARM64 identities".into());
    } else if target_arch != kernel_arch || target_arch != rust_arch {
        rejections.push(
            "native certification requires matching target, kernel and Rust host architectures"
                .into(),
        );
    }
    (
        json!({
            "target": target,
            "kernel_machine": kernel_machine,
            "rust_host": rust_host,
            "normalized_target": target_arch,
            "normalized_kernel": kernel_arch,
            "normalized_rust_host": rust_arch,
            "native": rejections.is_empty(),
        }),
        rejections,
    )
}

fn normalize_architecture(value: &str) -> Option<&'static str> {
    match value {
        "x86_64" | "amd64" => Some("x86-64"),
        "aarch64" | "arm64" => Some("arm64"),
        _ => None,
    }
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

fn case_shapes(
    package_bytes: u64,
    configured_page_bytes: &[u64],
    include_max_record: bool,
) -> Vec<CaseShape> {
    let mut shapes = configured_page_bytes
        .iter()
        .map(|&page_bytes| {
            assert!(page_bytes >= 16 && package_bytes.is_multiple_of(page_bytes));
            let page_count = usize::try_from(package_bytes / page_bytes).unwrap();
            assert!((2..=cognivium_replication_api::MAX_REPLICATION_PAGES).contains(&page_count));
            CaseShape {
                page_bytes: usize::try_from(page_bytes).unwrap(),
                page_count,
                decoded_payload_bytes: package_bytes,
                maximum_atomic_record: false,
            }
        })
        .collect::<Vec<_>>();
    if include_max_record {
        let page_bytes = u64::from(MAX_REPLICATION_PAGE_BYTES);
        assert_eq!(page_bytes - 16, u64::from(MAX_REPLICATION_RECORD_BYTES));
        let page_count = usize::try_from(package_bytes.div_ceil(page_bytes))
            .unwrap()
            .max(2);
        assert!(page_count <= cognivium_replication_api::MAX_REPLICATION_PAGES);
        shapes.push(CaseShape {
            page_bytes: usize::try_from(page_bytes).unwrap(),
            page_count,
            decoded_payload_bytes: page_bytes
                .checked_mul(u64::try_from(page_count).unwrap())
                .unwrap(),
            maximum_atomic_record: true,
        });
    }
    shapes
}

fn requested_codecs() -> Vec<RequestedCodec> {
    let value = std::env::var("COGNIVIUM_REPLICATION_HDD_CODECS")
        .unwrap_or_else(|_| DEFAULT_CODECS.to_owned());
    parse_named_matrix(&value, |value| match value {
        "raw" => RequestedCodec::Raw,
        "adaptive_lz4_fast" => RequestedCodec::AdaptiveLz4Fast,
        "adaptive_zstd_level1" => RequestedCodec::AdaptiveZstdLevel1,
        _ => panic!("unknown replication benchmark codec {value}"),
    })
}

fn requested_datasets() -> Vec<Dataset> {
    let value = std::env::var("COGNIVIUM_REPLICATION_HDD_DATASETS")
        .unwrap_or_else(|_| DEFAULT_DATASETS.to_owned());
    parse_named_matrix(&value, |value| match value {
        "low_entropy" => Dataset::LowEntropy,
        "mixed" => Dataset::Mixed,
        "high_entropy" => Dataset::HighEntropy,
        _ => panic!("unknown replication benchmark dataset {value}"),
    })
}

fn parse_named_matrix<T: Ord>(value: &str, parse: impl Fn(&str) -> T) -> Vec<T> {
    let mut values = value.split(',').map(parse).collect::<Vec<_>>();
    values.sort_unstable();
    values.dedup();
    assert!(!values.is_empty());
    values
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

fn sample_report(samples: &[u64]) -> Value {
    json!({
        "count": samples.len(),
        "latency": compact_distribution(samples),
        "max_ns": samples.iter().max(),
        "sum_ns": samples.iter().try_fold(0_u64, |total, value| total.checked_add(*value)).expect("generation time must not overflow"),
    })
}

fn optional_sample_report(samples: &[u64]) -> Value {
    if samples.is_empty() {
        Value::Null
    } else {
        sample_report(samples)
    }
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
        certification_rejections(&CertificationInput {
            samples: CERTIFICATION_SAMPLES,
            package_bytes: CERTIFICATION_PACKAGE_BYTES,
            page_bytes: &complete,
            codecs: &RequestedCodec::ALL,
            datasets: &Dataset::ALL,
            include_max_record: true,
            source_dirty: false,
            physical_rejections: &[],
            platform_rejections: &[],
        })
        .is_empty()
    );
    let physical = ["not an exclusive physical HDD".into()];
    let rejected = certification_rejections(&CertificationInput {
        samples: CERTIFICATION_SAMPLES - 1,
        package_bytes: CERTIFICATION_PACKAGE_BYTES - 1,
        page_bytes: &complete[..complete.len() - 1],
        codecs: &RequestedCodec::ALL[..2],
        datasets: &Dataset::ALL[..2],
        include_max_record: false,
        source_dirty: true,
        physical_rejections: &physical,
        platform_rejections: &["not native".into()],
    });
    assert_eq!(rejected.len(), 9);
}

#[test]
fn native_architecture_identity_is_strict_and_alias_aware() {
    assert_eq!(normalize_architecture("x86_64"), Some("x86-64"));
    assert_eq!(normalize_architecture("amd64"), Some("x86-64"));
    assert_eq!(normalize_architecture("aarch64"), Some("arm64"));
    assert_eq!(normalize_architecture("arm64"), Some("arm64"));
    assert_eq!(normalize_architecture("riscv64"), None);
}

#[test]
fn maximum_record_shape_is_atomic_and_meets_the_logical_workload() {
    let shapes = case_shapes(256 * 1024 * 1024, &[64 * 1024], true);
    assert_eq!(shapes.len(), 2);
    let maximum = shapes.last().unwrap();
    assert!(maximum.maximum_atomic_record);
    assert_eq!(
        maximum.page_bytes,
        usize::try_from(MAX_REPLICATION_PAGE_BYTES).unwrap()
    );
    assert_eq!(
        maximum.page_bytes - 16,
        usize::try_from(MAX_REPLICATION_RECORD_BYTES).unwrap()
    );
    assert!(maximum.decoded_payload_bytes >= 256 * 1024 * 1024);
    assert!(maximum.page_count >= 2);
}

#[test]
fn deterministic_entropy_and_adaptive_codec_matrix_are_explicit() {
    let low = benchmark_payload(Dataset::LowEntropy, 7, 64 * 1024 - 16);
    let mixed = benchmark_payload(Dataset::Mixed, 7, 64 * 1024 - 16);
    let high = benchmark_payload(Dataset::HighEntropy, 7, 64 * 1024 - 16);
    assert_ne!(low, mixed);
    assert_ne!(mixed, high);
    assert_eq!(low, benchmark_payload(Dataset::LowEntropy, 7, low.len()));
    assert_eq!(high, benchmark_payload(Dataset::HighEntropy, 7, high.len()));

    for codec in RequestedCodec::ALL {
        for dataset in Dataset::ALL {
            let batch = build_batch(1, 64 * 1024, 2, codec, dataset);
            assert_eq!(batch.manifest.pages.len(), 2);
            assert_eq!(
                batch.manifest.payload_bytes,
                batch
                    .manifest
                    .pages
                    .iter()
                    .map(|page| u64::from(page.encoded_bytes))
                    .sum::<u64>()
            );
            if codec == RequestedCodec::Raw || dataset == Dataset::HighEntropy {
                assert!(
                    batch
                        .manifest
                        .pages
                        .iter()
                        .all(|page| page.codec == ReplicationCodec::Raw)
                );
            } else if dataset == Dataset::LowEntropy {
                assert!(batch.manifest.pages.iter().all(|page| {
                    page.codec == codec.replication_codec()
                        && page.encoded_bytes < page.decoded_bytes
                }));
            }
            assert_eq!(
                batch.manifest,
                build_batch(1, 64 * 1024, 2, codec, dataset).manifest
            );
        }
    }
}
