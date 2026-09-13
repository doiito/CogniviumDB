//! Opt-in persistent-media codec comparison. This is not run by default CI.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use blake3::Hasher;
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_external_sort::{
    ExternalSortAdmissionPlan, ExternalSorter, RunCodecKey, RunCompression, ScratchLimits,
    ScratchRoot, SortPlan, SortPolicy, SortRecord, SourceShape,
};
use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};
use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde::Serialize;
use serde_json::{Value, json};

const SAMPLES: usize = 30;
const DEFAULT_RECORDS: u64 = 2_048;
const DEFAULT_PAYLOAD_BYTES: u32 = 4 * 1024;
const DEFAULT_RUN_MEMORY_BYTES: usize = 1024 * 1024;
const DEFAULT_BLOCK_BYTES: u32 = 256 * 1024;
const SECTOR_BYTES: u64 = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arm {
    Raw,
    Lz4,
    Zstd,
}

impl Arm {
    const ALL: [Self; 3] = [Self::Raw, Self::Lz4, Self::Zstd];

    const fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Lz4 => "lz4_fast",
            Self::Zstd => "zstd_level1",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Raw => 0,
            Self::Lz4 => 1,
            Self::Zstd => 2,
        }
    }

    const fn compression(self) -> RunCompression {
        match self {
            Self::Raw => RunCompression::Raw,
            Self::Lz4 => adaptive(RunCodecKey::lz4_fast()),
            Self::Zstd => adaptive(RunCodecKey::zstd_level1()),
        }
    }
}

const fn adaptive(codec: RunCodecKey) -> RunCompression {
    RunCompression::Adaptive {
        codec,
        probe: CompressionProbeKey::sampled_correlation(),
        minimum_savings_bps: 1_250,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pattern {
    Repeated,
    Correlated,
    HighEntropy,
    KnowledgeLike,
}

impl Pattern {
    const ALL: [Self; 4] = [
        Self::Repeated,
        Self::Correlated,
        Self::HighEntropy,
        Self::KnowledgeLike,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Repeated => "repeated",
            Self::Correlated => "correlated",
            Self::HighEntropy => "high_entropy",
            Self::KnowledgeLike => "knowledge_like",
        }
    }
}

#[derive(Debug, Clone)]
struct BenchConfig {
    root: PathBuf,
    records: u64,
    payload_bytes: u32,
    run_memory_bytes: usize,
    block_bytes: u32,
    devices: Vec<BlockDevice>,
    certify: bool,
    candidate: Option<Arm>,
    host_exclusive: bool,
    cache_protocol: String,
    implementation_status: String,
}

#[derive(Debug, Clone, Serialize)]
struct BlockDevice {
    name: String,
    rotational: String,
    model: String,
    logical_block_bytes: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct BlockStat {
    reads_completed: u64,
    sectors_read: u64,
    read_millis: u64,
    writes_completed: u64,
    sectors_written: u64,
    write_millis: u64,
    io_millis: u64,
    weighted_io_millis: u64,
}

impl BlockStat {
    fn read(device: &str) -> std::io::Result<Self> {
        let text = fs::read_to_string(format!("/sys/class/block/{device}/stat"))?;
        let fields = text
            .split_whitespace()
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(std::io::Error::other)?;
        if fields.len() < 11 {
            return Err(std::io::Error::other("block stat has fewer than 11 fields"));
        }
        Ok(Self {
            reads_completed: fields[0],
            sectors_read: fields[2],
            read_millis: fields[3],
            writes_completed: fields[4],
            sectors_written: fields[6],
            write_millis: fields[7],
            io_millis: fields[9],
            weighted_io_millis: fields[10],
        })
    }

    fn checked_delta(self, before: Self) -> std::io::Result<Self> {
        let sub = |after: u64, earlier: u64| {
            after
                .checked_sub(earlier)
                .ok_or_else(|| std::io::Error::other("block stat counter regressed"))
        };
        Ok(Self {
            reads_completed: sub(self.reads_completed, before.reads_completed)?,
            sectors_read: sub(self.sectors_read, before.sectors_read)?,
            read_millis: sub(self.read_millis, before.read_millis)?,
            writes_completed: sub(self.writes_completed, before.writes_completed)?,
            sectors_written: sub(self.sectors_written, before.sectors_written)?,
            write_millis: sub(self.write_millis, before.write_millis)?,
            io_millis: sub(self.io_millis, before.io_millis)?,
            weighted_io_millis: sub(self.weighted_io_millis, before.weighted_io_millis)?,
        })
    }
}

struct ArmRuntime {
    _directory: tempfile::TempDir,
    scratch: ScratchRoot,
    governor: DeviceIoGovernor,
    codecs: PageCodecRuntime,
}

struct Sample {
    wall_ns: u64,
    cpu: cognivium_testkit::benchmark::ThreadSchedstat,
    logical_write_bytes: u64,
    device_written_sectors: Option<u64>,
    digest: String,
    report: Value,
}

struct CaseResult {
    pattern: Pattern,
    arms: [Vec<Sample>; 3],
}

#[test]
#[ignore = "requires persistent COGNIVIUM_EXTERNAL_SORT_BENCH_ROOT and a new COGNIVIUM_EXTERNAL_SORT_BENCH_REPORT"]
fn persistent_raw_lz4_zstd_external_sort_ab() {
    let config = BenchConfig::from_env();
    let (report, mut environment) =
        report_from_env("COGNIVIUM_EXTERNAL_SORT_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(config.cache_protocol);
    environment["host_exclusive"] = json!(config.host_exclusive);
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                config.root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET,OPTIONS"
            ]
        )
        .unwrap()
    );
    environment["block_devices"] = json!(config.devices);

    let shape = source_shape(&config);
    let mut case_results = Vec::new();
    for pattern in Pattern::ALL {
        let runtimes = Arm::ALL.map(|arm| ArmRuntime::new(&config.root, arm));
        let plans = Arm::ALL.map(|arm| plan(&config, shape, arm));
        let mut arms: [Vec<Sample>; 3] = std::array::from_fn(|_| Vec::with_capacity(SAMPLES));
        let mut expected_digest: Option<String> = None;
        for pair in 0..SAMPLES {
            for position in 0..Arm::ALL.len() {
                let arm = Arm::ALL[(pair + position) % Arm::ALL.len()];
                let sample = execute(
                    &config,
                    pattern,
                    arm,
                    plans[arm.index()],
                    &runtimes[arm.index()],
                );
                if let Some(expected) = &expected_digest {
                    assert_eq!(&sample.digest, expected);
                } else {
                    expected_digest = Some(sample.digest.clone());
                }
                arms[arm.index()].push(sample);
            }
        }
        case_results.push(CaseResult { pattern, arms });
    }

    let (verdict, reasons) = certification_verdict(&config, &case_results);
    let cases = case_results.iter().map(case_report).collect::<Vec<_>>();
    write_report(
        report,
        &json!({
            "schema":"cognivium-external-sort-hdd-codec-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "implementation_status":config.implementation_status,
            "environment":environment,
            "samples_per_arm":SAMPLES,
            "alternating_paired_order":true,
            "configuration":{
                "records":config.records,
                "payload_bytes":config.payload_bytes,
                "run_memory_bytes":config.run_memory_bytes,
                "run_block_bytes":config.block_bytes,
                "source_shape":shape,
            },
            "timed_scope":"sorter/capability creation, deterministic record generation, push, spill, merge, full reopen validation, output visit, fsync and workspace cleanup",
            "excluded_scope":"environment observation, report serialization, cross-arm oracle comparison, cache eviction and whole Engine migration",
            "counter_scope":"production logical receipt, maintenance governor, Linux process I/O and explicit leaf block-device stat deltas are separate layers",
            "certification":{
                "requested":config.certify,
                "candidate":config.candidate.map(Arm::name),
                "status":if config.certify && verdict {"component_candidate_passed"} else if config.certify {"rejected"} else {"persistent_regression_only"},
                "reasons":reasons,
                "production_hdd_certified":false,
            },
            "cases":cases,
        }),
    )
    .unwrap();
    if config.certify {
        assert!(
            verdict,
            "physical-HDD component codec certification rejected"
        );
    }
}

impl BenchConfig {
    fn from_env() -> Self {
        let root = fs::canonicalize(
            std::env::var_os("COGNIVIUM_EXTERNAL_SORT_BENCH_ROOT")
                .expect("persistent benchmark root required"),
        )
        .unwrap();
        let fs_type = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
        assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
        assert!(fs_type != "tmpfs" && fs_type != "ramfs");
        let certify = flag("COGNIVIUM_EXTERNAL_SORT_CERTIFY_PHYSICAL_HDD");
        let host_exclusive = flag("COGNIVIUM_EXTERNAL_SORT_HOST_EXCLUSIVE");
        let declared_cache_protocol = std::env::var("COGNIVIUM_EXTERNAL_SORT_CACHE_PROTOCOL").ok();
        let cache_protocol = declared_cache_protocol
            .clone()
            .unwrap_or_else(|| "warm after fixture generation; no cache eviction".into());
        let devices = block_devices();
        let implementation_status = command(
            "git",
            &[
                "status",
                "--short",
                "--",
                "Cargo.toml",
                "Cargo.lock",
                "crates/common",
                "crates/external-sort",
                "crates/page-codec",
                "crates/resource-governor",
                "crates/testkit",
            ],
        )
        .unwrap();
        let candidate = std::env::var("COGNIVIUM_EXTERNAL_SORT_CERTIFICATION_CANDIDATE")
            .ok()
            .map(|value| match value.as_str() {
                "lz4_fast" => Arm::Lz4,
                "zstd_level1" => Arm::Zstd,
                _ => panic!("certification candidate must be lz4_fast or zstd_level1"),
            });
        if certify {
            assert!(
                host_exclusive,
                "physical certification requires exclusive host"
            );
            assert!(
                candidate.is_some(),
                "physical certification requires one candidate"
            );
            assert!(
                !devices.is_empty(),
                "physical certification requires leaf devices"
            );
            assert!(
                declared_cache_protocol.is_some(),
                "physical certification requires an explicit cache protocol"
            );
            assert!(
                implementation_status.is_empty(),
                "physical certification requires a clean relevant implementation tree"
            );
            assert!(
                cache_protocol.contains("warm") || cache_protocol.contains("cold"),
                "physical certification requires an explicit warm/cold cache protocol"
            );
            let declared = devices
                .iter()
                .map(|device| device.name.clone())
                .collect::<BTreeSet<_>>();
            assert_eq!(declared, root_leaf_devices(&root).unwrap());
            for device in &devices {
                assert_eq!(device.rotational, "1");
                let model = device.model.to_ascii_lowercase();
                assert!(
                    !["virtual", "qemu", "loop", "ram"]
                        .iter()
                        .any(|word| model.contains(word))
                );
                assert!(device.model != "unavailable");
            }
        }
        Self {
            root,
            records: bounded_u64(
                "COGNIVIUM_EXTERNAL_SORT_RECORDS",
                DEFAULT_RECORDS,
                64,
                1_000_000,
            ),
            payload_bytes: u32::try_from(bounded_u64(
                "COGNIVIUM_EXTERNAL_SORT_PAYLOAD_BYTES",
                u64::from(DEFAULT_PAYLOAD_BYTES),
                256,
                1024 * 1024,
            ))
            .unwrap(),
            run_memory_bytes: usize::try_from(bounded_u64(
                "COGNIVIUM_EXTERNAL_SORT_RUN_MEMORY_BYTES",
                DEFAULT_RUN_MEMORY_BYTES as u64,
                64 * 1024,
                1024 * 1024 * 1024,
            ))
            .unwrap(),
            block_bytes: u32::try_from(bounded_u64(
                "COGNIVIUM_EXTERNAL_SORT_BLOCK_BYTES",
                u64::from(DEFAULT_BLOCK_BYTES),
                16 * 1024,
                1024 * 1024,
            ))
            .unwrap(),
            devices,
            certify,
            candidate,
            host_exclusive,
            cache_protocol,
            implementation_status,
        }
    }
}

impl ArmRuntime {
    fn new(root: &Path, arm: Arm) -> Self {
        let directory = tempfile::Builder::new()
            .prefix(&format!("external-sort-{}-", arm.name()))
            .tempdir_in(root)
            .unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch =
            ScratchRoot::open(directory.path(), governor.clone(), ScratchLimits::default())
                .unwrap();
        let codecs =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(256 * 1024 * 1024)).unwrap();
        Self {
            _directory: directory,
            scratch,
            governor,
            codecs,
        }
    }
}

fn source_shape(config: &BenchConfig) -> SourceShape {
    SourceShape {
        records: config.records,
        key_bytes: config.records.checked_mul(8).unwrap(),
        value_bytes: config
            .records
            .checked_mul(u64::from(config.payload_bytes))
            .unwrap(),
        maximum_key_bytes: 8,
        maximum_value_bytes: config.payload_bytes,
    }
}

fn plan(config: &BenchConfig, shape: SourceShape, arm: Arm) -> SortPlan {
    let plan = SortPlan::build(
        shape,
        SortPolicy {
            run_memory_bytes: config.run_memory_bytes,
            maximum_records_per_run: 256,
            fan_in: 4,
            io_buffer_bytes: 256 * 1024,
            run_block_bytes: config.block_bytes,
            run_compression: arm.compression(),
            duplicate_policy: cognivium_external_sort::DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
    )
    .unwrap();
    assert!(plan.initial_runs > 1 && plan.merge_passes > 0);
    plan
}

fn execute(
    config: &BenchConfig,
    pattern: Pattern,
    arm: Arm,
    plan: SortPlan,
    runtime: &ArmRuntime,
) -> Sample {
    let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime.codecs)).unwrap();
    let memory = SharedMemoryBudget::new(usize::try_from(admission.main_memory_bytes).unwrap());
    let before_process = process_io_counters();
    let before_device = read_device_stats(&config.devices);
    let before_governor = runtime.governor.snapshot().unwrap();
    let before_cpu = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let mut sorter = ExternalSorter::create_with_runtime(
        &runtime.scratch,
        admission,
        &runtime.codecs,
        &memory,
        0,
    )
    .unwrap();
    let telemetry = sorter.io_telemetry();
    for ordinal in 0..config.records {
        let key = (config.records - ordinal).to_be_bytes().to_vec();
        sorter
            .push(SortRecord::new(key, payload(pattern, ordinal, config.payload_bytes)).unwrap())
            .unwrap();
    }
    let output = sorter.finish().unwrap();
    let mut digest = Hasher::new();
    let mut previous: Option<Vec<u8>> = None;
    let mut observed = 0_u64;
    output
        .visit(
            Deadline::after(Duration::from_secs(24 * 60 * 60)),
            &mut |batch| {
                for record in batch {
                    if let Some(key) = &previous {
                        assert!(key.as_slice() < record.key());
                    }
                    previous = Some(record.key().to_vec());
                    digest.update(&(record.key().len() as u64).to_le_bytes());
                    digest.update(record.key());
                    digest.update(&(record.value().len() as u64).to_le_bytes());
                    digest.update(record.value());
                    observed = observed.checked_add(1).unwrap();
                }
                Ok(true)
            },
        )
        .unwrap();
    drop(output);
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap()).unwrap();
    assert_eq!(observed, config.records);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(runtime.codecs.memory_snapshot().sessions.used, 0);
    assert!(
        fs::read_dir(runtime.scratch.root())
            .unwrap()
            .next()
            .is_none()
    );
    let io = telemetry.snapshot().unwrap();
    assert!(io.data_write_bytes > 0 && io.file_sync_calls > 0);
    assert_eq!(io.codec.compressed_blocks, io.codec.compression_accepted);
    assert!(io.codec.encoded_bytes <= io.codec.decoded_bytes);
    if arm == Arm::Raw {
        assert_eq!(io.codec.probe_calls, 0);
        assert_eq!(io.codec.compressed_blocks, 0);
    } else {
        assert!(io.codec.probe_calls > 0);
    }
    let after_governor = runtime.governor.snapshot().unwrap();
    let class_before = &before_governor.classes[&IoClass::Maintenance];
    let class_after = &after_governor.classes[&IoClass::Maintenance];
    assert_eq!(class_after.queued, 0);
    assert_eq!(class_after.inflight_operations, 0);
    assert_eq!(class_after.failed_total, class_before.failed_total);
    let device_delta = device_deltas(&config.devices, before_device);
    let device_written_sectors = (!config.devices.is_empty()).then(|| {
        device_delta
            .iter()
            .map(|(_, stat)| stat.sectors_written)
            .try_fold(0_u64, u64::checked_add)
            .unwrap()
    });
    let process_delta = process_delta(before_process, process_io_counters());
    let digest = digest.finalize().to_hex().to_string();
    Sample {
        wall_ns,
        cpu,
        logical_write_bytes: io.data_write_bytes,
        device_written_sectors,
        digest: digest.clone(),
        report: json!({
            "wall_ns":wall_ns,
            "thread_schedstat":cpu,
            "output_records":observed,
            "output_digest":digest,
            "external_sort_io":io,
            "process_io_delta":process_delta,
            "governor_maintenance_delta":{
                "data_operations":class_after.data_admitted_total-class_before.data_admitted_total,
                "metadata_operations":class_after.metadata_admitted_total-class_before.metadata_admitted_total,
                "completed_bytes":class_after.completed_bytes_total-class_before.completed_bytes_total,
                "wait_micros":class_after.wait_micros_total-class_before.wait_micros_total,
                "service_micros":class_after.service_micros_total-class_before.service_micros_total,
            },
            "block_device_delta":device_delta,
            "block_device_written_bytes":device_written_sectors.and_then(|sectors| sectors.checked_mul(SECTOR_BYTES)),
        }),
    }
}

fn payload(pattern: Pattern, ordinal: u64, bytes: u32) -> Vec<u8> {
    let mut output = vec![0_u8; bytes as usize];
    let mut seed = ordinal ^ 0x9e37_79b9_7f4a_7c15;
    for (index, byte) in output.iter_mut().enumerate() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *byte = match pattern {
            Pattern::Repeated => b'a' + (ordinal % 4) as u8,
            Pattern::Correlated => {
                if index % 29 == 0 {
                    seed as u8
                } else {
                    (index % 251) as u8
                }
            }
            Pattern::HighEntropy => seed as u8,
            Pattern::KnowledgeLike => {
                const TEMPLATE: &[u8] = br#"{"tenant":"knowledge","predicate":"related_to","confidence":0.875,"source":"document"}"#;
                TEMPLATE[index % TEMPLATE.len()]
            }
        };
    }
    output
}

fn case_report(case: &CaseResult) -> Value {
    let arms = Arm::ALL
        .iter()
        .map(|arm| {
            let samples = &case.arms[arm.index()];
            let wall = samples
                .iter()
                .map(|sample| sample.wall_ns)
                .collect::<Vec<_>>();
            let cpu = samples.iter().map(|sample| sample.cpu).collect::<Vec<_>>();
            let logical = samples
                .iter()
                .map(|sample| sample.logical_write_bytes)
                .collect::<Vec<_>>();
            let sectors = samples
                .iter()
                .map(|sample| sample.device_written_sectors)
                .collect::<Vec<_>>();
            json!({
                "arm":arm.name(),
                "wall":distribution(&wall),
                "thread_schedstat":thread_schedstat_report(&cpu),
                "logical_write_bytes":logical,
                "device_written_sectors":sectors,
                "samples":samples.iter().map(|sample| &sample.report).collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();
    let raw_wall = case.arms[Arm::Raw.index()]
        .iter()
        .map(|sample| sample.wall_ns)
        .collect::<Vec<_>>();
    let comparisons = [Arm::Lz4, Arm::Zstd].map(|candidate| {
        let candidate_wall = case.arms[candidate.index()]
            .iter()
            .map(|sample| sample.wall_ns)
            .collect::<Vec<_>>();
        let device_reduction = sum_device_metric(&case.arms[Arm::Raw.index()])
            .zip(sum_device_metric(&case.arms[candidate.index()]))
            .map(|(raw, candidate)| reduction(raw, candidate));
        json!({
            "candidate":candidate.name(),
            "wall_relative_to_raw_ci95":paired_change_ci95(&raw_wall, &candidate_wall),
            "logical_write_reduction":reduction(
                sum_metric(&case.arms[Arm::Raw.index()], |sample| sample.logical_write_bytes),
                sum_metric(&case.arms[candidate.index()], |sample| sample.logical_write_bytes),
            ),
            "device_written_sector_reduction":device_reduction,
        })
    });
    json!({"pattern":case.pattern.name(), "arms":arms, "comparisons":comparisons})
}

fn certification_verdict(config: &BenchConfig, cases: &[CaseResult]) -> (bool, Vec<String>) {
    if !config.certify {
        return (
            false,
            vec!["physical HDD certification was not requested".into()],
        );
    }
    let candidate = config.candidate.unwrap();
    let mut reasons = Vec::new();
    for case in cases {
        let raw = &case.arms[Arm::Raw.index()];
        let selected = &case.arms[candidate.index()];
        let raw_wall = raw.iter().map(|sample| sample.wall_ns).collect::<Vec<_>>();
        let candidate_wall = selected
            .iter()
            .map(|sample| sample.wall_ns)
            .collect::<Vec<_>>();
        let p95_ratio = percentile(&candidate_wall, 95) as f64 / percentile(&raw_wall, 95) as f64;
        if p95_ratio > 1.10 {
            reasons.push(format!(
                "{} candidate wall P95 exceeds 10%",
                case.pattern.name()
            ));
        }
        let logical_reduction = reduction(
            sum_metric(raw, |sample| sample.logical_write_bytes),
            sum_metric(selected, |sample| sample.logical_write_bytes),
        );
        let physical_reduction = reduction(
            sum_device_metric(raw).unwrap(),
            sum_device_metric(selected).unwrap(),
        );
        if matches!(case.pattern, Pattern::Repeated | Pattern::KnowledgeLike) {
            if logical_reduction < 0.15 {
                reasons.push(format!(
                    "{} logical write reduction is below 15%",
                    case.pattern.name()
                ));
            }
            if physical_reduction < 0.10 {
                reasons.push(format!(
                    "{} device write reduction is below 10%",
                    case.pattern.name()
                ));
            }
        }
        if case.pattern == Pattern::HighEntropy {
            let interval = paired_change_ci95(&raw_wall, &candidate_wall);
            if interval["upper"].as_f64().unwrap() > 0.05 {
                reasons.push("high_entropy paired wall upper bound exceeds 5%".into());
            }
            if logical_reduction < 0.0 {
                reasons.push("high_entropy candidate increased logical writes".into());
            }
        }
    }
    (reasons.is_empty(), reasons)
}

fn block_devices() -> Vec<BlockDevice> {
    std::env::var("COGNIVIUM_EXTERNAL_SORT_BLOCK_DEVICES")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .map(|name| {
                    assert!(
                        name.chars()
                            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
                    );
                    let base = PathBuf::from("/sys/class/block").join(name);
                    assert!(base.is_dir());
                    BlockDevice {
                        name: name.into(),
                        rotational: read_trim(base.join("queue/rotational")),
                        model: block_model(name),
                        logical_block_bytes: read_trim(base.join("queue/logical_block_size")),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn root_leaf_devices(root: &Path) -> std::io::Result<BTreeSet<String>> {
    let major_minor = command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "MAJ:MIN"],
    )?;
    let target = fs::canonicalize(PathBuf::from("/sys/dev/block").join(major_minor))?;
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| std::io::Error::other("mount block device name is invalid"))?;
    let mut visiting = BTreeSet::new();
    let mut leaves = BTreeSet::new();
    collect_leaf_devices(name, &mut visiting, &mut leaves)?;
    Ok(leaves)
}

fn collect_leaf_devices(
    name: &str,
    visiting: &mut BTreeSet<String>,
    leaves: &mut BTreeSet<String>,
) -> std::io::Result<()> {
    if !visiting.insert(name.to_owned()) {
        return Err(std::io::Error::other("block device graph contains a cycle"));
    }
    let slaves = PathBuf::from("/sys/class/block").join(name).join("slaves");
    let mut children = fs::read_dir(slaves)?
        .map(|entry| {
            entry.and_then(|entry| {
                entry
                    .file_name()
                    .into_string()
                    .map_err(|_| std::io::Error::other("block slave name is not UTF-8"))
            })
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    children.sort();
    if children.is_empty() {
        leaves.insert(name.to_owned());
    } else {
        for child in children {
            collect_leaf_devices(&child, visiting, leaves)?;
        }
    }
    visiting.remove(name);
    Ok(())
}

fn block_model(name: &str) -> String {
    let direct = read_trim(
        PathBuf::from("/sys/class/block")
            .join(name)
            .join("device/model"),
    );
    if direct != "unavailable" {
        return direct;
    }
    let class = PathBuf::from("/sys/class/block").join(name);
    let parent = fs::canonicalize(&class)
        .ok()
        .and_then(|path| path.parent().map(Path::to_owned))
        .and_then(|path| path.file_name().map(|name| name.to_owned()))
        .and_then(|name| name.to_str().map(str::to_owned));
    parent
        .map(|parent| {
            read_trim(
                PathBuf::from("/sys/class/block")
                    .join(parent)
                    .join("device/model"),
            )
        })
        .unwrap_or_else(|| "unavailable".into())
}

fn read_device_stats(devices: &[BlockDevice]) -> Vec<(String, BlockStat)> {
    devices
        .iter()
        .map(|device| (device.name.clone(), BlockStat::read(&device.name).unwrap()))
        .collect()
}

fn device_deltas(
    devices: &[BlockDevice],
    before: Vec<(String, BlockStat)>,
) -> Vec<(String, BlockStat)> {
    devices
        .iter()
        .zip(before)
        .map(|(device, (name, earlier))| {
            assert_eq!(device.name, name);
            (
                name,
                BlockStat::read(&device.name)
                    .unwrap()
                    .checked_delta(earlier)
                    .unwrap(),
            )
        })
        .collect()
}

fn process_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    match (before, after) {
        (Some(before), Some(after)) => {
            json!({
                "read_bytes":after.storage_bytes[0].checked_sub(before.storage_bytes[0]).unwrap(),
                "write_bytes":after.storage_bytes[1].checked_sub(before.storage_bytes[1]).unwrap(),
                "read_calls":after.read_write_calls[0].checked_sub(before.read_write_calls[0]).unwrap(),
                "write_calls":after.read_write_calls[1].checked_sub(before.read_write_calls[1]).unwrap(),
            })
        }
        _ => Value::Null,
    }
}

fn sum_metric(samples: &[Sample], metric: impl Fn(&Sample) -> u64) -> u64 {
    samples
        .iter()
        .map(metric)
        .try_fold(0, u64::checked_add)
        .unwrap()
}

fn sum_device_metric(samples: &[Sample]) -> Option<u64> {
    samples.iter().try_fold(0_u64, |total, sample| {
        total.checked_add(sample.device_written_sectors?)
    })
}

fn reduction(raw: u64, candidate: u64) -> f64 {
    if raw == 0 {
        0.0
    } else {
        1.0 - candidate as f64 / raw as f64
    }
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}

fn read_trim(path: PathBuf) -> String {
    fs::read_to_string(path)
        .map(|value| value.trim().to_owned())
        .unwrap_or_else(|_| "unavailable".into())
}

fn flag(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| value == "1")
}

fn bounded_u64(name: &str, default: u64, minimum: u64, maximum: u64) -> u64 {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse::<u64>().unwrap())
        .unwrap_or(default);
    assert!((minimum..=maximum).contains(&value));
    value
}

#[test]
fn payloads_are_deterministic_fixed_size_and_distribution_distinct() {
    let payloads = Pattern::ALL.map(|pattern| payload(pattern, 17, 4_096));
    assert!(payloads.iter().all(|payload| payload.len() == 4_096));
    for left in 0..payloads.len() {
        for right in left + 1..payloads.len() {
            assert_ne!(payloads[left], payloads[right]);
        }
    }
    assert_eq!(payload(Pattern::HighEntropy, 17, 4_096), payloads[2]);
}

#[test]
fn block_stat_delta_and_percentile_are_checked() {
    let before = BlockStat {
        reads_completed: 1,
        sectors_read: 2,
        read_millis: 3,
        writes_completed: 4,
        sectors_written: 5,
        write_millis: 6,
        io_millis: 7,
        weighted_io_millis: 8,
    };
    let after = BlockStat {
        reads_completed: 2,
        sectors_read: 4,
        read_millis: 6,
        writes_completed: 8,
        sectors_written: 10,
        write_millis: 12,
        io_millis: 14,
        weighted_io_millis: 16,
    };
    assert_eq!(after.checked_delta(before).unwrap().sectors_written, 5);
    assert!(before.checked_delta(after).is_err());
    assert_eq!(percentile(&(1..=30).collect::<Vec<_>>(), 95), 29);
}
