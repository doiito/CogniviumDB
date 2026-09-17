//! Strict contracts for replication HDD operational scenarios and deployment SLOs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;

use serde::Deserialize;
use serde_json::{Value, json};

use super::block_device::{LeafBlockTopology, PhysicalHddRequirements};
use super::native_architecture::{NativeArchitectureEvidence, normalize_architecture};

const MAX_SELECTION_BYTES: u64 = 2 * 1024 * 1024;
const MAX_REPORT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_POLICY_BYTES: u64 = 2 * 1024 * 1024;
const MIN_SAMPLES: usize = 30;
const MIN_LOGICAL_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_LATENCY_NS: u64 = 86_400_000_000_000;
const MAX_BASIS_POINTS: u64 = 1_000_000;
const MAX_POLICY_BYTES_VALUE: u64 = 1 << 50;
const MAX_POLICY_OPERATIONS: u64 = 1_000_000_000_000;
const DATASETS: [&str; 3] = ["low_entropy", "mixed", "high_entropy"];
const ARMS: [&str; 6] = [
    "final_sync",
    "resumable",
    "resume_25",
    "resume_50",
    "resume_75",
    "resume_unledgered_tail",
];
const VARIANTS: [&str; 2] = ["current", "candidate"];

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum CacheMode {
    Warm,
    Cold,
}

impl CacheMode {
    const ALL: [Self; 2] = [Self::Warm, Self::Cold];

    const fn name(self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::Cold => "cold",
        }
    }

    const fn controller(self) -> &'static str {
        match self {
            Self::Warm => "warm_verified_preread_v1",
            Self::Cold => "linux_drop_caches_v1",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum InterferenceMode {
    IdleQd1,
    ForegroundQueryRead,
    CheckpointWrite,
}

impl InterferenceMode {
    const ALL: [Self; 3] = [
        Self::IdleQd1,
        Self::ForegroundQueryRead,
        Self::CheckpointWrite,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::IdleQd1 => "idle_qd1",
            Self::ForegroundQueryRead => "foreground_query_read",
            Self::CheckpointWrite => "checkpoint_write",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct CandidateConfiguration {
    page_bytes: u64,
    requested_codec: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectionWire {
    schema_version: u16,
    gate: String,
    source_revision: String,
    base_package_matrix_digest: String,
    current: CandidateConfiguration,
    candidate: CandidateConfiguration,
    datasets: Vec<String>,
    arms: Vec<String>,
    samples_per_case: usize,
    decoded_package_bytes: u64,
    include_maximum_atomic_record: bool,
    selection_algorithm: String,
}

#[derive(Debug, Clone)]
pub struct SelectionEvidence {
    source_revision: String,
    digest: String,
    base_package_matrix_digest: String,
    current: CandidateConfiguration,
    candidate: CandidateConfiguration,
    samples_per_case: usize,
    decoded_package_bytes: u64,
}

impl SelectionEvidence {
    pub fn source_revision(&self) -> &str {
        &self.source_revision
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn current_page_bytes(&self) -> u64 {
        self.current.page_bytes
    }

    pub fn current_requested_codec(&self) -> &str {
        &self.current.requested_codec
    }

    pub fn candidate_page_bytes(&self) -> u64 {
        self.candidate.page_bytes
    }

    pub fn candidate_requested_codec(&self) -> &str {
        &self.candidate.requested_codec
    }

    pub fn samples_per_case(&self) -> usize {
        self.samples_per_case
    }

    pub fn decoded_package_bytes(&self) -> u64 {
        self.decoded_package_bytes
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheReceipt {
    controller: String,
    success: bool,
    sequence: u64,
    prepared_bytes: u64,
    physical_read_sectors: u64,
    boot_id_digest: String,
    content_digest: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicationMeasurement {
    total_ns: u64,
    recovery_open_ns: u64,
    durability_sync_ns: u64,
    retransmitted_encoded_bytes: u64,
    thread_cpu_ns: u64,
    thread_run_delay_ns: u64,
    thread_timeslices: u64,
    process_read_bytes: u64,
    process_write_bytes: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForegroundMeasurement {
    elapsed_ns: u64,
    operations: u64,
    errors: u64,
    deadline_misses: u64,
    latency_ns: Vec<u64>,
    correctness_digest: String,
    result_rows: u64,
    source_calls: u64,
    source_bytes: u64,
    pages: u64,
    extents: u64,
    first_commit_seq: u64,
    last_commit_seq: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationalSample {
    ordinal: usize,
    cache: CacheReceipt,
    replication: ReplicationMeasurement,
    foreground: ForegroundMeasurement,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationalCase {
    variant: String,
    dataset: String,
    arm: String,
    page_bytes: u64,
    requested_codec: String,
    logical_payload_bytes: u64,
    encoded_payload_bytes: u64,
    samples: Vec<OperationalSample>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeArchitecture {
    native: bool,
    target: String,
    kernel_machine: String,
    rust_host: String,
    normalized_target: String,
    normalized_kernel: String,
    normalized_rust_host: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationalWire {
    schema_version: u16,
    gate: String,
    status: String,
    evidence_class: String,
    source_revision: String,
    source_dirty: bool,
    architecture: String,
    native_architecture: NativeArchitecture,
    host_exclusive: bool,
    selection_digest: String,
    filesystem: String,
    topology: LeafBlockTopology,
    topology_digest: String,
    logical_package_matrix_digest: String,
    cache_mode: CacheMode,
    interference_mode: InterferenceMode,
    physical_rejections: Vec<String>,
    platform_rejections: Vec<String>,
    correctness_rejections: Vec<String>,
    cases: Vec<OperationalCase>,
}

#[derive(Debug, Clone)]
pub struct OperationalEvidence {
    digest: String,
    wire: OperationalWire,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScenarioLimit {
    cache_mode: CacheMode,
    interference_mode: InterferenceMode,
    replication_total_p95_ns: u64,
    replication_total_p99_ns: u64,
    recovery_open_p99_ns: u64,
    durability_sync_p99_ns: u64,
    maximum_retransmitted_encoded_bytes: u64,
    foreground_p95_ns: u64,
    foreground_p99_ns: u64,
    minimum_foreground_operations: u64,
    maximum_write_amplification_basis_points: u64,
    maximum_candidate_p95_regression_basis_points: u64,
    maximum_candidate_cpu_p95_regression_basis_points: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyWire {
    schema_version: u16,
    gate: String,
    policy_id: String,
    allowed_cache_controllers: Vec<String>,
    scenario_limits: Vec<ScenarioLimit>,
}

#[derive(Debug, Clone)]
pub struct SloPolicy {
    digest: String,
    wire: PolicyWire,
}

pub fn read_selection(path: &Path) -> io::Result<SelectionEvidence> {
    let (wire, digest) = read_bounded(path, MAX_SELECTION_BYTES, "selection manifest")?;
    validate_selection(&wire)?;
    Ok(SelectionEvidence {
        source_revision: wire.source_revision.clone(),
        digest,
        base_package_matrix_digest: wire.base_package_matrix_digest,
        current: wire.current,
        candidate: wire.candidate,
        samples_per_case: wire.samples_per_case,
        decoded_package_bytes: wire.decoded_package_bytes,
    })
}

pub fn read_operational_report(path: &Path) -> io::Result<OperationalEvidence> {
    let (wire, digest) = read_bounded(path, MAX_REPORT_BYTES, "operational report")?;
    validate_operational(&wire)?;
    Ok(OperationalEvidence { digest, wire })
}

pub fn read_slo_policy(path: &Path) -> io::Result<SloPolicy> {
    let (wire, digest) = read_bounded(path, MAX_POLICY_BYTES, "SLO policy")?;
    validate_policy(&wire)?;
    Ok(SloPolicy { digest, wire })
}

pub fn evaluate_operational_slo(
    selection: &SelectionEvidence,
    reports: &[OperationalEvidence],
    policy: &SloPolicy,
) -> io::Result<Value> {
    validate_suite(selection, reports)?;
    let limits = policy
        .wire
        .scenario_limits
        .iter()
        .map(|limit| ((limit.cache_mode, limit.interference_mode), limit))
        .collect::<BTreeMap<_, _>>();
    let mut evaluations = Vec::with_capacity(reports.len());
    let mut all_passed = true;
    for report in reports {
        let limit = limits[&(report.wire.cache_mode, report.wire.interference_mode)];
        let evaluation = evaluate_report(report, limit, &policy.wire.allowed_cache_controllers)?;
        all_passed &= evaluation["passed"] == true;
        evaluations.push(evaluation);
    }
    Ok(json!({
        "schema_version": 1,
        "gate": "replication_hdd_operational_slo",
        "status": if all_passed { "operational_slo_passed" } else { "operational_slo_rejected" },
        "operational_slo_passed": all_passed,
        "production_hdd_certified": false,
        "source_revision": selection.source_revision,
        "selection_digest": selection.digest,
        "policy_digest": policy.digest,
        "policy_id": policy.wire.policy_id,
        "reports": evaluations,
        "remaining_gate": "final aggregation with dual-native base components and bidirectional interchange receipts"
    }))
}

pub fn finalize_production_hdd_certification(
    mut base: Value,
    selection: &SelectionEvidence,
    reports: &[OperationalEvidence],
    policy: &SloPolicy,
) -> io::Result<Value> {
    let expected_remaining = json!([
        "separate controlled warm and cold cache reports",
        "idle QD1, foreground query-read and checkpoint-write interference reports",
        "configured deployment SLO threshold evaluation"
    ]);
    if base["schema_version"] != 1
        || base["gate"] != "replication_resumable_hdd_dual_native"
        || base["status"] != "dual_native_component_passed"
        || base["production_hdd_certified"] != false
        || base["artifact_interchange"]["status"] != "bidirectional_consumption_passed"
        || base["source_revision"] != selection.source_revision
        || base["package_matrix_digest"] != selection.base_package_matrix_digest
        || base["remaining_gates"] != expected_remaining
    {
        return Err(invalid(
            "base aggregate is incomplete or differs from the selection manifest",
        ));
    }
    let operational = evaluate_operational_slo(selection, reports, policy)?;
    let passed = operational["operational_slo_passed"] == true;
    base["operational_slo"] = operational;
    base["production_hdd_certified"] = json!(passed);
    base["status"] = json!(if passed {
        "production_hdd_certified"
    } else {
        "operational_slo_rejected"
    });
    base["remaining_gates"] = if passed {
        json!([])
    } else {
        json!(["configured deployment SLO threshold evaluation"])
    };
    Ok(base)
}

fn validate_selection(wire: &SelectionWire) -> io::Result<()> {
    if wire.schema_version != 1
        || wire.gate != "replication_hdd_candidate_selection"
        || wire.selection_algorithm != "paired_matrix_v1"
        || !wire.include_maximum_atomic_record
        || wire.samples_per_case < MIN_SAMPLES
        || wire.decoded_package_bytes < MIN_LOGICAL_BYTES
    {
        return Err(invalid(
            "selection manifest identity or coverage is invalid",
        ));
    }
    validate_revision(&wire.source_revision)?;
    validate_hex_digest(&wire.base_package_matrix_digest)?;
    validate_configuration(&wire.current)?;
    validate_configuration(&wire.candidate)?;
    require_exact_set(&wire.datasets, &DATASETS, "selection datasets")?;
    require_exact_set(&wire.arms, &ARMS, "selection arms")
}

fn validate_configuration(configuration: &CandidateConfiguration) -> io::Result<()> {
    if configuration.page_bytes < 16_384
        || configuration.page_bytes > 67_108_880
        || !matches!(
            configuration.requested_codec.as_str(),
            "raw" | "adaptive_lz4_fast" | "adaptive_zstd_level1"
        )
    {
        return Err(invalid(
            "selection configuration is outside the supported matrix",
        ));
    }
    Ok(())
}

fn validate_operational(wire: &OperationalWire) -> io::Result<()> {
    if wire.schema_version != 1
        || wire.gate != "replication_hdd_operational_scenario"
        || wire.status != "scenario_completed"
        || wire.evidence_class != "native_physical_hdd_operational"
        || wire.source_dirty
        || !wire.host_exclusive
        || !wire.physical_rejections.is_empty()
        || !wire.platform_rejections.is_empty()
        || !wire.correctness_rejections.is_empty()
    {
        return Err(invalid(
            "operational report identity or rejections are invalid",
        ));
    }
    validate_revision(&wire.source_revision)?;
    validate_architecture(&wire.architecture)?;
    let native = NativeArchitectureEvidence::from_raw(
        wire.native_architecture.target.clone(),
        wire.native_architecture.kernel_machine.clone(),
        wire.native_architecture.rust_host.clone(),
    )?;
    if !wire.native_architecture.native
        || !native.native
        || normalize_architecture(&wire.native_architecture.target)
            != Some(wire.architecture.as_str())
        || normalize_architecture(&wire.native_architecture.kernel_machine)
            != Some(wire.architecture.as_str())
        || normalize_architecture(
            wire.native_architecture
                .rust_host
                .split('-')
                .next()
                .unwrap_or(""),
        ) != Some(wire.architecture.as_str())
        || wire.native_architecture.normalized_target != wire.architecture
        || wire.native_architecture.normalized_kernel != wire.architecture
        || wire.native_architecture.normalized_rust_host != wire.architecture
    {
        return Err(invalid(
            "operational report is not native on its declared architecture",
        ));
    }
    validate_hex_digest(&wire.selection_digest)?;
    validate_hex_digest(&wire.topology_digest)?;
    validate_hex_digest(&wire.logical_package_matrix_digest)?;
    if wire.filesystem.is_empty()
        || wire.filesystem.len() > 64
        || wire
            .filesystem
            .bytes()
            .any(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
        || matches!(wire.filesystem.as_str(), "tmpfs" | "ramfs")
    {
        return Err(invalid("operational filesystem evidence is invalid"));
    }
    if wire.topology.canonical_digest()? != wire.topology_digest {
        return Err(invalid("operational topology digest is invalid"));
    }
    let topology_rejections = (PhysicalHddRequirements {
        host_exclusive: wire.host_exclusive,
        cache_protocol: Some(wire.cache_mode.name()),
    })
    .rejections(&wire.topology);
    if !topology_rejections.is_empty() {
        return Err(invalid(format!(
            "operational physical topology is invalid: {}",
            topology_rejections.join("; ")
        )));
    }
    let mut keys = BTreeSet::new();
    for case in &wire.cases {
        if !VARIANTS.contains(&case.variant.as_str())
            || !DATASETS.contains(&case.dataset.as_str())
            || !ARMS.contains(&case.arm.as_str())
            || validate_configuration(&CandidateConfiguration {
                page_bytes: case.page_bytes,
                requested_codec: case.requested_codec.clone(),
            })
            .is_err()
            || case.logical_payload_bytes < MIN_LOGICAL_BYTES
            || case.encoded_payload_bytes == 0
            || case.encoded_payload_bytes > case.logical_payload_bytes
            || case.samples.len() < MIN_SAMPLES
            || !keys.insert((&case.variant, &case.dataset, &case.arm))
        {
            return Err(invalid("operational case matrix is invalid"));
        }
        for (ordinal, sample) in case.samples.iter().enumerate() {
            validate_sample(
                wire.cache_mode,
                wire.interference_mode,
                case,
                ordinal,
                sample,
            )?;
        }
    }
    if keys.len() != VARIANTS.len() * DATASETS.len() * ARMS.len() {
        return Err(invalid("operational case matrix is incomplete"));
    }
    Ok(())
}

fn validate_sample(
    cache_mode: CacheMode,
    interference_mode: InterferenceMode,
    case: &OperationalCase,
    ordinal: usize,
    sample: &OperationalSample,
) -> io::Result<()> {
    let replication = &sample.replication;
    let cache = &sample.cache;
    if sample.ordinal != ordinal
        || !cache.success
        || cache.controller != cache_mode.controller()
        || cache.sequence == 0
        || cache.prepared_bytes != case.encoded_payload_bytes
        || validate_hex_digest(&cache.boot_id_digest).is_err()
        || validate_hex_digest(&cache.content_digest).is_err()
        || (cache_mode == CacheMode::Cold && cache.physical_read_sectors == 0)
        || replication.total_ns == 0
        || replication.total_ns > MAX_LATENCY_NS
        || replication.durability_sync_ns == 0
        || replication.durability_sync_ns > replication.total_ns
        || replication.thread_cpu_ns > MAX_LATENCY_NS
        || replication.thread_run_delay_ns > MAX_LATENCY_NS
        || replication.thread_timeslices > MAX_POLICY_OPERATIONS
        || replication.process_read_bytes > MAX_POLICY_BYTES_VALUE
        || replication.process_write_bytes == 0
        || replication.process_write_bytes > MAX_POLICY_BYTES_VALUE
    {
        return Err(invalid("operational sample or cache receipt is invalid"));
    }
    let recovery_arm = matches!(
        case.arm.as_str(),
        "resume_25" | "resume_50" | "resume_75" | "resume_unledgered_tail"
    );
    if recovery_arm != (replication.recovery_open_ns > 0)
        || (case.arm == "resume_unledgered_tail") != (replication.retransmitted_encoded_bytes > 0)
    {
        return Err(invalid(
            "operational recovery measurement disagrees with its arm",
        ));
    }
    let foreground = &sample.foreground;
    validate_hex_digest(&foreground.correctness_digest)?;
    match interference_mode {
        InterferenceMode::IdleQd1 => {
            if foreground.elapsed_ns != 0
                || foreground.operations != 0
                || foreground.errors != 0
                || foreground.deadline_misses != 0
                || !foreground.latency_ns.is_empty()
                || foreground.result_rows != 0
                || foreground.source_calls != 0
                || foreground.source_bytes != 0
                || foreground.pages != 0
                || foreground.extents != 0
                || foreground.first_commit_seq != 0
                || foreground.last_commit_seq != 0
            {
                return Err(invalid("idle scenario contains foreground work"));
            }
        }
        InterferenceMode::ForegroundQueryRead | InterferenceMode::CheckpointWrite => {
            if foreground.elapsed_ns == 0
                || foreground.operations == 0
                || foreground.errors != 0
                || foreground.deadline_misses != 0
                || usize::try_from(foreground.operations).ok() != Some(foreground.latency_ns.len())
                || foreground
                    .latency_ns
                    .iter()
                    .any(|value| *value == 0 || *value > MAX_LATENCY_NS)
            {
                return Err(invalid("foreground workload receipt is invalid"));
            }
        }
    }
    match interference_mode {
        InterferenceMode::ForegroundQueryRead => {
            if foreground.result_rows == 0
                || foreground.first_commit_seq != 0
                || foreground.last_commit_seq != 0
            {
                return Err(invalid("query workload receipt is invalid"));
            }
        }
        InterferenceMode::CheckpointWrite => {
            if foreground.result_rows != 0
                || foreground.source_calls != 0
                || foreground.source_bytes != 0
                || foreground.pages != 0
                || foreground.extents != 0
                || foreground.first_commit_seq == 0
                || foreground.last_commit_seq < foreground.first_commit_seq
            {
                return Err(invalid("checkpoint workload receipt is invalid"));
            }
        }
        InterferenceMode::IdleQd1 => {}
    }
    Ok(())
}

fn validate_policy(wire: &PolicyWire) -> io::Result<()> {
    if wire.schema_version != 1
        || wire.gate != "replication_hdd_deployment_slo"
        || !valid_identifier(&wire.policy_id)
        || wire.allowed_cache_controllers.len() != CacheMode::ALL.len()
        || !CacheMode::ALL.iter().all(|mode| {
            wire.allowed_cache_controllers
                .iter()
                .any(|value| value == mode.controller())
        })
    {
        return Err(invalid("SLO policy identity or controller set is invalid"));
    }
    let mut keys = BTreeSet::new();
    for limit in &wire.scenario_limits {
        if !keys.insert((limit.cache_mode, limit.interference_mode)) {
            return Err(invalid("SLO policy contains a duplicate scenario"));
        }
        for value in [
            limit.replication_total_p95_ns,
            limit.replication_total_p99_ns,
            limit.recovery_open_p99_ns,
            limit.durability_sync_p99_ns,
        ] {
            if value == 0 || value > MAX_LATENCY_NS {
                return Err(invalid("SLO latency limit is outside hard bounds"));
            }
        }
        if limit.maximum_retransmitted_encoded_bytes == 0
            || limit.maximum_retransmitted_encoded_bytes > MAX_POLICY_BYTES_VALUE
            || limit.maximum_write_amplification_basis_points == 0
            || limit.maximum_write_amplification_basis_points > MAX_BASIS_POINTS
            || limit.maximum_candidate_p95_regression_basis_points > MAX_BASIS_POINTS
            || limit.maximum_candidate_cpu_p95_regression_basis_points > MAX_BASIS_POINTS
        {
            return Err(invalid("SLO resource limit is outside hard bounds"));
        }
        if limit.replication_total_p95_ns > limit.replication_total_p99_ns
            || limit.minimum_foreground_operations > MAX_POLICY_OPERATIONS
        {
            return Err(invalid(
                "SLO percentile or operation limits are noncanonical",
            ));
        }
        let idle = limit.interference_mode == InterferenceMode::IdleQd1;
        if idle
            != (limit.foreground_p95_ns == 0
                && limit.foreground_p99_ns == 0
                && limit.minimum_foreground_operations == 0)
        {
            return Err(invalid("SLO foreground limits disagree with the scenario"));
        }
        if !idle
            && (limit.foreground_p95_ns == 0
                || limit.foreground_p99_ns == 0
                || limit.foreground_p95_ns > MAX_LATENCY_NS
                || limit.foreground_p99_ns > MAX_LATENCY_NS
                || limit.foreground_p95_ns > limit.foreground_p99_ns
                || limit.minimum_foreground_operations == 0)
        {
            return Err(invalid("SLO foreground limits are invalid"));
        }
    }
    if keys.len() != CacheMode::ALL.len() * InterferenceMode::ALL.len() {
        return Err(invalid("SLO policy scenario matrix is incomplete"));
    }
    Ok(())
}

fn validate_suite(
    selection: &SelectionEvidence,
    reports: &[OperationalEvidence],
) -> io::Result<()> {
    if reports.len() != 12 {
        return Err(invalid(
            "operational suite requires twelve native scenario reports",
        ));
    }
    let mut keys = BTreeSet::new();
    let mut topology = BTreeMap::<&str, &str>::new();
    let mut logical_package_matrix_digest = None;
    for report in reports {
        let wire = &report.wire;
        if wire.source_revision != selection.source_revision
            || wire.selection_digest != selection.digest
        {
            return Err(invalid(
                "operational report is not bound to the selection manifest",
            ));
        }
        if !keys.insert((
            wire.architecture.as_str(),
            wire.cache_mode,
            wire.interference_mode,
        )) {
            return Err(invalid("operational suite contains a duplicate scenario"));
        }
        match logical_package_matrix_digest {
            Some(previous) if previous != wire.logical_package_matrix_digest => {
                return Err(invalid(
                    "operational reports have different logical package matrices",
                ));
            }
            None => {
                logical_package_matrix_digest = Some(wire.logical_package_matrix_digest.as_str());
            }
            _ => {}
        }
        for case in &wire.cases {
            let configuration = if case.variant == "candidate" {
                &selection.candidate
            } else {
                &selection.current
            };
            if case.page_bytes != configuration.page_bytes
                || case.requested_codec != configuration.requested_codec
                || case.logical_payload_bytes != selection.decoded_package_bytes
                || case.samples.len() != selection.samples_per_case
            {
                return Err(invalid(
                    "operational case differs from the selected configuration",
                ));
            }
        }
        match topology.insert(&wire.architecture, &wire.topology_digest) {
            Some(previous) if previous != wire.topology_digest => {
                return Err(invalid(
                    "one architecture changed device topology between scenarios",
                ));
            }
            _ => {}
        }
    }
    for architecture in ["x86-64", "arm64"] {
        for cache in CacheMode::ALL {
            for interference in InterferenceMode::ALL {
                if !keys.contains(&(architecture, cache, interference)) {
                    return Err(invalid("operational suite scenario matrix is incomplete"));
                }
            }
        }
    }
    Ok(())
}

fn evaluate_report(
    report: &OperationalEvidence,
    limit: &ScenarioLimit,
    allowed_controllers: &[String],
) -> io::Result<Value> {
    let current = report
        .wire
        .cases
        .iter()
        .filter(|case| case.variant == "current")
        .map(|case| ((case.dataset.as_str(), case.arm.as_str()), case))
        .collect::<BTreeMap<_, _>>();
    let mut worst_total_p95 = 0_u64;
    let mut worst_total_p99 = 0_u64;
    let mut worst_recovery_p99 = 0_u64;
    let mut worst_sync_p99 = 0_u64;
    let mut worst_foreground_p95 = 0_u64;
    let mut worst_foreground_p99 = 0_u64;
    let mut minimum_foreground_operations = u64::MAX;
    let mut worst_paired_regression_p95 = 0_u64;
    let mut worst_paired_cpu_regression_p95 = 0_u64;
    let mut maximum_retransmitted = 0_u64;
    let mut maximum_write_amplification = 0_u64;
    for case in report
        .wire
        .cases
        .iter()
        .filter(|case| case.variant == "candidate")
    {
        let baseline = current
            .get(&(case.dataset.as_str(), case.arm.as_str()))
            .ok_or_else(|| invalid("candidate case has no current baseline"))?;
        if baseline.samples.len() != case.samples.len() {
            return Err(invalid("candidate and current sample counts differ"));
        }
        let mut total = Vec::with_capacity(case.samples.len());
        let mut recovery = Vec::new();
        let mut sync = Vec::with_capacity(case.samples.len());
        let mut foreground = Vec::new();
        let mut foreground_operations = 0_u64;
        let mut paired_regression = Vec::with_capacity(case.samples.len());
        let mut paired_cpu_regression = Vec::with_capacity(case.samples.len());
        for (sample, baseline) in case.samples.iter().zip(&baseline.samples) {
            if sample.ordinal != baseline.ordinal {
                return Err(invalid("candidate and current sample ordinals differ"));
            }
            paired_regression.push(regression_basis_points(
                baseline.replication.total_ns,
                sample.replication.total_ns,
            )?);
            paired_cpu_regression.push(regression_basis_points(
                baseline.replication.thread_cpu_ns,
                sample.replication.thread_cpu_ns,
            )?);
        }
        for sample in &case.samples {
            if !allowed_controllers
                .iter()
                .any(|value| value == &sample.cache.controller)
            {
                return Err(invalid(
                    "operational report uses a controller forbidden by policy",
                ));
            }
            let replication = &sample.replication;
            total.push(replication.total_ns);
            if replication.recovery_open_ns > 0 {
                recovery.push(replication.recovery_open_ns);
            }
            sync.push(replication.durability_sync_ns);
            maximum_retransmitted =
                maximum_retransmitted.max(replication.retransmitted_encoded_bytes);
            maximum_write_amplification = maximum_write_amplification.max(basis_points(
                replication.process_write_bytes,
                case.logical_payload_bytes,
            )?);
            foreground.extend_from_slice(&sample.foreground.latency_ns);
            foreground_operations = foreground_operations
                .checked_add(sample.foreground.operations)
                .ok_or_else(|| invalid("foreground operation count overflows"))?;
        }
        worst_total_p95 = worst_total_p95.max(percentile(&total, 95)?);
        worst_total_p99 = worst_total_p99.max(percentile(&total, 99)?);
        worst_sync_p99 = worst_sync_p99.max(percentile(&sync, 99)?);
        if !recovery.is_empty() {
            worst_recovery_p99 = worst_recovery_p99.max(percentile(&recovery, 99)?);
        }
        worst_foreground_p95 = worst_foreground_p95.max(percentile_or_zero(&foreground, 95)?);
        worst_foreground_p99 = worst_foreground_p99.max(percentile_or_zero(&foreground, 99)?);
        minimum_foreground_operations = minimum_foreground_operations.min(foreground_operations);
        worst_paired_regression_p95 =
            worst_paired_regression_p95.max(percentile(&paired_regression, 95)?);
        worst_paired_cpu_regression_p95 =
            worst_paired_cpu_regression_p95.max(percentile(&paired_cpu_regression, 95)?);
    }
    if minimum_foreground_operations == u64::MAX {
        return Err(invalid("operational report contains no candidate cases"));
    }
    let comparisons = vec![
        comparison(
            "replication_total_p95_ns",
            worst_total_p95,
            limit.replication_total_p95_ns,
        ),
        comparison(
            "replication_total_p99_ns",
            worst_total_p99,
            limit.replication_total_p99_ns,
        ),
        comparison(
            "recovery_open_p99_ns",
            worst_recovery_p99,
            limit.recovery_open_p99_ns,
        ),
        comparison(
            "durability_sync_p99_ns",
            worst_sync_p99,
            limit.durability_sync_p99_ns,
        ),
        comparison(
            "maximum_retransmitted_encoded_bytes",
            maximum_retransmitted,
            limit.maximum_retransmitted_encoded_bytes,
        ),
        comparison(
            "foreground_p95_ns",
            worst_foreground_p95,
            limit.foreground_p95_ns,
        ),
        comparison(
            "foreground_p99_ns",
            worst_foreground_p99,
            limit.foreground_p99_ns,
        ),
        minimum_comparison(
            "foreground_operations",
            minimum_foreground_operations,
            limit.minimum_foreground_operations,
        ),
        comparison(
            "write_amplification_basis_points",
            maximum_write_amplification,
            limit.maximum_write_amplification_basis_points,
        ),
        comparison(
            "candidate_p95_regression_basis_points",
            worst_paired_regression_p95,
            limit.maximum_candidate_p95_regression_basis_points,
        ),
        comparison(
            "candidate_cpu_p95_regression_basis_points",
            worst_paired_cpu_regression_p95,
            limit.maximum_candidate_cpu_p95_regression_basis_points,
        ),
    ];
    let passed = comparisons.iter().all(|value| value["passed"] == true);
    Ok(json!({
        "architecture": report.wire.architecture,
        "cache_mode": report.wire.cache_mode.name(),
        "interference_mode": report.wire.interference_mode.name(),
        "report_digest": report.digest,
        "passed": passed,
        "comparisons": comparisons,
    }))
}

fn comparison(metric: &str, actual: u64, limit: u64) -> Value {
    json!({"metric":metric, "direction":"maximum", "actual":actual, "limit":limit, "passed":actual <= limit})
}

fn minimum_comparison(metric: &str, actual: u64, limit: u64) -> Value {
    json!({"metric":metric, "direction":"minimum", "actual":actual, "limit":limit, "passed":actual >= limit})
}

fn percentile(values: &[u64], percent: usize) -> io::Result<u64> {
    if values.is_empty() || !(1..=100).contains(&percent) {
        return Err(invalid("percentile input is empty or invalid"));
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    Ok(sorted[(sorted.len() * percent).div_ceil(100) - 1])
}

fn percentile_or_zero(values: &[u64], percent: usize) -> io::Result<u64> {
    if values.is_empty() {
        Ok(0)
    } else {
        percentile(values, percent)
    }
}

fn basis_points(numerator: u64, denominator: u64) -> io::Result<u64> {
    let value = u128::from(numerator)
        .checked_mul(10_000)
        .and_then(|value| value.checked_add(u128::from(denominator) - 1))
        .map(|value| value / u128::from(denominator))
        .ok_or_else(|| invalid("basis point calculation overflows"))?;
    u64::try_from(value).map_err(invalid)
}

fn regression_basis_points(baseline: u64, candidate: u64) -> io::Result<u64> {
    if baseline == 0 {
        return Err(invalid("regression baseline is zero"));
    }
    if candidate <= baseline {
        return Ok(0);
    }
    basis_points(candidate - baseline, baseline)
}

fn read_bounded<T: for<'de> Deserialize<'de>>(
    path: &Path,
    maximum_bytes: u64,
    kind: &str,
) -> io::Result<(T, String)> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() == 0
        || metadata.len() > maximum_bytes
    {
        return Err(invalid(format!(
            "{kind} must be a nonempty bounded regular file"
        )));
    }
    let bytes = fs::read(path)?;
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let value = serde_json::from_slice(&bytes).map_err(invalid)?;
    Ok((value, digest))
}

fn require_exact_set(actual: &[String], expected: &[&str], name: &str) -> io::Result<()> {
    if actual
        .iter()
        .map(String::as_str)
        .ne(expected.iter().copied())
    {
        return Err(invalid(format!("{name} is incomplete or noncanonical")));
    }
    Ok(())
}

fn validate_revision(value: &str) -> io::Result<()> {
    if value.len() != 40 || !value.bytes().all(lower_hex) {
        return Err(invalid("source revision is not a lowercase full Git SHA-1"));
    }
    Ok(())
}

fn validate_hex_digest(value: &str) -> io::Result<()> {
    if value.len() != 64 || !value.bytes().all(lower_hex) {
        return Err(invalid("digest is not lowercase 32-byte hexadecimal"));
    }
    Ok(())
}

fn lower_hex(value: u8) -> bool {
    value.is_ascii_digit() || (b'a'..=b'f').contains(&value)
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn validate_architecture(value: &str) -> io::Result<()> {
    if !matches!(value, "x86-64" | "arm64") {
        return Err(invalid("operational architecture is unsupported"));
    }
    Ok(())
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn complete_dual_native_scenario_matrix_passes_slo_scope_only() {
        let directory = tempdir().unwrap();
        let selection_path = write_json(directory.path(), "selection.json", selection_value());
        let selection = read_selection(&selection_path).unwrap();
        let policy_path = write_json(directory.path(), "policy.json", policy_value());
        let policy = read_slo_policy(&policy_path).unwrap();
        let reports = report_suite(directory.path(), &selection, None);
        let evaluation = evaluate_operational_slo(&selection, &reports, &policy).unwrap();
        assert_eq!(evaluation["operational_slo_passed"], true);
        assert_eq!(evaluation["production_hdd_certified"], false);
        assert_eq!(evaluation["reports"].as_array().unwrap().len(), 12);
        let certification = finalize_production_hdd_certification(
            base_aggregate(&selection),
            &selection,
            &reports,
            &policy,
        )
        .unwrap();
        assert_eq!(certification["production_hdd_certified"], true);
        assert_eq!(certification["remaining_gates"], json!([]));

        let mut rejecting_policy = policy_value();
        rejecting_policy["scenario_limits"][0]["replication_total_p95_ns"] = json!(800);
        let path = write_json(directory.path(), "rejecting-policy.json", rejecting_policy);
        let rejecting_policy = read_slo_policy(&path).unwrap();
        let evaluation = evaluate_operational_slo(&selection, &reports, &rejecting_policy).unwrap();
        assert_eq!(evaluation["operational_slo_passed"], false);
        assert_eq!(evaluation["status"], "operational_slo_rejected");
        let certification = finalize_production_hdd_certification(
            base_aggregate(&selection),
            &selection,
            &reports,
            &rejecting_policy,
        )
        .unwrap();
        assert_eq!(certification["production_hdd_certified"], false);
    }

    #[test]
    fn cold_receipt_duplicate_scenario_and_missing_policy_fail_closed() {
        let directory = tempdir().unwrap();
        let selection_path = write_json(directory.path(), "selection.json", selection_value());
        let selection = read_selection(&selection_path).unwrap();

        let bad_report = report_value(
            "x86-64",
            CacheMode::Cold,
            InterferenceMode::IdleQd1,
            &selection.digest,
            "a",
        );
        let mut bad_report = bad_report;
        bad_report["cases"][0]["samples"][0]["cache"]["physical_read_sectors"] = json!(0);
        let path = write_json(directory.path(), "bad-cold.json", bad_report);
        assert!(read_operational_report(&path).is_err());

        let mut nonnative = report_value(
            "x86-64",
            CacheMode::Warm,
            InterferenceMode::IdleQd1,
            &selection.digest,
            "a",
        );
        nonnative["native_architecture"]["native"] = json!(false);
        let path = write_json(directory.path(), "nonnative.json", nonnative);
        assert!(read_operational_report(&path).is_err());

        let mut cross_compiled = report_value(
            "x86-64",
            CacheMode::Warm,
            InterferenceMode::IdleQd1,
            &selection.digest,
            "a",
        );
        cross_compiled["native_architecture"]["kernel_machine"] = json!("aarch64");
        let path = write_json(directory.path(), "cross-compiled.json", cross_compiled);
        assert!(read_operational_report(&path).is_err());

        let mut virtual_disk = report_value(
            "x86-64",
            CacheMode::Warm,
            InterferenceMode::IdleQd1,
            &selection.digest,
            "a",
        );
        virtual_disk["topology"]["devices"][0]["model"] = json!("Virtual Disk");
        let topology: LeafBlockTopology =
            serde_json::from_value(virtual_disk["topology"].clone()).unwrap();
        virtual_disk["topology_digest"] = json!(topology.canonical_digest().unwrap());
        let path = write_json(directory.path(), "virtual-disk.json", virtual_disk);
        assert!(read_operational_report(&path).is_err());

        let policy_path = write_json(directory.path(), "policy.json", policy_value());
        let policy = read_slo_policy(&policy_path).unwrap();
        let mut reports = report_suite(directory.path(), &selection, None);
        reports[11] = reports[0].clone();
        assert!(evaluate_operational_slo(&selection, &reports, &policy).is_err());

        let mut reports = report_suite(directory.path(), &selection, None);
        reports[0].wire.cases[0].page_bytes += 1;
        assert!(evaluate_operational_slo(&selection, &reports, &policy).is_err());

        let mut reports = report_suite(directory.path(), &selection, None);
        reports[0].wire.logical_package_matrix_digest = "0".repeat(64);
        assert!(evaluate_operational_slo(&selection, &reports, &policy).is_err());

        let mut incomplete = policy_value();
        incomplete["scenario_limits"].as_array_mut().unwrap().pop();
        let path = write_json(directory.path(), "incomplete-policy.json", incomplete);
        assert!(read_slo_policy(&path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn bounded_inputs_reject_symbolic_links_and_revision_drift() {
        let directory = tempdir().unwrap();
        let selection_path = write_json(directory.path(), "selection.json", selection_value());
        let link = directory.path().join("selection-link.json");
        std::os::unix::fs::symlink(&selection_path, &link).unwrap();
        assert!(read_selection(&link).is_err());

        let selection = read_selection(&selection_path).unwrap();
        let policy_path = write_json(directory.path(), "policy.json", policy_value());
        let policy = read_slo_policy(&policy_path).unwrap();
        let reports = report_suite(directory.path(), &selection, Some("b".repeat(40)));
        assert!(evaluate_operational_slo(&selection, &reports, &policy).is_err());
    }

    fn selection_value() -> Value {
        json!({
            "schema_version":1,
            "gate":"replication_hdd_candidate_selection",
            "source_revision":"a".repeat(40),
            "base_package_matrix_digest":"b".repeat(64),
            "current":{"page_bytes":65536,"requested_codec":"raw"},
            "candidate":{"page_bytes":1048576,"requested_codec":"adaptive_lz4_fast"},
            "datasets":DATASETS,
            "arms":ARMS,
            "samples_per_case":MIN_SAMPLES,
            "decoded_package_bytes":MIN_LOGICAL_BYTES,
            "include_maximum_atomic_record":true,
            "selection_algorithm":"paired_matrix_v1"
        })
    }

    fn report_suite(
        directory: &Path,
        selection: &SelectionEvidence,
        revision: Option<String>,
    ) -> Vec<OperationalEvidence> {
        let mut reports = Vec::new();
        for (architecture, topology) in [("x86-64", "c"), ("arm64", "d")] {
            for cache in CacheMode::ALL {
                for interference in InterferenceMode::ALL {
                    let mut value = report_value(
                        architecture,
                        cache,
                        interference,
                        &selection.digest,
                        topology,
                    );
                    if let Some(revision) = &revision {
                        value["source_revision"] = json!(revision);
                    }
                    let name = format!(
                        "{architecture}-{}-{}.json",
                        cache.name(),
                        interference.name()
                    );
                    let path = write_json(directory, &name, value);
                    reports.push(read_operational_report(&path).unwrap());
                }
            }
        }
        reports
    }

    fn report_value(
        architecture: &str,
        cache: CacheMode,
        interference: InterferenceMode,
        selection_digest: &str,
        topology_seed: &str,
    ) -> Value {
        let topology = LeafBlockTopology {
            mount_major_minor: Some("8:1".into()),
            devices: vec![super::super::block_device::LeafBlockDevice {
                name: format!("sd{topology_seed}"),
                rotational: Some(true),
                model: Some(format!("Physical HDD {topology_seed}")),
                logical_block_bytes: Some(512),
            }],
        };
        let topology_digest = topology.canonical_digest().unwrap();
        let raw_architecture = if architecture == "x86-64" {
            "x86_64"
        } else {
            "aarch64"
        };
        let mut cases = Vec::new();
        for variant in VARIANTS {
            for dataset in DATASETS {
                for arm in ARMS {
                    let mut samples = Vec::new();
                    for ordinal in 0..MIN_SAMPLES {
                        let foreground = if interference == InterferenceMode::IdleQd1 {
                            json!({
                                "elapsed_ns":0,"operations":0,"errors":0,"deadline_misses":0,
                                "latency_ns":[],"correctness_digest":"e".repeat(64),
                                "result_rows":0,"source_calls":0,"source_bytes":0,"pages":0,
                                "extents":0,"first_commit_seq":0,"last_commit_seq":0
                            })
                        } else if interference == InterferenceMode::ForegroundQueryRead {
                            json!({
                                "elapsed_ns":1000,"operations":1,"errors":0,"deadline_misses":0,
                                "latency_ns":[100],"correctness_digest":"e".repeat(64),
                                "result_rows":1,"source_calls":1,"source_bytes":1,"pages":1,
                                "extents":1,"first_commit_seq":0,"last_commit_seq":0
                            })
                        } else {
                            json!({
                                "elapsed_ns":1000,"operations":1,"errors":0,"deadline_misses":0,
                                "latency_ns":[100],"correctness_digest":"e".repeat(64),
                                "result_rows":0,"source_calls":0,"source_bytes":0,"pages":0,
                                "extents":0,"first_commit_seq":1,"last_commit_seq":1
                            })
                        };
                        let recovery = matches!(
                            arm,
                            "resume_25" | "resume_50" | "resume_75" | "resume_unledgered_tail"
                        );
                        samples.push(json!({
                            "ordinal":ordinal,
                            "cache":{
                                "controller":cache.controller(),"success":true,"sequence":ordinal + 1,
                                "prepared_bytes":MIN_LOGICAL_BYTES,
                                "physical_read_sectors":if cache == CacheMode::Cold {1} else {0},
                                "boot_id_digest":"b".repeat(64),"content_digest":"c".repeat(64)
                            },
                            "replication":{
                                "total_ns":if variant == "candidate" {900} else {1000},
                                "recovery_open_ns":if recovery {100} else {0},
                                "durability_sync_ns":100,
                                "retransmitted_encoded_bytes":if arm == "resume_unledgered_tail" {1024} else {0},
                                "thread_cpu_ns":if variant == "candidate" {450} else {500},
                                "thread_run_delay_ns":10,"thread_timeslices":1,
                                "process_read_bytes":MIN_LOGICAL_BYTES,
                                "process_write_bytes":MIN_LOGICAL_BYTES
                            },
                            "foreground":foreground
                        }));
                    }
                    cases.push(json!({
                        "variant":variant,"dataset":dataset,"arm":arm,
                        "page_bytes":if variant == "candidate" {1048576} else {65536},
                        "requested_codec":if variant == "candidate" {"adaptive_lz4_fast"} else {"raw"},
                        "logical_payload_bytes":MIN_LOGICAL_BYTES,
                        "encoded_payload_bytes":MIN_LOGICAL_BYTES,
                        "samples":samples
                    }));
                }
            }
        }
        json!({
            "schema_version":1,"gate":"replication_hdd_operational_scenario",
            "status":"scenario_completed","evidence_class":"native_physical_hdd_operational",
            "source_revision":"a".repeat(40),"source_dirty":false,
            "architecture":architecture,"selection_digest":selection_digest,
            "native_architecture":{
                "native":true,"normalized_target":architecture,
                "normalized_kernel":architecture,"normalized_rust_host":architecture,
                "target":raw_architecture,"kernel_machine":raw_architecture,
                "rust_host":format!("{raw_architecture}-unknown-linux-gnu")
            },
            "host_exclusive":true,
            "filesystem":"ext4","topology":topology,"topology_digest":topology_digest,
            "logical_package_matrix_digest":"f".repeat(64),
            "cache_mode":cache.name(),"interference_mode":interference.name(),
            "physical_rejections":[],"platform_rejections":[],"correctness_rejections":[],
            "cases":cases
        })
    }

    fn policy_value() -> Value {
        let mut limits = Vec::new();
        for cache in CacheMode::ALL {
            for interference in InterferenceMode::ALL {
                let idle = interference == InterferenceMode::IdleQd1;
                limits.push(json!({
                    "cache_mode":cache.name(),"interference_mode":interference.name(),
                    "replication_total_p95_ns":2000,"replication_total_p99_ns":2000,
                    "recovery_open_p99_ns":1000,"durability_sync_p99_ns":1000,
                    "maximum_retransmitted_encoded_bytes":2048,
                    "foreground_p95_ns":if idle {0} else {1000},
                    "foreground_p99_ns":if idle {0} else {1000},
                    "minimum_foreground_operations":if idle {0} else {1},
                    "maximum_write_amplification_basis_points":20_000,
                    "maximum_candidate_p95_regression_basis_points":500,
                    "maximum_candidate_cpu_p95_regression_basis_points":500
                }));
            }
        }
        json!({
            "schema_version":1,"gate":"replication_hdd_deployment_slo","policy_id":"test-policy",
            "allowed_cache_controllers":["warm_verified_preread_v1","linux_drop_caches_v1"],
            "scenario_limits":limits
        })
    }

    fn base_aggregate(selection: &SelectionEvidence) -> Value {
        json!({
            "schema_version":1,
            "gate":"replication_resumable_hdd_dual_native",
            "status":"dual_native_component_passed",
            "source_revision":selection.source_revision,
            "package_matrix_digest":selection.base_package_matrix_digest,
            "artifact_interchange":{"status":"bidirectional_consumption_passed"},
            "production_hdd_certified":false,
            "remaining_gates":[
                "separate controlled warm and cold cache reports",
                "idle QD1, foreground query-read and checkpoint-write interference reports",
                "configured deployment SLO threshold evaluation"
            ]
        })
    }

    fn write_json(directory: &Path, name: &str, value: Value) -> std::path::PathBuf {
        let path = directory.join(name);
        fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        path
    }
}
