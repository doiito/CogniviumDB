//! Strict construction and atomic publication of one HDD operational report.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use cognivium_common::Digest;
use cognivium_replication_local::hdd_benchmark::HddArm;
use rustix::fs::RenameFlags;
use serde::{Deserialize, Serialize};

use super::environment::OperationalEnvironmentEvidence;
use super::scenario::ScenarioSampleReceipt;
use crate::{Error, Result};
use cognivium_testkit::benchmark::replication_hdd_operational::SelectionEvidence;

const MIN_SAMPLES: usize = 30;
const MIN_LOGICAL_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_REPORT_BYTES: usize = 512 * 1024 * 1024;
const MAX_LATENCY_NS: u64 = 86_400_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalCacheMode {
    Warm,
    Cold,
}

impl OperationalCacheMode {
    pub const fn controller(self) -> &'static str {
        match self {
            Self::Warm => "warm_verified_preread_v1",
            Self::Cold => "linux_drop_caches_v1",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalInterferenceMode {
    IdleQd1,
    ForegroundQueryRead,
    CheckpointWrite,
}

impl OperationalInterferenceMode {
    const fn workload(self) -> &'static str {
        match self {
            Self::IdleQd1 => "idle_qd1_v1",
            Self::ForegroundQueryRead => "foreground_query_read_v1",
            Self::CheckpointWrite => "checkpoint_write_v1",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalVariant {
    Current,
    Candidate,
}

impl OperationalVariant {
    pub const ALL: [Self; 2] = [Self::Current, Self::Candidate];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Candidate => "candidate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalDataset {
    LowEntropy,
    Mixed,
    HighEntropy,
}

impl OperationalDataset {
    pub const ALL: [Self; 3] = [Self::LowEntropy, Self::Mixed, Self::HighEntropy];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::LowEntropy => "low_entropy",
            Self::Mixed => "mixed",
            Self::HighEntropy => "high_entropy",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationalConfiguration {
    page_bytes: u64,
    requested_codec: String,
}

impl OperationalConfiguration {
    pub fn new(page_bytes: u64, requested_codec: impl Into<String>) -> Result<Self> {
        let value = Self {
            page_bytes,
            requested_codec: requested_codec.into(),
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<()> {
        if !(16_384..=67_108_880).contains(&self.page_bytes)
            || !matches!(
                self.requested_codec.as_str(),
                "raw" | "adaptive_lz4_fast" | "adaptive_zstd_level1"
            )
        {
            return Err(invalid("operational configuration is unsupported"));
        }
        Ok(())
    }

    pub const fn page_bytes(&self) -> u64 {
        self.page_bytes
    }

    pub fn requested_codec(&self) -> &str {
        &self.requested_codec
    }
}

#[derive(Debug, Clone)]
pub struct OperationalReportPlan {
    source_revision: String,
    environment: OperationalEnvironmentEvidence,
    selection_digest: String,
    logical_package_matrix_digest: String,
    cache_mode: OperationalCacheMode,
    interference_mode: OperationalInterferenceMode,
    current: OperationalConfiguration,
    candidate: OperationalConfiguration,
    samples_per_case: usize,
    logical_payload_bytes: u64,
}

impl OperationalReportPlan {
    pub fn from_selection(
        selection: &SelectionEvidence,
        environment: OperationalEnvironmentEvidence,
        logical_package_matrix_digest: impl Into<String>,
        cache_mode: OperationalCacheMode,
        interference_mode: OperationalInterferenceMode,
    ) -> Result<Self> {
        let value = Self {
            source_revision: selection.source_revision().into(),
            environment,
            selection_digest: selection.digest().into(),
            logical_package_matrix_digest: logical_package_matrix_digest.into(),
            cache_mode,
            interference_mode,
            current: OperationalConfiguration::new(
                selection.current_page_bytes(),
                selection.current_requested_codec(),
            )?,
            candidate: OperationalConfiguration::new(
                selection.candidate_page_bytes(),
                selection.candidate_requested_codec(),
            )?,
            samples_per_case: selection.samples_per_case(),
            logical_payload_bytes: selection.decoded_package_bytes(),
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<()> {
        validate_revision(&self.source_revision)?;
        self.environment.native().require_native()?;
        for digest in [&self.selection_digest, &self.logical_package_matrix_digest] {
            validate_hex(digest)?;
        }
        validate_hex(self.environment.topology_digest())?;
        self.current.validate()?;
        self.candidate.validate()?;
        if self.samples_per_case < MIN_SAMPLES || self.logical_payload_bytes < MIN_LOGICAL_BYTES {
            return Err(invalid(
                "operational report coverage is below its hard gate",
            ));
        }
        Ok(())
    }

    fn configuration(&self, variant: OperationalVariant) -> &OperationalConfiguration {
        match variant {
            OperationalVariant::Current => &self.current,
            OperationalVariant::Candidate => &self.candidate,
        }
    }
}

#[derive(Debug)]
pub struct OperationalReportBuilder {
    plan: OperationalReportPlan,
    cases: BTreeMap<CaseKey, CaseAccumulator>,
}

impl OperationalReportBuilder {
    pub fn new(plan: OperationalReportPlan) -> Result<Self> {
        plan.validate()?;
        Ok(Self {
            plan,
            cases: BTreeMap::new(),
        })
    }

    pub fn push_sample(
        &mut self,
        variant: OperationalVariant,
        dataset: OperationalDataset,
        arm: HddArm,
        encoded_payload_bytes: u64,
        receipt: ScenarioSampleReceipt,
    ) -> Result<()> {
        if encoded_payload_bytes == 0 || encoded_payload_bytes > self.plan.logical_payload_bytes {
            return Err(invalid(
                "encoded payload bytes are outside the logical package bound",
            ));
        }
        validate_sample(
            self.plan.cache_mode,
            self.plan.interference_mode,
            arm,
            encoded_payload_bytes,
            &receipt,
        )?;
        let key = CaseKey {
            variant,
            dataset,
            arm,
        };
        let case = self.cases.entry(key).or_insert_with(|| CaseAccumulator {
            encoded_payload_bytes,
            samples: Vec::with_capacity(self.plan.samples_per_case),
        });
        if case.encoded_payload_bytes != encoded_payload_bytes
            || case.samples.len() >= self.plan.samples_per_case
        {
            return Err(invalid(
                "operational case payload changed or has too many samples",
            ));
        }
        let ordinal = case.samples.len();
        case.samples.push(sample_wire(ordinal, receipt));
        Ok(())
    }

    pub(crate) const fn samples_per_case(&self) -> usize {
        self.plan.samples_per_case
    }

    pub(crate) fn require_configuration(
        &self,
        variant: OperationalVariant,
        configuration: &OperationalConfiguration,
    ) -> Result<()> {
        if self.plan.configuration(variant) != configuration {
            return Err(invalid(
                "operational package configuration differs from the report plan",
            ));
        }
        Ok(())
    }

    pub(crate) fn require_same_mount(&self, path: &Path) -> Result<()> {
        self.plan.environment.require_same_mount(path)
    }

    pub fn build_json(&self) -> Result<serde_json::Value> {
        let wire = self.build_wire()?;
        serde_json::to_value(wire).map_err(Error::from)
    }

    pub fn write_create_new(&self, output: &Path) -> Result<Digest> {
        let wire = self.build_wire()?;
        let mut encoded = BoundedVec::new(MAX_REPORT_BYTES);
        serde_json::to_writer(&mut encoded, &wire)?;
        encoded.write_all(b"\n")?;
        publish_create_new(output, &encoded.bytes)?;
        Ok(Digest::blake3(&encoded.bytes))
    }

    fn build_wire(&self) -> Result<OperationalWire<'_>> {
        let expected_cases =
            OperationalVariant::ALL.len() * OperationalDataset::ALL.len() * HddArm::ALL.len();
        if self.cases.len() != expected_cases {
            return Err(invalid("operational report case matrix is incomplete"));
        }
        let mut cases = Vec::with_capacity(expected_cases);
        for variant in OperationalVariant::ALL {
            for dataset in OperationalDataset::ALL {
                for arm in HddArm::ALL {
                    let key = CaseKey {
                        variant,
                        dataset,
                        arm,
                    };
                    let case = self
                        .cases
                        .get(&key)
                        .ok_or_else(|| invalid("operational report case matrix has a gap"))?;
                    if case.samples.len() != self.plan.samples_per_case {
                        return Err(invalid(
                            "operational report case has an incomplete sample sequence",
                        ));
                    }
                    let configuration = self.plan.configuration(variant);
                    cases.push(OperationalCaseWire {
                        variant: variant.name(),
                        dataset: dataset.name(),
                        arm: arm.name(),
                        page_bytes: configuration.page_bytes,
                        requested_codec: &configuration.requested_codec,
                        logical_payload_bytes: self.plan.logical_payload_bytes,
                        encoded_payload_bytes: case.encoded_payload_bytes,
                        samples: &case.samples,
                    });
                }
            }
        }
        Ok(OperationalWire {
            schema_version: 1,
            gate: "replication_hdd_operational_scenario",
            status: "scenario_completed",
            evidence_class: "native_physical_hdd_operational",
            source_revision: &self.plan.source_revision,
            source_dirty: false,
            architecture: &self.plan.environment.native().normalized_target,
            native_architecture: NativeArchitectureWire {
                native: true,
                target: &self.plan.environment.native().target,
                kernel_machine: &self.plan.environment.native().kernel_machine,
                rust_host: &self.plan.environment.native().rust_host,
                normalized_target: &self.plan.environment.native().normalized_target,
                normalized_kernel: &self.plan.environment.native().normalized_kernel,
                normalized_rust_host: &self.plan.environment.native().normalized_rust_host,
            },
            host_exclusive: true,
            selection_digest: &self.plan.selection_digest,
            filesystem: self.plan.environment.filesystem(),
            topology: self.plan.environment.topology(),
            topology_digest: self.plan.environment.topology_digest(),
            logical_package_matrix_digest: &self.plan.logical_package_matrix_digest,
            cache_mode: self.plan.cache_mode,
            interference_mode: self.plan.interference_mode,
            physical_rejections: [],
            platform_rejections: [],
            correctness_rejections: [],
            cases,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct CaseKey {
    variant: OperationalVariant,
    dataset: OperationalDataset,
    arm: HddArm,
}

#[derive(Debug)]
struct CaseAccumulator {
    encoded_payload_bytes: u64,
    samples: Vec<OperationalSampleWire>,
}

#[derive(Debug, Serialize)]
struct OperationalWire<'a> {
    schema_version: u16,
    gate: &'static str,
    status: &'static str,
    evidence_class: &'static str,
    source_revision: &'a str,
    source_dirty: bool,
    architecture: &'a str,
    native_architecture: NativeArchitectureWire<'a>,
    host_exclusive: bool,
    selection_digest: &'a str,
    filesystem: &'a str,
    topology: &'a cognivium_testkit::benchmark::block_device::LeafBlockTopology,
    topology_digest: &'a str,
    logical_package_matrix_digest: &'a str,
    cache_mode: OperationalCacheMode,
    interference_mode: OperationalInterferenceMode,
    physical_rejections: [String; 0],
    platform_rejections: [String; 0],
    correctness_rejections: [String; 0],
    cases: Vec<OperationalCaseWire<'a>>,
}

#[derive(Debug, Serialize)]
struct NativeArchitectureWire<'a> {
    native: bool,
    target: &'a str,
    kernel_machine: &'a str,
    rust_host: &'a str,
    normalized_target: &'a str,
    normalized_kernel: &'a str,
    normalized_rust_host: &'a str,
}

#[derive(Debug, Serialize)]
struct OperationalCaseWire<'a> {
    variant: &'static str,
    dataset: &'static str,
    arm: &'static str,
    page_bytes: u64,
    requested_codec: &'a str,
    logical_payload_bytes: u64,
    encoded_payload_bytes: u64,
    samples: &'a [OperationalSampleWire],
}

#[derive(Debug, Serialize)]
struct OperationalSampleWire {
    ordinal: usize,
    cache: CacheReceiptWire,
    replication: ReplicationMeasurementWire,
    foreground: ForegroundMeasurementWire,
}

#[derive(Debug, Serialize)]
struct CacheReceiptWire {
    controller: &'static str,
    success: bool,
    sequence: u64,
    prepared_bytes: u64,
    physical_read_sectors: u64,
    boot_id_digest: String,
    content_digest: String,
}

#[derive(Debug, Serialize)]
struct ReplicationMeasurementWire {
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

#[derive(Debug, Serialize)]
struct ForegroundMeasurementWire {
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

fn sample_wire(ordinal: usize, receipt: ScenarioSampleReceipt) -> OperationalSampleWire {
    OperationalSampleWire {
        ordinal,
        cache: CacheReceiptWire {
            controller: receipt.cache.controller,
            success: receipt.cache.success,
            sequence: receipt.cache.sequence,
            prepared_bytes: receipt.cache.prepared_bytes,
            physical_read_sectors: receipt.cache.physical_read_sectors,
            boot_id_digest: receipt.cache.boot_id_digest.value,
            content_digest: receipt.cache.content_digest.value,
        },
        replication: ReplicationMeasurementWire {
            total_ns: receipt.replication.total_ns,
            recovery_open_ns: receipt.replication.recovery_open_ns.unwrap_or(0),
            durability_sync_ns: receipt.replication.durability_sync_ns(),
            retransmitted_encoded_bytes: receipt.replication.retransmitted_encoded_bytes,
            thread_cpu_ns: receipt.replication.thread_cpu_ns,
            thread_run_delay_ns: receipt.replication.thread_run_delay_ns,
            thread_timeslices: receipt.replication.thread_timeslices,
            process_read_bytes: receipt.replication.process_read_bytes,
            process_write_bytes: receipt.replication.process_write_bytes,
        },
        foreground: ForegroundMeasurementWire {
            elapsed_ns: receipt.foreground.elapsed_ns,
            operations: receipt.foreground.operations,
            errors: receipt.foreground.errors,
            deadline_misses: receipt.foreground.deadline_misses,
            latency_ns: receipt.foreground.latency_ns,
            correctness_digest: receipt.foreground.correctness_digest.value,
            result_rows: receipt.foreground.result_rows,
            source_calls: receipt.foreground.source_calls,
            source_bytes: receipt.foreground.source_bytes,
            pages: receipt.foreground.pages,
            extents: receipt.foreground.extents,
            first_commit_seq: receipt.foreground.first_commit_seq.unwrap_or(0),
            last_commit_seq: receipt.foreground.last_commit_seq.unwrap_or(0),
        },
    }
}

fn validate_sample(
    cache_mode: OperationalCacheMode,
    interference_mode: OperationalInterferenceMode,
    arm: HddArm,
    encoded_payload_bytes: u64,
    receipt: &ScenarioSampleReceipt,
) -> Result<()> {
    if !receipt.cache.success
        || receipt.cache.controller != cache_mode.controller()
        || receipt.cache.sequence == 0
        || receipt.cache.prepared_bytes != encoded_payload_bytes
        || validate_hex(&receipt.cache.boot_id_digest.value).is_err()
        || validate_hex(&receipt.cache.content_digest.value).is_err()
        || (cache_mode == OperationalCacheMode::Cold && receipt.cache.physical_read_sectors == 0)
        || receipt.replication.total_ns == 0
        || receipt.replication.total_ns > MAX_LATENCY_NS
        || receipt.replication.durability_sync_ns() == 0
        || receipt.replication.durability_sync_ns() > receipt.replication.total_ns
        || receipt.replication.thread_cpu_ns > MAX_LATENCY_NS
        || receipt.replication.process_write_bytes == 0
    {
        return Err(invalid("operational sample measurements are invalid"));
    }
    let recovery = arm.split_numerator().is_some();
    if recovery != receipt.replication.recovery_open_ns.is_some()
        || recovery != receipt.replication.recovery_verified_pages.is_some()
        || (arm == HddArm::ResumeUnledgeredTail)
            != (receipt.replication.retransmitted_encoded_bytes > 0)
    {
        return Err(invalid(
            "operational recovery receipt disagrees with its arm",
        ));
    }
    validate_hex(&receipt.foreground.correctness_digest.value)?;
    if receipt.foreground.workload != interference_mode.workload() {
        return Err(invalid(
            "foreground receipt has the wrong workload identity",
        ));
    }
    match interference_mode {
        OperationalInterferenceMode::IdleQd1 => {
            if receipt.foreground.elapsed_ns != 0
                || receipt.foreground.operations != 0
                || receipt.foreground.errors != 0
                || receipt.foreground.deadline_misses != 0
                || !receipt.foreground.latency_ns.is_empty()
                || receipt.foreground.result_rows != 0
                || receipt.foreground.source_calls != 0
                || receipt.foreground.source_bytes != 0
                || receipt.foreground.pages != 0
                || receipt.foreground.extents != 0
                || receipt.foreground.first_commit_seq.is_some()
                || receipt.foreground.last_commit_seq.is_some()
            {
                return Err(invalid("idle receipt contains foreground work"));
            }
        }
        OperationalInterferenceMode::ForegroundQueryRead
        | OperationalInterferenceMode::CheckpointWrite => {
            if receipt.foreground.elapsed_ns == 0
                || receipt.foreground.operations == 0
                || receipt.foreground.errors != 0
                || receipt.foreground.deadline_misses != 0
                || usize::try_from(receipt.foreground.operations).ok()
                    != Some(receipt.foreground.latency_ns.len())
                || receipt
                    .foreground
                    .latency_ns
                    .iter()
                    .any(|value| *value == 0 || *value > MAX_LATENCY_NS)
            {
                return Err(invalid("foreground receipt is invalid"));
            }
        }
    }
    match interference_mode {
        OperationalInterferenceMode::ForegroundQueryRead => {
            if receipt.foreground.result_rows == 0
                || receipt.foreground.first_commit_seq.is_some()
                || receipt.foreground.last_commit_seq.is_some()
            {
                return Err(invalid("query workload receipt is invalid"));
            }
        }
        OperationalInterferenceMode::CheckpointWrite => {
            if receipt.foreground.result_rows != 0
                || receipt.foreground.source_calls != 0
                || receipt.foreground.source_bytes != 0
                || receipt.foreground.pages != 0
                || receipt.foreground.extents != 0
                || receipt.foreground.first_commit_seq.is_none()
                || receipt.foreground.last_commit_seq < receipt.foreground.first_commit_seq
            {
                return Err(invalid("checkpoint workload receipt is invalid"));
            }
        }
        OperationalInterferenceMode::IdleQd1 => {}
    }
    Ok(())
}

fn publish_create_new(output: &Path, bytes: &[u8]) -> Result<()> {
    let parent = output
        .parent()
        .ok_or_else(|| invalid("operational report output has no parent"))?
        .canonicalize()?;
    if parent.starts_with("/tmp") || parent.starts_with("/dev/shm") {
        return Err(invalid(
            "operational report output must use persistent storage",
        ));
    }
    let name = output
        .file_name()
        .ok_or_else(|| invalid("operational report output has no filename"))?;
    if output.parent().and_then(|value| value.canonicalize().ok()) != Some(parent.clone()) {
        return Err(invalid("operational report output parent changed"));
    }
    let temporary_name = format!(".{}.{}.next", name.to_string_lossy(), uuid::Uuid::now_v7());
    let temporary_path = parent.join(&temporary_name);
    let mut cleanup = TemporaryGuard::new(temporary_path.clone());
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary_path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    let directory = File::open(&parent)?;
    #[cfg(target_os = "linux")]
    rustix::fs::renameat_with(
        &directory,
        temporary_name.as_str(),
        &directory,
        name,
        RenameFlags::NOREPLACE,
    )
    .map_err(io::Error::from)?;
    #[cfg(not(target_os = "linux"))]
    return Err(invalid("operational report publication requires Linux"));
    cleanup.disarm();
    directory.sync_all()?;
    Ok(())
}

#[derive(Debug)]
struct TemporaryGuard {
    path: std::path::PathBuf,
    armed: bool,
}

impl TemporaryGuard {
    fn new(path: std::path::PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TemporaryGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Debug)]
struct BoundedVec {
    bytes: Vec<u8>,
    maximum: usize,
}

impl BoundedVec {
    fn new(maximum: usize) -> Self {
        Self {
            bytes: Vec::new(),
            maximum,
        }
    }
}

impl Write for BoundedVec {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|value| *value <= self.maximum)
            .ok_or_else(|| io::Error::other("operational report exceeds its hard byte bound"))?;
        self.bytes
            .try_reserve(next.saturating_sub(self.bytes.capacity()))
            .map_err(io::Error::other)?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn validate_revision(value: &str) -> Result<()> {
    if value.len() != 40 || !value.bytes().all(lower_hex) {
        return Err(invalid("source revision is not a lowercase full Git SHA-1"));
    }
    Ok(())
}

fn validate_hex(value: &str) -> Result<()> {
    if value.len() != 64 || !value.bytes().all(lower_hex) {
        return Err(invalid("digest is not lowercase 32-byte hexadecimal"));
    }
    Ok(())
}

fn lower_hex(value: u8) -> bool {
    value.is_ascii_digit() || (b'a'..=b'f').contains(&value)
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use cognivium_replication_local::{
        DownloadStage, DownloadStageEvent, hdd_benchmark::HddArmReceipt,
    };

    use crate::hdd_benchmark::cache::CacheReceipt;
    use crate::hdd_benchmark::foreground::ForegroundReceipt;

    #[test]
    fn complete_matrix_is_canonical_and_accepted_by_the_strict_reader() {
        let builder = complete_builder();
        let value = builder.build_json().unwrap();
        assert_eq!(value["cases"].as_array().unwrap().len(), 36);
        assert_eq!(value["cases"][0]["variant"], "current");
        assert_eq!(value["cases"][18]["variant"], "candidate");

        let directory = tempfile::tempdir_in("target").unwrap();
        let output = directory.path().join("report.json");
        let digest = builder.write_create_new(&output).unwrap();
        assert_eq!(digest.algorithm, "blake3");
        cognivium_testkit::benchmark::replication_hdd_operational::read_operational_report(&output)
            .unwrap();
        let original = fs::read(&output).unwrap();
        assert!(builder.write_create_new(&output).is_err());
        assert_eq!(fs::read(&output).unwrap(), original);
    }

    #[test]
    fn incomplete_matrix_and_encoded_cache_mismatch_fail_closed() {
        let mut builder = OperationalReportBuilder::new(plan()).unwrap();
        assert!(builder.build_json().is_err());
        let mut receipt = sample(HddArm::FinalSync, MIN_LOGICAL_BYTES / 2, 1);
        receipt.cache.prepared_bytes += 1;
        assert!(
            builder
                .push_sample(
                    OperationalVariant::Current,
                    OperationalDataset::LowEntropy,
                    HddArm::FinalSync,
                    MIN_LOGICAL_BYTES / 2,
                    receipt,
                )
                .is_err()
        );
    }

    fn complete_builder() -> OperationalReportBuilder {
        let mut builder = OperationalReportBuilder::new(plan()).unwrap();
        for variant in OperationalVariant::ALL {
            for dataset in OperationalDataset::ALL {
                for arm in HddArm::ALL {
                    for ordinal in 0..MIN_SAMPLES {
                        builder
                            .push_sample(
                                variant,
                                dataset,
                                arm,
                                MIN_LOGICAL_BYTES / 2,
                                sample(arm, MIN_LOGICAL_BYTES / 2, ordinal as u64 + 1),
                            )
                            .unwrap();
                    }
                }
            }
        }
        builder
    }

    fn plan() -> OperationalReportPlan {
        OperationalReportPlan {
            source_revision: "a".repeat(40),
            environment: OperationalEnvironmentEvidence::synthetic("x86-64"),
            selection_digest: "b".repeat(64),
            logical_package_matrix_digest: "d".repeat(64),
            cache_mode: OperationalCacheMode::Warm,
            interference_mode: OperationalInterferenceMode::IdleQd1,
            current: OperationalConfiguration::new(65_536, "raw").unwrap(),
            candidate: OperationalConfiguration::new(65_536, "adaptive_lz4_fast").unwrap(),
            samples_per_case: MIN_SAMPLES,
            logical_payload_bytes: MIN_LOGICAL_BYTES,
        }
    }

    fn sample(arm: HddArm, encoded_bytes: u64, sequence: u64) -> ScenarioSampleReceipt {
        let mut stage_events = BTreeMap::new();
        stage_events.insert(
            DownloadStage::FinalPayloadSync,
            vec![DownloadStageEvent {
                stage: DownloadStage::FinalPayloadSync,
                elapsed_nanos: 100,
                bytes: encoded_bytes,
                success: true,
            }],
        );
        let recovery = arm.split_numerator().is_some();
        ScenarioSampleReceipt {
            cache: CacheReceipt {
                controller: "warm_verified_preread_v1",
                success: true,
                sequence,
                prepared_bytes: encoded_bytes,
                physical_read_sectors: 0,
                boot_id_digest: Digest::blake3(b"boot"),
                content_digest: Digest::blake3(b"content"),
            },
            foreground: ForegroundReceipt {
                workload: "idle_qd1_v1",
                elapsed_ns: 0,
                operations: 0,
                errors: 0,
                deadline_misses: 0,
                latency_ns: Vec::new(),
                correctness_digest: Digest::blake3(b"idle"),
                result_rows: 0,
                source_calls: 0,
                source_bytes: 0,
                pages: 0,
                extents: 0,
                first_commit_seq: None,
                last_commit_seq: None,
            },
            replication: HddArmReceipt {
                total_ns: 1_000,
                verify_ns: 10,
                thread_cpu_ns: 500,
                thread_run_delay_ns: 0,
                thread_timeslices: 1,
                process_read_bytes: encoded_bytes,
                process_write_bytes: encoded_bytes,
                recovery_open_ns: recovery.then_some(50),
                recovery_verified_pages: recovery.then_some(1),
                retransmitted_encoded_bytes: if arm == HddArm::ResumeUnledgeredTail {
                    4096
                } else {
                    0
                },
                stage_events,
            },
        }
    }
}
