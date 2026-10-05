use std::fmt;

use cognivium_common::Result;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{corrupt, invalid, limit};

pub const MAX_REPORT_BYTES: usize = crate::formats::FINAL_REPORT.maximum_bytes();
const REPORT_SCHEMA: &str = "cognivium-soak-final-report";
const REPORT_MAJOR: u16 = crate::formats::FINAL_REPORT.major();
const REPORT_MINOR: u16 = crate::formats::FINAL_REPORT
    .minor()
    .expect("report has a minor version");
const REPORT_SEAL_DOMAIN: &[u8] = b"cognivium-soak-final-report-v1-1";
const MAX_EVIDENCE_STRING_BYTES: usize = 512;
const MAX_LEAF_DEVICES: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hex32(pub(crate) [u8; 32]);

impl Hex32 {
    pub const fn new(value: [u8; 32]) -> Self {
        Self(value)
    }

    pub const fn into_inner(self) -> [u8; 32] {
        self.0
    }
}

impl fmt::Debug for Hex32 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&encode_hex(&self.0))
    }
}

impl Serialize for Hex32 {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&encode_hex(&self.0))
    }
}

impl<'de> Deserialize<'de> for Hex32 {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(HexVisitor::<32>).map(Self)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hex16(pub(crate) [u8; 16]);

impl Hex16 {
    pub const fn new(value: [u8; 16]) -> Self {
        Self(value)
    }

    pub const fn into_inner(self) -> [u8; 16] {
        self.0
    }
}

impl fmt::Debug for Hex16 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&encode_hex(&self.0))
    }
}

impl Serialize for Hex16 {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&encode_hex(&self.0))
    }
}

impl<'de> Deserialize<'de> for Hex16 {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(HexVisitor::<16>).map(Self)
    }
}

struct HexVisitor<const N: usize>;

impl<const N: usize> Visitor<'_> for HexVisitor<N> {
    type Value = [u8; N];

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "exactly {} lowercase hexadecimal characters",
            N * 2
        )
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        decode_hex::<N>(value).map_err(E::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RootRole {
    Control,
    Database,
    Backup,
    Restore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageTopologyStatus {
    Complete,
    NotBlockDevice,
    Unavailable,
    Ambiguous,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafDeviceEvidence {
    pub major_minor: String,
    pub model: String,
    pub rotational: Option<bool>,
    pub logical_block_bytes: Option<u64>,
    pub virtual_device: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootStorageEvidence {
    pub role: RootRole,
    pub canonical_path_digest: Hex32,
    pub filesystem: String,
    pub mount_source: String,
    pub mount_major_minor: String,
    pub read_only: bool,
    pub volatile: bool,
    pub topology_status: StorageTopologyStatus,
    pub leaf_devices: Vec<LeafDeviceEvidence>,
    pub physical_media_verified: bool,
    pub physical_io_available: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildEvidence {
    pub package_rust_version: String,
    pub rustc_release: String,
    pub rustc_host: String,
    pub rustc_commit: Option<String>,
    pub source_revision: Option<String>,
    pub source_dirty: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeEvidence {
    pub os_id: String,
    pub os_version_id: String,
    pub kernel_release: String,
    pub kernel_machine: String,
    pub compile_target_arch: String,
    pub native_execution: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalReportEnvironment {
    pub build: BuildEvidence,
    pub runtime: RuntimeEvidence,
    pub roots: Vec<RootStorageEvidence>,
    pub profile_production_ready: bool,
}

impl FinalReportEnvironment {
    pub fn validate(&self) -> Result<()> {
        for value in [
            &self.build.package_rust_version,
            &self.build.rustc_release,
            &self.build.rustc_host,
            &self.runtime.os_id,
            &self.runtime.os_version_id,
            &self.runtime.kernel_release,
            &self.runtime.kernel_machine,
            &self.runtime.compile_target_arch,
        ] {
            validate_string(value, false)?;
        }
        for value in [
            self.build.rustc_commit.as_deref(),
            self.build.source_revision.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            validate_string(value, false)?;
        }
        if self.roots.len() != 4
            || self.roots.iter().map(|root| root.role).ne([
                RootRole::Control,
                RootRole::Database,
                RootRole::Backup,
                RootRole::Restore,
            ])
        {
            return Err(invalid(
                "soak report environment must contain four ordered root roles",
            ));
        }
        for root in &self.roots {
            if root.canonical_path_digest.0 == [0; 32] {
                return Err(invalid("soak report root path digest is zero"));
            }
            validate_string(&root.filesystem, false)?;
            validate_string(&root.mount_source, false)?;
            validate_major_minor(&root.mount_major_minor)?;
            if root.leaf_devices.len() > MAX_LEAF_DEVICES {
                return Err(limit("soak report has too many leaf devices"));
            }
            let mut previous = None;
            for leaf in &root.leaf_devices {
                validate_major_minor(&leaf.major_minor)?;
                validate_string(&leaf.model, true)?;
                if leaf.logical_block_bytes == Some(0)
                    || previous.is_some_and(|value: &str| value >= leaf.major_minor.as_str())
                {
                    return Err(invalid(
                        "soak report leaf devices are invalid or not strictly ordered",
                    ));
                }
                previous = Some(leaf.major_minor.as_str());
            }
            if root.topology_status == StorageTopologyStatus::Complete
                && root.leaf_devices.is_empty()
            {
                return Err(invalid("complete storage topology has no leaf device"));
            }
            if root.topology_status != StorageTopologyStatus::Complete
                && !root.leaf_devices.is_empty()
            {
                return Err(invalid(
                    "incomplete storage topology contains authoritative leaf devices",
                ));
            }
            if root.physical_media_verified
                && (root.topology_status != StorageTopologyStatus::Complete
                    || root.leaf_devices.iter().any(|leaf| leaf.virtual_device))
            {
                return Err(invalid(
                    "physical media claim disagrees with storage topology evidence",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportBlocker {
    SmokeTier,
    DirtyRevision,
    BuildRevisionUnverified,
    BuildRevisionMismatch,
    NonNativeExecution,
    VolatileRoot,
    StorageTopologyUnverified,
    PhysicalMediaUnverified,
    PhysicalIoUnavailable,
    ProfileNotProduction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationEvidence {
    pub ingest: u64,
    pub query: u64,
    pub historical_query: u64,
    pub graph_query: u64,
    pub memory_operation: u64,
    pub checkpoint: u64,
    pub verify: u64,
    pub backup: u64,
    pub restore: u64,
    pub index_operation: u64,
    pub process_restart: u64,
    pub fault_recovery: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DistributionEvidence {
    pub algorithm: String,
    pub maximum_relative_bucket_width_ppm: u32,
    pub count: u64,
    pub minimum_ns: u64,
    pub maximum_ns: u64,
    pub sum_ns: u64,
    pub p50_upper_ns: u64,
    pub p95_upper_ns: u64,
    pub p99_upper_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationLatencyEvidence {
    pub algorithm: String,
    pub maximum_relative_bucket_width_ppm: u32,
    pub query: Option<DistributionEvidence>,
    pub write: Option<DistributionEvidence>,
    pub maintenance: Option<DistributionEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimingEvidence {
    pub started_unix_ms: u64,
    pub finished_unix_ms: u64,
    pub active_ns: u64,
    pub maximum_gap_ns: u64,
    pub window_active_ns: DistributionEvidence,
    pub operation_latency: OperationLatencyEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceEvidence {
    pub peak_rss_bytes: u64,
    pub database_first_bytes: u64,
    pub database_final_bytes: u64,
    pub database_peak_bytes: u64,
    pub control_first_bytes: u64,
    pub control_final_bytes: u64,
    pub control_peak_bytes: u64,
    pub wal_first_bytes: u64,
    pub wal_final_bytes: u64,
    pub wal_peak_bytes: u64,
    pub artifact_first_bytes: u64,
    pub artifact_final_bytes: u64,
    pub artifact_peak_bytes: u64,
    pub maintenance_debt_first_bytes: u64,
    pub maintenance_debt_final_bytes: u64,
    pub maintenance_debt_peak_bytes: u64,
    pub logical_read_bytes: u64,
    pub logical_write_bytes: u64,
    pub backend_read_bytes: u64,
    pub backend_write_bytes: u64,
    pub physical_read_bytes: u64,
    pub physical_write_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureEvidence {
    pub diagnostic_count: u64,
    pub request_publication: u64,
    pub worker_spawn: u64,
    pub worker_wait: u64,
    pub worker_timeout: u64,
    pub worker_exit: u64,
    pub receipt_read: u64,
    pub receipt_decode: u64,
    pub receipt_validation: u64,
    pub event_publication: u64,
    pub timeout_count: u64,
    pub exit_count: u64,
    pub signal_count: u64,
    pub stderr_truncated_count: u64,
    pub error_chain_digest: Hex32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegrityEvidence {
    pub event_count: u64,
    pub final_event_digest: Hex32,
    pub diagnostic_count: u64,
    pub final_diagnostic_digest: Hex32,
    pub final_database_head: u64,
    pub database_identity_digest: Hex32,
    pub result_distribution_chain_digest: Hex32,
    pub degradation_mask: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleEvidence {
    pub final_window_full_verify: bool,
    pub backup_operations: u64,
    pub restore_operations: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunEvidence {
    pub run_id: Hex16,
    pub plan_digest: Hex32,
    pub workload_digest: Hex32,
    pub database_config_digest: Hex32,
    pub expected_formats_digest: Hex32,
    pub source_revision: String,
    pub dirty: bool,
    pub architecture: String,
    pub tier: String,
    pub profile: String,
    pub min_windows: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportVerdict {
    pub aggregate_decision: String,
    pub scope: String,
    pub certified: bool,
    pub blockers: Vec<ReportBlocker>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalReportBody {
    pub run: RunEvidence,
    pub timing: TimingEvidence,
    pub operations: OperationEvidence,
    pub coverage_minimums: OperationEvidence,
    pub coverage_bits: u64,
    pub resources: ResourceEvidence,
    pub failures: FailureEvidence,
    pub integrity: IntegrityEvidence,
    pub lifecycle: LifecycleEvidence,
    pub environment: FinalReportEnvironment,
    pub verdict: ReportVerdict,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FinalReportEnvelope {
    schema: String,
    major: u16,
    minor: u16,
    body: FinalReportBody,
    body_blake3: Hex32,
    seal_blake3: Hex32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedFinalReport {
    envelope: FinalReportEnvelope,
    bytes: Vec<u8>,
    digest: [u8; 32],
}

impl VerifiedFinalReport {
    pub(crate) fn encode(body: FinalReportBody) -> Result<Self> {
        validate_body(&body)?;
        let body_bytes = serde_json::to_vec(&body)
            .map_err(|error| corrupt(format!("encode soak report body: {error}")))?;
        let body_digest = *blake3::hash(&body_bytes).as_bytes();
        let seal = report_seal(&body_bytes);
        let envelope = FinalReportEnvelope {
            schema: REPORT_SCHEMA.to_owned(),
            major: REPORT_MAJOR,
            minor: REPORT_MINOR,
            body,
            body_blake3: Hex32(body_digest),
            seal_blake3: Hex32(seal),
        };
        let bytes = encode_envelope(&envelope)?;
        let digest = *blake3::hash(&bytes).as_bytes();
        Ok(Self {
            envelope,
            bytes,
            digest,
        })
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() || bytes.len() > MAX_REPORT_BYTES || bytes.last() != Some(&b'\n') {
            return Err(corrupt("soak final report length or newline is invalid"));
        }
        let envelope: FinalReportEnvelope = serde_json::from_slice(&bytes[..bytes.len() - 1])
            .map_err(|error| corrupt(format!("decode soak final report: {error}")))?;
        if envelope.schema != REPORT_SCHEMA
            || envelope.major != REPORT_MAJOR
            || envelope.minor != REPORT_MINOR
        {
            return Err(corrupt("soak final report schema version is unknown"));
        }
        validate_body(&envelope.body)
            .map_err(|_| corrupt("soak final report semantic body is invalid"))?;
        let body_bytes = serde_json::to_vec(&envelope.body)
            .map_err(|error| corrupt(format!("re-encode soak report body: {error}")))?;
        if envelope.body_blake3.0 != *blake3::hash(&body_bytes).as_bytes()
            || envelope.seal_blake3.0 != report_seal(&body_bytes)
        {
            return Err(corrupt("soak final report digest or seal is invalid"));
        }
        let canonical = encode_envelope(&envelope)?;
        if canonical != bytes {
            return Err(corrupt("soak final report JSON is not canonical"));
        }
        Ok(Self {
            envelope,
            bytes: bytes.to_vec(),
            digest: *blake3::hash(bytes).as_bytes(),
        })
    }

    pub const fn body(&self) -> &FinalReportBody {
        &self.envelope.body
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportStatus {
    Unsealed,
    Pending {
        digest: [u8; 32],
        complete: bool,
    },
    Sealed {
        digest: [u8; 32],
        cleanup_pending: bool,
        certified: bool,
    },
}

fn validate_body(body: &FinalReportBody) -> Result<()> {
    body.environment.validate()?;
    for value in [
        &body.run.source_revision,
        &body.run.architecture,
        &body.run.tier,
        &body.run.profile,
        &body.verdict.aggregate_decision,
        &body.verdict.scope,
        &body.timing.window_active_ns.algorithm,
        &body.timing.operation_latency.algorithm,
    ] {
        validate_string(value, false)?;
    }
    if body.run.run_id.0 == [0; 16]
        || body.run.plan_digest.0 == [0; 32]
        || body.run.workload_digest.0 == [0; 32]
        || body.run.database_config_digest.0 == [0; 32]
        || body.run.expected_formats_digest.0 == [0; 32]
        || body.run.min_windows == 0
        || body.timing.started_unix_ms == 0
        || body.timing.finished_unix_ms < body.timing.started_unix_ms
        || body.timing.active_ns == 0
        || body.integrity.event_count == 0
        || body.integrity.final_event_digest.0 == [0; 32]
        || body.integrity.database_identity_digest.0 == [0; 32]
        || !body.lifecycle.final_window_full_verify
    {
        return Err(invalid("soak final report has an invalid required fact"));
    }
    let distribution = &body.timing.window_active_ns;
    if distribution.count != body.integrity.event_count || !valid_distribution(distribution) {
        return Err(invalid("soak final report distribution is invalid"));
    }
    validate_operation_latency(&body.timing.operation_latency, &body.operations)?;
    if body.failures.diagnostic_count != body.integrity.diagnostic_count
        || body.verdict.certified != body.verdict.blockers.is_empty()
        || !strictly_sorted(&body.verdict.blockers)
    {
        return Err(invalid("soak final report verdict is noncanonical"));
    }
    Ok(())
}

fn validate_operation_latency(
    latency: &OperationLatencyEvidence,
    operations: &OperationEvidence,
) -> Result<()> {
    if latency.algorithm != crate::LATENCY_ALGORITHM
        || latency.maximum_relative_bucket_width_ppm
            != crate::LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM
    {
        return Err(invalid("soak operation latency algorithm is invalid"));
    }
    let query = operations
        .query
        .checked_add(operations.historical_query)
        .and_then(|count| count.checked_add(operations.graph_query))
        .ok_or_else(|| limit("soak report query latency count overflows"))?;
    let write = operations
        .ingest
        .checked_add(operations.memory_operation)
        .ok_or_else(|| limit("soak report write latency count overflows"))?;
    let maintenance = [
        operations.checkpoint,
        operations.verify,
        operations.backup,
        operations.restore,
        operations.index_operation,
        operations.fault_recovery,
    ]
    .into_iter()
    .try_fold(0_u64, |total, count| total.checked_add(count))
    .ok_or_else(|| limit("soak report maintenance latency count overflows"))?;
    for (distribution, expected) in [
        (&latency.query, query),
        (&latency.write, write),
        (&latency.maintenance, maintenance),
    ] {
        match (distribution, expected) {
            (None, 0) => {}
            (Some(value), count)
                if count != 0
                    && value.count == count
                    && value.algorithm == latency.algorithm
                    && value.maximum_relative_bucket_width_ppm
                        == latency.maximum_relative_bucket_width_ppm
                    && valid_distribution(value) => {}
            _ => {
                return Err(invalid(
                    "soak operation latency distribution is noncanonical",
                ));
            }
        }
    }
    Ok(())
}

fn valid_distribution(value: &DistributionEvidence) -> bool {
    value.count != 0
        && value.minimum_ns != 0
        && value.maximum_ns >= value.minimum_ns
        && u128::from(value.sum_ns) >= u128::from(value.count) * u128::from(value.minimum_ns)
        && u128::from(value.sum_ns) <= u128::from(value.count) * u128::from(value.maximum_ns)
        && (value.minimum_ns..=value.maximum_ns).contains(&value.p50_upper_ns)
        && (value.p50_upper_ns..=value.maximum_ns).contains(&value.p95_upper_ns)
        && (value.p95_upper_ns..=value.maximum_ns).contains(&value.p99_upper_ns)
        && value.maximum_relative_bucket_width_ppm != 0
}

fn encode_envelope(envelope: &FinalReportEnvelope) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(envelope)
        .map_err(|error| corrupt(format!("encode soak final report: {error}")))?;
    bytes.push(b'\n');
    if bytes.len() > MAX_REPORT_BYTES {
        return Err(limit("soak final report exceeds 128 KiB"));
    }
    Ok(bytes)
}

fn report_seal(body: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(REPORT_SEAL_DOMAIN);
    hasher.update(&REPORT_MAJOR.to_le_bytes());
    hasher.update(&REPORT_MINOR.to_le_bytes());
    hasher.update(&(body.len() as u64).to_le_bytes());
    hasher.update(body);
    *hasher.finalize().as_bytes()
}

fn validate_string(value: &str, allow_empty: bool) -> Result<()> {
    if (!allow_empty && value.is_empty())
        || value.len() > MAX_EVIDENCE_STRING_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(invalid("soak report evidence string is invalid"));
    }
    Ok(())
}

fn validate_major_minor(value: &str) -> Result<()> {
    let Some((major, minor)) = value.split_once(':') else {
        return Err(invalid("soak report device identity is invalid"));
    };
    if major.is_empty()
        || minor.is_empty()
        || !major.bytes().all(|value| value.is_ascii_digit())
        || !minor.bytes().all(|value| value.is_ascii_digit())
    {
        return Err(invalid("soak report device identity is invalid"));
    }
    Ok(())
}

fn strictly_sorted<T: Ord>(values: &[T]) -> bool {
    values.windows(2).all(|pair| pair[0] < pair[1])
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}

fn decode_hex<const N: usize>(value: &str) -> std::result::Result<[u8; N], &'static str> {
    if value.len() != N * 2 {
        return Err("hexadecimal value has the wrong length");
    }
    let mut output = [0_u8; N];
    for (slot, pair) in output
        .iter_mut()
        .zip(value.as_bytes().as_chunks::<2>().0.iter())
    {
        *slot = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Ok(output)
}

fn nibble(value: u8) -> std::result::Result<u8, &'static str> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err("hexadecimal value is not canonical lowercase"),
    }
}
