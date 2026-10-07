//! Bounded, data-free receipts; missing observations are never treated as zero.
use cognivium_common::MemoryUsage;
use cognivium_index_runtime::ExternalBuildMetricsSnapshot;
use cognivium_resource_governor::ResourceGovernorSnapshot;
use cogniviumdb::engine::{LearnedSparseInferenceSnapshot, MetricsSnapshot};
use serde::Serialize;

use crate::paired_samples::{Arm, Sample};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Stage {
    Restore,
    Open,
    SourceVerify,
    Build,
    ResultVerify,
    Close,
}

pub(super) const STAGES: [Stage; 6] = [
    Stage::Restore,
    Stage::Open,
    Stage::SourceVerify,
    Stage::Build,
    Stage::ResultVerify,
    Stage::Close,
];

#[derive(Debug, Clone, Copy, Serialize)]
pub(super) struct WorkCounters {
    pub commit_seq: u64,
    pub external: ExternalBuildMetricsSnapshot,
    pub inference: Option<LearnedSparseInferenceSnapshot>,
    pub memory: MemoryUsage,
}

impl From<MetricsSnapshot> for WorkCounters {
    fn from(value: MetricsSnapshot) -> Self {
        Self {
            commit_seq: value.commit_seq,
            external: value.index_external_build,
            inference: value.learned_sparse_inference,
            memory: value.resource_governor.retained_memory,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Failure {
    pub stage: Stage,
    pub code: String,
}

impl Failure {
    pub fn new(stage: Stage, code: &str) -> Self {
        Self {
            stage,
            code: if !code.is_empty()
                && code.len() <= 96
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
            {
                code.to_owned()
            } else {
                "SPARSE_PAIR_INVALID_ERROR_CODE".into()
            },
        }
    }

    pub fn database(stage: Stage, error: &cogniviumdb::Error) -> Self {
        use cogniviumdb::Error;
        let code = match error {
            Error::Io(_) => "IO_ERROR",
            Error::Serialization(_) => "SERIALIZATION_ERROR",
            Error::AlreadyOpen(_) => "ALREADY_OPEN",
            Error::IncompatibleFormat(_) => "INCOMPATIBLE_FORMAT",
            Error::Corruption { .. } => "CORRUPTION",
            Error::InvalidInput(_) => "INVALID_INPUT",
            Error::NotFound => "NOT_FOUND",
            Error::Conflict(_) => "CONFLICT",
            Error::CodedConflict { code, .. }
            | Error::Backpressure { code, .. }
            | Error::RecoveryRequired { code, .. } => code,
            Error::Unauthorized => "UNAUTHORIZED",
            Error::Forbidden => "FORBIDDEN",
            Error::DeadlineExceeded => "DEADLINE_EXCEEDED",
        };
        Self::new(stage, code)
    }
}

#[derive(Debug, Serialize)]
pub(super) struct ArmReceipt {
    pub pair: u16,
    pub arm: &'static str,
    pub series_identity: [u8; 32],
    pub pair_identity: [u8; 32],
    pub sparse_config_digest: [u8; 32],
    pub runtime_config_digest: [u8; 32],
    pub completed: Vec<Stage>,
    pub current: Stage,
    pub build_elapsed_nanos: Option<u64>,
    pub before: Option<WorkCounters>,
    pub after: Option<WorkCounters>,
    pub close: Option<ResourceGovernorSnapshot>,
    pub failure: Option<Failure>,
    pub diagnostic_failure: Option<Failure>,
    pub close_failure: Option<Failure>,
}

impl ArmReceipt {
    pub fn new(sample: Sample, config: [u8; 32], runtime: [u8; 32]) -> Self {
        Self {
            pair: sample.pair,
            arm: sample.arm.name(),
            series_identity: sample.series_identity,
            pair_identity: sample.pair_identity,
            sparse_config_digest: config,
            runtime_config_digest: runtime,
            completed: Vec::with_capacity(STAGES.len()),
            current: Stage::Restore,
            build_elapsed_nanos: None,
            before: None,
            after: None,
            close: None,
            failure: None,
            diagnostic_failure: None,
            close_failure: None,
        }
    }

    pub fn passed(&self) -> bool {
        self.functional_passed() && self.wall_passed()
    }

    pub fn wall_passed(&self) -> bool {
        super::policy::build_wall_passed(self.build_elapsed_nanos)
    }

    pub fn functional_passed(&self) -> bool {
        self.failure.is_none()
            && self.diagnostic_failure.is_none()
            && self.close_failure.is_none()
            && self.completed == STAGES
            && self.current == Stage::Close
            && self.build_elapsed_nanos.is_some()
            && self.valid_counts()
            && self.close.as_ref().is_some_and(resources_zero)
    }

    fn valid_counts(&self) -> bool {
        let (Some(first), Some(last)) = (self.before, self.after) else {
            return false;
        };
        let arm = match self.arm {
            "disabled" => Arm::Disabled,
            "recovery-populated" => Arm::Reuse,
            _ => return false,
        };
        verify_counts(&first, &last, arm).is_ok()
    }

    pub fn sample(&self) -> Result<Sample, Failure> {
        let arm = match self.arm {
            "disabled" => Arm::Disabled,
            "recovery-populated" => Arm::Reuse,
            _ => return Err(Failure::new(self.current, "SPARSE_PAIR_ARM")),
        };
        Ok(Sample {
            pair: self.pair,
            arm,
            series_identity: self.series_identity,
            pair_identity: self.pair_identity,
            passed: self.passed(),
        })
    }
}

pub(super) fn resources_zero(value: &ResourceGovernorSnapshot) -> bool {
    value.retained_memory.used == 0
        && value.device_io.inflight_operations == 0
        && value.device_io.inflight_bytes == 0
        && value.device_io.capacity.reserved_bytes == 0
        && value
            .device_io
            .classes
            .values()
            .all(|class| class.queued == 0)
}

pub(super) fn verify_counts(
    before: &WorkCounters,
    after: &WorkCounters,
    arm: Arm,
) -> Result<(), Failure> {
    require(
        before.commit_seq == 1495
            && after.commit_seq == 1496
            && before.memory.limit == 4 * 1024 * 1024 * 1024
            && after.memory.limit == before.memory.limit
            && after.external.source_pull_errors_total == before.external.source_pull_errors_total
            && after
                .external
                .source_pull_records_total
                .checked_sub(before.external.source_pull_records_total)
                == Some(256),
        Stage::ResultVerify,
        "SPARSE_PAIR_SOURCE_COUNTS",
    )?;
    let (Some(first), Some(last)) = (before.inference, after.inference) else {
        return Err(Failure::new(
            Stage::ResultVerify,
            "SPARSE_PAIR_INFERENCE_MISSING",
        ));
    };
    require(
        first.document_reuse.enabled == (arm == Arm::Reuse)
            && last.document_reuse.enabled == first.document_reuse.enabled
            && (arm == Arm::Disabled
                || last.document_reuse.document_hits > first.document_reuse.document_hits),
        Stage::ResultVerify,
        "SPARSE_PAIR_REUSE_COUNTS",
    )
}

fn require(condition: bool, stage: Stage, code: &'static str) -> Result<(), Failure> {
    condition
        .then_some(())
        .ok_or_else(|| Failure::new(stage, code))
}
