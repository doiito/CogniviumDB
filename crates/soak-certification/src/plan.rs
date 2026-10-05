use cognivium_common::Result;

use crate::error::{invalid, limit};
use crate::wire;

pub const PLAN_FORMAT_MAJOR: u16 = crate::formats::PLAN.major();
pub const PLAN_FORMAT_MINOR: u16 = crate::formats::PLAN
    .minor()
    .expect("plan has a minor version");
pub const NANOS_PER_HOUR: u64 = 3_600_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CertificationTier {
    Smoke = 0,
    Initial24h = 1,
    Candidate7d = 2,
    Production30d = 3,
}

impl CertificationTier {
    pub const fn required_active_ns(self) -> u64 {
        match self {
            Self::Smoke => 0,
            Self::Initial24h => 24 * NANOS_PER_HOUR,
            Self::Candidate7d => 7 * 24 * NANOS_PER_HOUR,
            Self::Production30d => 30 * 24 * NANOS_PER_HOUR,
        }
    }

    pub(crate) fn from_tag(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Smoke),
            1 => Ok(Self::Initial24h),
            2 => Ok(Self::Candidate7d),
            3 => Ok(Self::Production30d),
            _ => Err(invalid("unknown soak certification tier")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Architecture {
    X86_64 = 1,
    Aarch64 = 2,
}

impl Architecture {
    pub const fn current() -> Option<Self> {
        #[cfg(target_arch = "x86_64")]
        {
            Some(Self::X86_64)
        }
        #[cfg(target_arch = "aarch64")]
        {
            Some(Self::Aarch64)
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            None
        }
    }

    pub(crate) fn from_tag(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::X86_64),
            2 => Ok(Self::Aarch64),
            _ => Err(invalid("unknown soak architecture")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlLimits {
    pub max_events: u64,
    pub max_attempts_per_event: u32,
    pub max_control_bytes: u64,
    pub max_diagnostic_bytes: u64,
}

impl ControlLimits {
    pub fn max_authority_records(self) -> Result<u64> {
        self.max_events
            .checked_add(
                self.max_diagnostic_bytes / crate::diagnostic_wire::DIAGNOSTIC_BYTES as u64,
            )
            .ok_or_else(|| limit("soak authority record bound overflows"))
    }

    pub fn max_request_bytes(self) -> Result<u64> {
        self.max_events
            .checked_mul(crate::protocol_wire::REQUEST_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(self.max_diagnostic_bytes))
            .ok_or_else(|| limit("soak request byte bound overflows"))
    }

    pub fn max_request_records(self) -> Result<u64> {
        self.max_request_bytes()?
            .checked_div(crate::protocol_wire::REQUEST_BYTES as u64)
            .ok_or_else(|| limit("soak request record bound is invalid"))
    }

    pub fn validate(self) -> Result<Self> {
        if self.max_events == 0 || self.max_events > 10_000_000 {
            return Err(limit("soak max_events must be in 1..=10,000,000"));
        }
        if self.max_attempts_per_event == 0 || self.max_attempts_per_event > 1_024 {
            return Err(limit("soak max_attempts_per_event must be in 1..=1,024"));
        }
        let event_bytes = self
            .max_events
            .checked_mul(wire::EVENT_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(self.max_diagnostic_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_request_bytes().ok()?))
            .and_then(|bytes| {
                bytes.checked_add(
                    wire::PLAN_BYTES as u64
                        + crate::workload_wire::WORKLOAD_BYTES as u64
                        + crate::authority_state_wire::AUTHORITY_STATE_BYTES as u64 * 2
                        + 64,
                )
            })
            .ok_or_else(|| limit("soak event byte bound overflows"))?;
        if self.max_control_bytes < event_bytes
            || self.max_control_bytes > 128 * 1_024 * 1_024 * 1_024
        {
            return Err(limit(
                "soak max_control_bytes does not cover events, requests, diagnostics, or exceeds 128 GiB",
            ));
        }
        if self.max_diagnostic_bytes < crate::diagnostic_wire::DIAGNOSTIC_BYTES as u64
            || !self
                .max_diagnostic_bytes
                .is_multiple_of(crate::diagnostic_wire::DIAGNOSTIC_BYTES as u64)
            || self.max_diagnostic_bytes > self.max_control_bytes
        {
            return Err(limit(
                "soak diagnostic byte limit is not a bounded whole-record capacity",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthorityStatePolicy {
    pub max_tail_records: u64,
    pub full_rescan_records: u64,
    pub full_rescan_active_ns: u64,
}

impl AuthorityStatePolicy {
    pub fn validate(self, limits: ControlLimits) -> Result<Self> {
        let maximum = limits.max_authority_records()?;
        if self.max_tail_records == 0
            || self.max_tail_records > maximum
            || self.full_rescan_records == 0
            || self.full_rescan_records > maximum
            || self.full_rescan_active_ns == 0
        {
            return Err(limit(
                "soak authority state policy is zero or exceeds the plan",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CoverageMinimums {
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

impl CoverageMinimums {
    pub(crate) fn any(self) -> bool {
        self.as_array().iter().any(|value| *value != 0)
    }

    pub(crate) const fn as_array(self) -> [u64; 12] {
        [
            self.ingest,
            self.query,
            self.historical_query,
            self.graph_query,
            self.memory_operation,
            self.checkpoint,
            self.verify,
            self.backup,
            self.restore,
            self.index_operation,
            self.process_restart,
            self.fault_recovery,
        ]
    }

    pub(crate) fn from_array(values: [u64; 12]) -> Self {
        Self {
            ingest: values[0],
            query: values[1],
            historical_query: values[2],
            graph_query: values[3],
            memory_operation: values[4],
            checkpoint: values[5],
            verify: values[6],
            backup: values[7],
            restore: values[8],
            index_operation: values[9],
            process_restart: values[10],
            fault_recovery: values[11],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoakPlan {
    pub run_id: [u8; 16],
    pub revision: [u8; 32],
    pub revision_bytes: u8,
    pub dirty: bool,
    pub architecture: Architecture,
    pub tier: CertificationTier,
    pub seed: u64,
    pub window_target_ns: u64,
    pub max_window_gap_ns: u64,
    pub min_windows: u64,
    pub expected_formats_digest: [u8; 32],
    pub workload_digest: [u8; 32],
    pub database_config_digest: [u8; 32],
    pub limits: ControlLimits,
    pub authority_state: AuthorityStatePolicy,
    pub coverage: CoverageMinimums,
}

impl SoakPlan {
    pub fn parse_revision(value: &str) -> Result<([u8; 32], u8)> {
        wire::parse_revision_hex(value)
    }

    pub fn validate(&self) -> Result<()> {
        if self.run_id == [0; 16] {
            return Err(invalid("soak run ID is zero"));
        }
        if !matches!(self.revision_bytes, 20 | 32)
            || self.revision[..self.revision_bytes as usize]
                .iter()
                .all(|value| *value == 0)
            || self.revision[self.revision_bytes as usize..]
                .iter()
                .any(|value| *value != 0)
        {
            return Err(invalid("soak revision digest is not canonical"));
        }
        if self.expected_formats_digest == [0; 32] {
            return Err(invalid("soak expected format set digest is zero"));
        }
        if self.workload_digest == [0; 32] || self.database_config_digest == [0; 32] {
            return Err(invalid(
                "soak workload or database configuration digest is zero",
            ));
        }
        if self.window_target_ns == 0 || self.max_window_gap_ns < self.window_target_ns {
            return Err(invalid("soak window duration or maximum gap is invalid"));
        }
        if self.min_windows == 0 || self.min_windows > self.limits.max_events {
            return Err(invalid("soak minimum window count is invalid"));
        }
        self.limits.validate()?;
        self.authority_state.validate(self.limits)?;
        if self.tier != CertificationTier::Smoke {
            if self.dirty {
                return Err(invalid(
                    "non-smoke soak certification requires a clean revision",
                ));
            }
            if !self.coverage.any() {
                return Err(invalid(
                    "non-smoke soak certification requires coverage minima",
                ));
            }
            let planned = self
                .window_target_ns
                .checked_mul(self.min_windows)
                .ok_or_else(|| limit("soak planned active duration overflows"))?;
            if planned < self.tier.required_active_ns() {
                return Err(invalid(
                    "soak window plan cannot reach the selected certification tier",
                ));
            }
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        self.validate()?;
        Ok(*blake3::hash(&wire::encode_plan(self)?).as_bytes())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        wire::encode_plan(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        wire::decode_plan(bytes)
    }
}
