use cognivium_common::Result;

use crate::error::{corrupt, invalid};
use crate::latency::OperationLatencySet;
use crate::plan::SoakPlan;
use crate::wire;
use crate::workload::{KNOWN_DEGRADATION_MASK, WorkloadPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OperationCounts {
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

impl OperationCounts {
    pub const fn as_array(self) -> [u64; 12] {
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

    pub(crate) fn any(self) -> bool {
        self.as_array().iter().any(|value| *value != 0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResourceObservation {
    pub peak_rss_bytes: u64,
    pub database_bytes: u64,
    pub control_bytes: u64,
    pub wal_bytes: u64,
    pub artifact_bytes: u64,
    pub maintenance_debt_bytes: u64,
    pub logical_read_bytes: u64,
    pub logical_write_bytes: u64,
    pub backend_read_bytes: u64,
    pub backend_write_bytes: u64,
    pub physical_read_bytes: u64,
    pub physical_write_bytes: u64,
}

impl ResourceObservation {
    pub(crate) const fn as_array(self) -> [u64; 12] {
        [
            self.peak_rss_bytes,
            self.database_bytes,
            self.control_bytes,
            self.wal_bytes,
            self.artifact_bytes,
            self.maintenance_debt_bytes,
            self.logical_read_bytes,
            self.logical_write_bytes,
            self.backend_read_bytes,
            self.backend_write_bytes,
            self.physical_read_bytes,
            self.physical_write_bytes,
        ]
    }

    pub(crate) fn from_array(values: [u64; 12]) -> Self {
        Self {
            peak_rss_bytes: values[0],
            database_bytes: values[1],
            control_bytes: values[2],
            wal_bytes: values[3],
            artifact_bytes: values[4],
            maintenance_debt_bytes: values[5],
            logical_read_bytes: values[6],
            logical_write_bytes: values[7],
            backend_read_bytes: values[8],
            backend_write_bytes: values[9],
            physical_read_bytes: values[10],
            physical_write_bytes: values[11],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Coverage(pub u64);

impl Coverage {
    pub const INGEST: u64 = 1 << 0;
    pub const QUERY: u64 = 1 << 1;
    pub const HISTORICAL_QUERY: u64 = 1 << 2;
    pub const GRAPH_QUERY: u64 = 1 << 3;
    pub const MEMORY: u64 = 1 << 4;
    pub const CHECKPOINT: u64 = 1 << 5;
    pub const VERIFY: u64 = 1 << 6;
    pub const BACKUP: u64 = 1 << 7;
    pub const RESTORE: u64 = 1 << 8;
    pub const INDEX: u64 = 1 << 9;
    pub const PROCESS_RESTART: u64 = 1 << 10;
    pub const FAULT_RECOVERY: u64 = 1 << 11;
    pub const KNOWN_MASK: u64 = (1 << 12) - 1;

    pub fn from_counts(counts: OperationCounts) -> Self {
        let mut bits = 0_u64;
        for (index, count) in counts.as_array().into_iter().enumerate() {
            if count != 0 {
                bits |= 1_u64 << index;
            }
        }
        Self(bits)
    }

    pub(crate) fn validate(self, counts: OperationCounts) -> Result<()> {
        if self.0 & !Self::KNOWN_MASK != 0 || self != Self::from_counts(counts) {
            return Err(invalid(
                "soak event coverage is noncanonical or disagrees with counts",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoakEvent {
    pub run_id: [u8; 16],
    pub plan_digest: [u8; 32],
    pub sequence: u64,
    pub previous_event_digest: [u8; 32],
    pub attempt: u32,
    pub database_head_before: u64,
    pub database_head_after: u64,
    pub started_unix_ms: u64,
    pub finished_unix_ms: u64,
    pub active_ns: u64,
    pub preceding_gap_ns: u64,
    pub operations: OperationCounts,
    pub operation_latency: OperationLatencySet,
    pub resources: ResourceObservation,
    pub coverage: Coverage,
    pub request_digest: [u8; 32],
    pub oracle_digest: [u8; 32],
    pub metrics_digest: [u8; 32],
    pub database_identity_digest: [u8; 32],
    pub result_distribution_digest: [u8; 32],
    pub degradation_mask: u64,
}

impl SoakEvent {
    pub fn validate(&self, plan: &SoakPlan) -> Result<()> {
        plan.validate()?;
        if self.run_id != plan.run_id || self.plan_digest != plan.digest()? {
            return Err(invalid("soak event belongs to another plan"));
        }
        if self.sequence >= plan.limits.max_events {
            return Err(invalid("soak event sequence exceeds the plan"));
        }
        if self.attempt == 0 || self.attempt > plan.limits.max_attempts_per_event {
            return Err(invalid("soak event attempt exceeds the plan"));
        }
        if (self.sequence == 0) != (self.previous_event_digest == [0; 32]) {
            return Err(invalid(
                "soak genesis or successor event has an invalid previous digest",
            ));
        }
        if self.database_head_after < self.database_head_before {
            return Err(invalid("soak database head regressed"));
        }
        if self.started_unix_ms == 0
            || self.finished_unix_ms < self.started_unix_ms
            || self.active_ns == 0
            || self.preceding_gap_ns > plan.max_window_gap_ns
        {
            return Err(invalid("soak event time fields are invalid"));
        }
        if !self.operations.any() {
            return Err(invalid("soak event contains no operations"));
        }
        self.coverage.validate(self.operations)?;
        self.operation_latency.validate_against(self.operations)?;
        if self.request_digest == [0; 32]
            || self.oracle_digest == [0; 32]
            || self.metrics_digest == [0; 32]
            || self.database_identity_digest == [0; 32]
            || self.result_distribution_digest == [0; 32]
            || self.degradation_mask & !KNOWN_DEGRADATION_MASK != 0
        {
            return Err(invalid("soak event semantic evidence is invalid"));
        }
        if self.resources.control_bytes > plan.limits.max_control_bytes {
            return Err(invalid("soak event reports excessive control bytes"));
        }
        Ok(())
    }

    pub fn validate_for_workload(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        self.validate(plan)?;
        workload.validate_for_plan(plan)?;
        let maximum_active_ns = workload
            .window_deadline_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| invalid("soak workload window duration overflows"))?;
        if self.operations != workload.expected_operation_counts(self.sequence)?
            || self.active_ns > maximum_active_ns
        {
            return Err(invalid(
                "soak event operations or duration disagree with the workload",
            ));
        }
        self.operation_latency.validate_maximum(maximum_active_ns)?;
        if self.degradation_mask & !workload.allowed_degradation_mask != 0 {
            return Err(invalid(
                "soak event reports a degradation forbidden by the workload",
            ));
        }
        Ok(())
    }

    pub fn encode(&self, plan: &SoakPlan) -> Result<Vec<u8>> {
        self.validate(plan)?;
        wire::encode_event(self)
    }

    pub fn decode(plan: &SoakPlan, bytes: &[u8]) -> Result<VerifiedEvent> {
        let (event, digest) = wire::decode_event(bytes)?;
        event
            .validate(plan)
            .map_err(|_| corrupt("soak event semantic contract is invalid"))?;
        Ok(VerifiedEvent { event, digest })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedEvent {
    event: SoakEvent,
    digest: [u8; 32],
}

impl VerifiedEvent {
    pub const fn event(&self) -> &SoakEvent {
        &self.event
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}
