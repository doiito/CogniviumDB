use cognivium_common::Result;

use crate::error::{corrupt, invalid, limit};
use crate::{
    Coverage, OperationCounts, OperationLatencySet, ResourceObservation, SoakPlan, WorkloadPlan,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowRequest {
    pub run_id: [u8; 16],
    pub plan_digest: [u8; 32],
    pub workload_digest: [u8; 32],
    pub database_config_digest: [u8; 32],
    pub sequence: u64,
    pub attempt: u32,
    pub previous_event_digest: [u8; 32],
    pub expected_database_head: Option<u64>,
    pub expected_database_identity_digest: Option<[u8; 32]>,
    pub window_seed: u64,
    pub issued_unix_ms: u64,
    pub deadline_unix_ms: u64,
}

impl WindowRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        sequence: u64,
        attempt: u32,
        previous_event_digest: [u8; 32],
        expected_database_head: Option<u64>,
        expected_database_identity_digest: Option<[u8; 32]>,
        issued_unix_ms: u64,
    ) -> Result<Self> {
        workload.validate_for_plan(plan)?;
        let deadline_unix_ms = issued_unix_ms
            .checked_add(workload.window_deadline_ms)
            .ok_or_else(|| limit("soak window deadline overflows"))?;
        let request = Self {
            run_id: plan.run_id,
            plan_digest: plan.digest()?,
            workload_digest: plan.workload_digest,
            database_config_digest: plan.database_config_digest,
            sequence,
            attempt,
            previous_event_digest,
            expected_database_head,
            expected_database_identity_digest,
            window_seed: derive_window_seed(plan, sequence),
            issued_unix_ms,
            deadline_unix_ms,
        };
        request.validate(plan, workload)?;
        Ok(request)
    }

    pub fn validate(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        workload.validate_for_plan(plan)?;
        if self.run_id != plan.run_id
            || self.plan_digest != plan.digest()?
            || self.workload_digest != plan.workload_digest
            || self.database_config_digest != plan.database_config_digest
        {
            return Err(invalid(
                "soak window request identity does not match the plan",
            ));
        }
        if self.sequence >= plan.limits.max_events
            || self.attempt == 0
            || self.attempt > plan.limits.max_attempts_per_event
            || (self.sequence == 0) != (self.previous_event_digest == [0; 32])
        {
            return Err(invalid(
                "soak window request sequence or attempt is invalid",
            ));
        }
        if (self.sequence == 0) != self.expected_database_head.is_none()
            || (self.sequence == 0) != self.expected_database_identity_digest.is_none()
            || self
                .expected_database_identity_digest
                .is_some_and(|value| value == [0; 32])
        {
            return Err(invalid(
                "soak window request expected database identity is noncanonical",
            ));
        }
        if self.window_seed != derive_window_seed(plan, self.sequence)
            || self.issued_unix_ms == 0
            || self.deadline_unix_ms.checked_sub(self.issued_unix_ms)
                != Some(workload.window_deadline_ms)
        {
            return Err(invalid("soak window request time or seed is invalid"));
        }
        Ok(())
    }

    /// Returns whether two attempts identify the same durable unit of work.
    ///
    /// Wall-clock issue/deadline fields are deliberately excluded so a process
    /// executor can reuse the exact request that it durably published before a
    /// supervisor restart. Both requests still need independent semantic
    /// validation before this comparison is authoritative.
    pub fn has_same_execution_identity(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.plan_digest == other.plan_digest
            && self.workload_digest == other.workload_digest
            && self.database_config_digest == other.database_config_digest
            && self.sequence == other.sequence
            && self.attempt == other.attempt
            && self.previous_event_digest == other.previous_event_digest
            && self.expected_database_head == other.expected_database_head
            && self.expected_database_identity_digest == other.expected_database_identity_digest
            && self.window_seed == other.window_seed
    }

    pub fn digest(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<[u8; 32]> {
        self.validate(plan, workload)?;
        Ok(*blake3::hash(&self.encode(plan, workload)?).as_bytes())
    }

    pub fn encode(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<Vec<u8>> {
        self.validate(plan, workload)?;
        crate::protocol_wire::encode_request(self)
    }

    pub fn decode(plan: &SoakPlan, workload: &WorkloadPlan, bytes: &[u8]) -> Result<Self> {
        let request = crate::protocol_wire::decode_request(bytes)?;
        request
            .validate(plan, workload)
            .map_err(|_| corrupt("soak window request semantic contract is invalid"))?;
        Ok(request)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowReceipt {
    pub request_digest: [u8; 32],
    pub database_head_before: u64,
    pub database_head_after: u64,
    pub started_unix_ms: u64,
    pub finished_unix_ms: u64,
    pub active_ns: u64,
    pub operations: OperationCounts,
    pub operation_latency: OperationLatencySet,
    pub resources: ResourceObservation,
    pub oracle_digest: [u8; 32],
    pub metrics_digest: [u8; 32],
    pub database_identity_digest: [u8; 32],
    pub result_distribution_digest: [u8; 32],
    pub degradation_mask: u64,
}

impl WindowReceipt {
    pub fn validate(
        &self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<()> {
        request.validate(plan, workload)?;
        if self.request_digest != request.digest(plan, workload)? {
            return Err(invalid("soak window receipt belongs to another request"));
        }
        if request
            .expected_database_head
            .is_some_and(|head| head != self.database_head_before)
            || self.database_head_after < self.database_head_before
            || request
                .expected_database_identity_digest
                .is_some_and(|digest| digest != self.database_identity_digest)
        {
            return Err(invalid("soak window receipt database chain is invalid"));
        }
        let maximum_active_ns = workload
            .window_deadline_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| limit("soak window active duration bound overflows"))?;
        if self.started_unix_ms < request.issued_unix_ms
            || self.finished_unix_ms < self.started_unix_ms
            || self.finished_unix_ms > request.deadline_unix_ms
            || self.active_ns == 0
            || self.active_ns > maximum_active_ns
        {
            return Err(invalid("soak window receipt time fields are invalid"));
        }
        if self.operations != workload.expected_operation_counts(request.sequence)?
            || Coverage::from_counts(self.operations).0 == 0
        {
            return Err(invalid("soak window receipt operation counts are invalid"));
        }
        self.operation_latency.validate_against(self.operations)?;
        self.operation_latency.validate_maximum(maximum_active_ns)?;
        if self.resources.control_bytes > plan.limits.max_control_bytes
            || self.oracle_digest == [0; 32]
            || self.metrics_digest == [0; 32]
            || self.database_identity_digest == [0; 32]
            || self.result_distribution_digest == [0; 32]
            || self.degradation_mask & !workload.allowed_degradation_mask != 0
        {
            return Err(invalid(
                "soak window receipt evidence or resources are invalid",
            ));
        }
        Ok(())
    }

    pub fn digest(
        &self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<[u8; 32]> {
        self.validate(plan, workload, request)?;
        Ok(*blake3::hash(&self.encode(plan, workload, request)?).as_bytes())
    }

    pub fn encode(
        &self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<Vec<u8>> {
        self.validate(plan, workload, request)?;
        crate::protocol_wire::encode_receipt(self)
    }

    pub fn decode(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
        bytes: &[u8],
    ) -> Result<Self> {
        let receipt = crate::protocol_wire::decode_receipt(bytes)?;
        receipt
            .validate(plan, workload, request)
            .map_err(|_| corrupt("soak window receipt semantic contract is invalid"))?;
        Ok(receipt)
    }
}

fn derive_window_seed(plan: &SoakPlan, sequence: u64) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-soak-window-seed-v1");
    hasher.update(&plan.run_id);
    hasher.update(&plan.seed.to_le_bytes());
    hasher.update(&sequence.to_le_bytes());
    let digest = hasher.finalize();
    u64::from_le_bytes(
        digest.as_bytes()[..8]
            .try_into()
            .expect("fixed seed digest"),
    )
}
