use cognivium_soak_certification::{SoakPlan, WorkloadPlan};

use super::{
    MAX_WINDOW_MUTATIONS, MutationKind, PlannedMutation, ProgramKind, TenantScope,
    WindowMaintenance, identity,
};
use crate::error::{AppError, Result};
use crate::identity::BusinessIdentity;

pub(super) struct ProgramBuilder<'a> {
    plan: &'a SoakPlan,
    workload: &'a WorkloadPlan,
    execution_sequence: u64,
    pub(super) next_commit_seq: u64,
    planned_mutations: usize,
    pub(super) mutations: Vec<PlannedMutation>,
}

impl<'a> ProgramBuilder<'a> {
    pub(super) fn new(
        plan: &'a SoakPlan,
        workload: &'a WorkloadPlan,
        execution_sequence: u64,
        database_head_before: u64,
        capacity: usize,
    ) -> Result<Self> {
        let mut mutations = Vec::new();
        mutations.try_reserve_exact(capacity).map_err(|_| {
            AppError::limit("window program mutation allocation could not be reserved")
        })?;
        Ok(Self {
            plan,
            workload,
            execution_sequence,
            next_commit_seq: database_head_before,
            planned_mutations: capacity,
            mutations,
        })
    }

    pub(super) fn core_durable(&mut self) -> Result<()> {
        for ordinal in 0..self.workload.ingests_per_window {
            let identity = BusinessIdentity::ingest_for_sequence(
                self.plan,
                self.workload,
                self.execution_sequence,
                ordinal,
            )?;
            self.push_precomputed(
                MutationKind::Knowledge,
                self.execution_sequence,
                ordinal,
                self.business_tenant(ordinal),
                identity.digest(),
                identity.idempotency_key(self.plan.run_id),
            )?;
        }
        Ok(())
    }

    pub(super) fn production_complete(&mut self, maintenance: &WindowMaintenance) -> Result<()> {
        for ordinal in 0..self.workload.ingests_per_window {
            let tenant = self.business_tenant(ordinal);
            for kind in [
                MutationKind::Knowledge,
                MutationKind::Resource,
                MutationKind::Provenance,
                MutationKind::ExecutionReceipt,
            ] {
                self.push(kind, self.execution_sequence, ordinal, tenant)?;
            }
        }
        for ordinal in 0..self.workload.memory_operations_per_window {
            let tenant = self.business_tenant(ordinal);
            self.push(
                MutationKind::MemoryDurable,
                self.execution_sequence,
                ordinal,
                tenant,
            )?;
            self.push(
                MutationKind::MemoryExpiring,
                self.execution_sequence,
                ordinal,
                tenant,
            )?;
        }
        if due(
            self.execution_sequence,
            self.workload.memory_maintenance_every_windows,
        )? {
            for tenant in 0..self.workload.tenant_count {
                self.push(
                    MutationKind::MemoryExpiryBatch,
                    self.execution_sequence,
                    u32::from(tenant),
                    TenantScope::Business(tenant),
                )?;
            }
        }
        for action in maintenance.actions() {
            for kind in action.kinds() {
                self.push(kind, self.execution_sequence, 0, TenantScope::System)?;
            }
        }
        if self.mutations.len() != self.planned_mutations {
            return Err(AppError::corrupt(
                "window program mutation count differs from its checked plan",
            ));
        }
        Ok(())
    }

    fn business_tenant(&self, ordinal: u32) -> TenantScope {
        TenantScope::Business(
            u16::try_from(ordinal % u32::from(self.workload.tenant_count))
                .expect("tenant modulus is u16"),
        )
    }

    fn push(
        &mut self,
        kind: MutationKind,
        source_sequence: u64,
        ordinal: u32,
        tenant: TenantScope,
    ) -> Result<()> {
        let (identity_digest, idempotency_key) = identity::derive(
            self.plan,
            self.workload,
            self.execution_sequence,
            source_sequence,
            ordinal,
            kind,
            tenant,
        );
        self.push_precomputed(
            kind,
            source_sequence,
            ordinal,
            tenant,
            identity_digest,
            idempotency_key,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn push_precomputed(
        &mut self,
        kind: MutationKind,
        source_sequence: u64,
        ordinal: u32,
        tenant: TenantScope,
        identity_digest: [u8; 32],
        idempotency_key: String,
    ) -> Result<()> {
        self.next_commit_seq = self
            .next_commit_seq
            .checked_add(1)
            .ok_or_else(|| AppError::limit("window program database head overflows"))?;
        self.mutations.push(PlannedMutation {
            kind,
            source_sequence,
            ordinal,
            tenant,
            expected_commit_seq: self.next_commit_seq,
            identity_digest,
            idempotency_key,
        });
        Ok(())
    }
}

pub(super) fn mutation_capacity(
    kind: ProgramKind,
    workload: &WorkloadPlan,
    sequence: u64,
    maintenance: Option<&WindowMaintenance>,
) -> Result<usize> {
    let count = match kind {
        ProgramKind::CoreDurable => u64::from(workload.ingests_per_window),
        ProgramKind::ProductionComplete => {
            let knowledge = u64::from(workload.ingests_per_window)
                .checked_mul(4)
                .ok_or_else(|| AppError::limit("knowledge bundle count overflows"))?;
            let memory = u64::from(workload.memory_operations_per_window)
                .checked_mul(2)
                .ok_or_else(|| AppError::limit("memory bundle count overflows"))?;
            let expiry = if due(sequence, workload.memory_maintenance_every_windows)? {
                u64::from(workload.tenant_count)
            } else {
                0
            };
            let index = maintenance
                .ok_or_else(|| AppError::corrupt("production program lacks maintenance plan"))?
                .commit_count();
            knowledge
                .checked_add(memory)
                .and_then(|value| value.checked_add(expiry))
                .and_then(|value| value.checked_add(index))
                .ok_or_else(|| AppError::limit("window mutation count overflows"))?
        }
    };
    let count = usize::try_from(count)
        .map_err(|_| AppError::limit("window mutation count exceeds usize"))?;
    if count > MAX_WINDOW_MUTATIONS {
        return Err(AppError::limit(
            "window mutation count exceeds the supported maximum",
        ));
    }
    Ok(count)
}

fn due(sequence: u64, period: u32) -> Result<bool> {
    if period == 0 {
        return Ok(false);
    }
    sequence
        .checked_add(1)
        .map(|ordinal| ordinal.is_multiple_of(u64::from(period)))
        .ok_or_else(|| AppError::limit("window program sequence overflows"))
}
