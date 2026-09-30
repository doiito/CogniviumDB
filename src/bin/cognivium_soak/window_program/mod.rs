use cognivium_soak_certification::{OperationCounts, SoakPlan, WindowRequest, WorkloadPlan};

use crate::error::{AppError, Result};
use crate::identity::BusinessIdentity;

mod identity;

pub const MAX_WINDOW_MUTATIONS: usize = 10_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgramKind {
    CoreDurable,
    ProductionComplete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantScope {
    Business(u16),
    System,
}

impl TenantScope {
    const fn tag(self) -> u16 {
        match self {
            Self::Business(value) => value,
            Self::System => u16::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationKind {
    Knowledge,
    Resource,
    Provenance,
    ExecutionReceipt,
    MemoryDurable,
    MemoryExpiring,
    MemoryExpiry,
    IndexBuild,
    IndexActivate,
    IndexReclaim,
}

impl MutationKind {
    const fn tag(self) -> u8 {
        match self {
            Self::Knowledge => 1,
            Self::Resource => 2,
            Self::Provenance => 3,
            Self::ExecutionReceipt => 4,
            Self::MemoryDurable => 5,
            Self::MemoryExpiring => 6,
            Self::MemoryExpiry => 7,
            Self::IndexBuild => 8,
            Self::IndexActivate => 9,
            Self::IndexReclaim => 10,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Knowledge => "knowledge",
            Self::Resource => "resource",
            Self::Provenance => "provenance",
            Self::ExecutionReceipt => "execution",
            Self::MemoryDurable => "memory-durable",
            Self::MemoryExpiring => "memory-expiring",
            Self::MemoryExpiry => "memory-expiry",
            Self::IndexBuild => "index-build",
            Self::IndexActivate => "index-activate",
            Self::IndexReclaim => "index-reclaim",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedMutation {
    pub kind: MutationKind,
    pub source_sequence: u64,
    pub ordinal: u32,
    pub tenant: TenantScope,
    pub expected_commit_seq: u64,
    pub identity_digest: [u8; 32],
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowProgram {
    kind: ProgramKind,
    execution_sequence: u64,
    database_head_before: u64,
    database_head_after: u64,
    operations: OperationCounts,
    mutations: Vec<PlannedMutation>,
}

impl WindowProgram {
    pub fn build(
        kind: ProgramKind,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
        database_head_before: u64,
    ) -> Result<Self> {
        request.validate(plan, workload)?;
        if request.expected_database_head.unwrap_or(0) != database_head_before {
            return Err(AppError::corrupt(
                "window program head differs from the durable request",
            ));
        }
        let operations = workload.expected_operation_counts(request.sequence)?;
        let capacity = mutation_capacity(kind, workload, request.sequence)?;
        let mut builder = ProgramBuilder::new(
            plan,
            workload,
            request.sequence,
            database_head_before,
            capacity,
        )?;
        match kind {
            ProgramKind::CoreDurable => builder.core_durable()?,
            ProgramKind::ProductionComplete => builder.production_complete()?,
        }
        Ok(Self {
            kind,
            execution_sequence: request.sequence,
            database_head_before,
            database_head_after: builder.next_commit_seq,
            operations,
            mutations: builder.mutations,
        })
    }

    pub const fn database_head_after(&self) -> u64 {
        self.database_head_after
    }

    pub const fn kind(&self) -> ProgramKind {
        self.kind
    }

    pub const fn database_head_before(&self) -> u64 {
        self.database_head_before
    }

    pub const fn execution_sequence(&self) -> u64 {
        self.execution_sequence
    }

    pub const fn operations(&self) -> OperationCounts {
        self.operations
    }

    pub fn contains_open_head(&self, head: u64) -> bool {
        (self.database_head_before..=self.database_head_after).contains(&head)
    }

    pub fn knowledge_mutation(&self, ordinal: u32) -> Result<&PlannedMutation> {
        self.mutation(MutationKind::Knowledge, self.execution_sequence, ordinal)
    }

    pub fn mutation(
        &self,
        kind: MutationKind,
        source_sequence: u64,
        ordinal: u32,
    ) -> Result<&PlannedMutation> {
        self.mutations
            .iter()
            .find(|mutation| {
                mutation.kind == kind
                    && mutation.source_sequence == source_sequence
                    && mutation.ordinal == ordinal
            })
            .ok_or_else(|| AppError::corrupt("window program has no requested mutation"))
    }
}

struct ProgramBuilder<'a> {
    plan: &'a SoakPlan,
    workload: &'a WorkloadPlan,
    execution_sequence: u64,
    next_commit_seq: u64,
    planned_mutations: usize,
    mutations: Vec<PlannedMutation>,
}

impl<'a> ProgramBuilder<'a> {
    fn new(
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

    fn core_durable(&mut self) -> Result<()> {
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

    fn production_complete(&mut self) -> Result<()> {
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
            let period = u64::from(self.workload.memory_maintenance_every_windows);
            let end = self
                .execution_sequence
                .checked_add(1)
                .ok_or_else(|| AppError::limit("memory expiry sequence overflows"))?;
            let start = end
                .checked_sub(period)
                .ok_or_else(|| AppError::corrupt("memory expiry cadence precedes genesis"))?;
            for source_sequence in start..end {
                for ordinal in 0..self.workload.memory_operations_per_window {
                    self.push(
                        MutationKind::MemoryExpiry,
                        source_sequence,
                        ordinal,
                        self.business_tenant(ordinal),
                    )?;
                }
            }
        }
        if due(self.execution_sequence, self.workload.index_every_windows)? {
            for kind in [
                MutationKind::IndexBuild,
                MutationKind::IndexActivate,
                MutationKind::IndexReclaim,
            ] {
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

fn mutation_capacity(kind: ProgramKind, workload: &WorkloadPlan, sequence: u64) -> Result<usize> {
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
                u64::from(workload.memory_operations_per_window)
                    .checked_mul(u64::from(workload.memory_maintenance_every_windows))
                    .ok_or_else(|| AppError::limit("memory expiry count overflows"))?
            } else {
                0
            };
            let index = if due(sequence, workload.index_every_windows)? {
                3
            } else {
                0
            };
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

#[cfg(test)]
mod tests {
    use clap::Parser;
    use cognivium_soak_certification::WindowRequest;

    use super::*;
    use crate::cli::{Cli, Command};
    use crate::profile;

    fn configured(profile_name: &str) -> (SoakPlan, WorkloadPlan) {
        let cli = Cli::try_parse_from([
            "cognivium-soak",
            "init",
            "--control-root",
            "/control",
            "--database-root",
            "/database",
            "--backup-root",
            "/backup",
            "--restore-root",
            "/restore",
            "--revision",
            "0123456789012345678901234567890123456789",
            "--profile",
            profile_name,
        ])
        .unwrap();
        let Command::Init(args) = cli.command else {
            panic!("expected init command");
        };
        let workload = profile::build_workload(&args).unwrap();
        let plan = profile::build_plan(&args, &workload, [7; 32], [9; 16]).unwrap();
        (plan, workload)
    }

    fn request(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        sequence: u64,
        head: u64,
    ) -> WindowRequest {
        WindowRequest::new(
            plan,
            workload,
            sequence,
            1,
            if sequence == 0 { [0; 32] } else { [3; 32] },
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([4; 32]),
            1_800_000_000_000,
        )
        .unwrap()
    }

    #[test]
    fn core_program_preserves_existing_exact_head_contract() {
        let (plan, workload) = configured("core-durable");
        let request = request(&plan, &workload, 0, 0);
        let program =
            WindowProgram::build(ProgramKind::CoreDurable, &plan, &workload, &request, 0).unwrap();
        assert_eq!(program.database_head_after(), 2);
        assert_eq!(program.mutations.len(), 2);
        assert_eq!(
            program.knowledge_mutation(1).unwrap().expected_commit_seq,
            2
        );
        assert!(program.contains_open_head(0));
        assert!(program.contains_open_head(2));
        assert!(!program.contains_open_head(3));
    }

    #[test]
    fn production_program_accounts_for_ttl_backlog_and_index_lifecycle() {
        let (plan, workload) = configured("production-complete");
        let second = request(&plan, &workload, 1, 100);
        let ttl = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &second,
            100,
        )
        .unwrap();
        assert_eq!(ttl.mutations.len(), 24);
        assert_eq!(ttl.database_head_after(), 124);
        assert_eq!(
            ttl.mutations
                .iter()
                .filter(|item| item.kind == MutationKind::MemoryExpiry)
                .count(),
            4
        );

        let fourth = request(&plan, &workload, 3, 200);
        let indexed = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &fourth,
            200,
        )
        .unwrap();
        assert_eq!(indexed.mutations.len(), 27);
        assert_eq!(indexed.database_head_after(), 227);
    }

    #[test]
    fn identity_is_profile_and_domain_separated() {
        let (core_plan, core_workload) = configured("core-durable");
        let core_request = request(&core_plan, &core_workload, 0, 0);
        let core = WindowProgram::build(
            ProgramKind::CoreDurable,
            &core_plan,
            &core_workload,
            &core_request,
            0,
        )
        .unwrap();
        let (production_plan, production_workload) = configured("production-complete");
        let production_request = request(&production_plan, &production_workload, 0, 0);
        let production = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &production_plan,
            &production_workload,
            &production_request,
            0,
        )
        .unwrap();
        assert_ne!(
            core.mutations[0].identity_digest,
            production.mutations[0].identity_digest
        );
        assert_ne!(
            production.mutations[0].identity_digest,
            production.mutations[1].identity_digest
        );
    }
}
