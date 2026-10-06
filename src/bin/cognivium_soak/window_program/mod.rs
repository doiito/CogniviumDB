use cognivium_soak_certification::{OperationCounts, SoakPlan, WindowRequest, WorkloadPlan};

use crate::error::{AppError, Result};

mod builder;
mod identity;
mod maintenance;

use builder::{ProgramBuilder, mutation_capacity};
pub(crate) use maintenance::{LifecyclePurpose, PlannedIndexLifecycle, WindowMaintenance};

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
    MemoryExpiryBatch,
    IndexBuild,
    IndexActivate,
    IndexReclaim,
    GraphSourceBuild,
    GraphSourceActivate,
    GraphSourceReclaim,
    GraphAnalyticsBuild,
    GraphAnalyticsActivate,
    GraphAnalyticsReclaim,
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
            Self::MemoryExpiryBatch => 7,
            Self::IndexBuild => 8,
            Self::IndexActivate => 9,
            Self::IndexReclaim => 10,
            Self::GraphSourceBuild => 11,
            Self::GraphSourceActivate => 12,
            Self::GraphSourceReclaim => 13,
            Self::GraphAnalyticsBuild => 14,
            Self::GraphAnalyticsActivate => 15,
            Self::GraphAnalyticsReclaim => 16,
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
            Self::MemoryExpiryBatch => "memory-expiry-batch",
            Self::IndexBuild => "index-build",
            Self::IndexActivate => "index-activate",
            Self::IndexReclaim => "index-reclaim",
            Self::GraphSourceBuild => "graph-source-build",
            Self::GraphSourceActivate => "graph-source-activate",
            Self::GraphSourceReclaim => "graph-source-reclaim",
            Self::GraphAnalyticsBuild => "graph-analytics-build",
            Self::GraphAnalyticsActivate => "graph-analytics-activate",
            Self::GraphAnalyticsReclaim => "graph-analytics-reclaim",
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
    request_digest: [u8; 32],
    execution_sequence: u64,
    database_head_before: u64,
    database_head_after: u64,
    operations: OperationCounts,
    maintenance: Option<WindowMaintenance>,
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
        let maintenance = match kind {
            ProgramKind::CoreDurable => None,
            ProgramKind::ProductionComplete => {
                Some(WindowMaintenance::build(workload, request.sequence)?)
            }
        };
        let capacity = mutation_capacity(kind, workload, request.sequence, maintenance.as_ref())?;
        let mut builder = ProgramBuilder::new(
            plan,
            workload,
            request.sequence,
            database_head_before,
            capacity,
        )?;
        match kind {
            ProgramKind::CoreDurable => builder.core_durable()?,
            ProgramKind::ProductionComplete => builder.production_complete(
                maintenance
                    .as_ref()
                    .ok_or_else(|| AppError::corrupt("production maintenance plan is absent"))?,
            )?,
        }
        Ok(Self {
            kind,
            request_digest: request.digest(plan, workload)?,
            execution_sequence: request.sequence,
            database_head_before,
            database_head_after: builder.next_commit_seq,
            operations,
            maintenance,
            mutations: builder.mutations,
        })
    }

    pub const fn database_head_after(&self) -> u64 {
        self.database_head_after
    }

    pub(crate) const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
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

    pub(crate) fn maintenance_plan(&self) -> Result<&WindowMaintenance> {
        self.maintenance
            .as_ref()
            .ok_or_else(|| AppError::corrupt("window has no production maintenance plan"))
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

#[cfg(test)]
mod maintenance_tests;
#[cfg(test)]
mod tests;
