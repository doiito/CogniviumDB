#![forbid(unsafe_code)]

mod external_build;
mod external_metrics;
mod governed;
mod observed_source;
mod range_open;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, to_usize};
use cognivium_index_api::sparse::SparseDocument;
use cognivium_index_api::{
    ArtifactOpenMode, ArtifactSnapshot, IndexDelta, IndexDescriptor, IndexProvider, MutableIndex,
};
use serde::Serialize;

pub use external_build::ExternalBuildPublication;
pub use external_metrics::ExternalBuildMetricsSnapshot;
pub use governed::{GovernedBuildOutput, PublishedBuild};

#[derive(Debug)]
struct Counters {
    budget: SharedMemoryBudget,
    build_admissions: AtomicU64,
    external_profile_admissions: AtomicU64,
    external_profile_rejections: AtomicU64,
    external_build_admissions: AtomicU64,
    external_build_rejections: AtomicU64,
    external_build: external_metrics::ExternalBuildMetrics,
    open_admissions: AtomicU64,
    apply_admissions: AtomicU64,
    rejections: AtomicU64,
    contract_violations: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct IndexMemoryRuntime {
    counters: Arc<Counters>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct IndexMemoryRuntimeSnapshot {
    pub memory: MemoryUsage,
    pub build_admissions: u64,
    pub external_profile_admissions: u64,
    pub external_profile_rejections: u64,
    pub external_build_admissions: u64,
    pub external_build_rejections: u64,
    pub external_build: ExternalBuildMetricsSnapshot,
    pub open_admissions: u64,
    pub apply_admissions: u64,
    pub rejections: u64,
    pub contract_violations: u64,
}

impl IndexMemoryRuntime {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            counters: Arc::new(Counters {
                budget,
                build_admissions: AtomicU64::new(0),
                external_profile_admissions: AtomicU64::new(0),
                external_profile_rejections: AtomicU64::new(0),
                external_build_admissions: AtomicU64::new(0),
                external_build_rejections: AtomicU64::new(0),
                external_build: external_metrics::ExternalBuildMetrics::default(),
                open_admissions: AtomicU64::new(0),
                apply_admissions: AtomicU64::new(0),
                rejections: AtomicU64::new(0),
                contract_violations: AtomicU64::new(0),
            }),
        }
    }

    pub fn isolated(limit: usize) -> Self {
        Self::new(SharedMemoryBudget::new(limit))
    }

    pub fn snapshot(&self) -> IndexMemoryRuntimeSnapshot {
        IndexMemoryRuntimeSnapshot {
            memory: self.counters.budget.usage(),
            build_admissions: self.counters.build_admissions.load(Ordering::Relaxed),
            external_profile_admissions: self
                .counters
                .external_profile_admissions
                .load(Ordering::Relaxed),
            external_profile_rejections: self
                .counters
                .external_profile_rejections
                .load(Ordering::Relaxed),
            external_build_admissions: self
                .counters
                .external_build_admissions
                .load(Ordering::Relaxed),
            external_build_rejections: self
                .counters
                .external_build_rejections
                .load(Ordering::Relaxed),
            external_build: self.counters.external_build.snapshot(),
            open_admissions: self.counters.open_admissions.load(Ordering::Relaxed),
            apply_admissions: self.counters.apply_admissions.load(Ordering::Relaxed),
            rejections: self.counters.rejections.load(Ordering::Relaxed),
            contract_violations: self.counters.contract_violations.load(Ordering::Relaxed),
        }
    }

    /// The original account, including its parent chain, for source objects
    /// whose lifetime is separate from a provider's profile/build estimate.
    /// Cloning this handle neither creates a pool nor increases its limit.
    pub fn source_memory_budget(&self) -> &SharedMemoryBudget {
        &self.counters.budget
    }

    pub fn build(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<GovernedBuildOutput> {
        let planning = provider
            .build_planning_memory(&descriptor, normalized_config, deltas)?
            .map(|plan| self.reserve(plan))
            .transpose()?;
        let plan = provider
            .build_memory(&descriptor, normalized_config, deltas)?
            .validate()?;
        drop(planning);
        let reservation = self.reserve(plan)?;
        let mut builder = provider.create(descriptor, normalized_config)?;
        builder.ingest(deltas)?;
        let output = builder.finish()?;
        output.index.verify()?;
        governed::validate_build_output(plan, &output).inspect_err(|_| {
            self.contract_violation();
        })?;
        self.counters
            .build_admissions
            .fetch_add(1, Ordering::Relaxed);
        Ok(GovernedBuildOutput::new(
            output,
            plan,
            reservation,
            self.clone(),
        ))
    }

    /// Builds a learned-sparse generation through the same hard memory gate as
    /// generic index builds while preserving typed vocabulary ordinals.
    pub fn build_sparse(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        documents: &[SparseDocument],
        watermark: cognivium_types::CommitSeq,
    ) -> Result<GovernedBuildOutput> {
        let plan = provider
            .build_sparse_memory(&descriptor, normalized_config, documents)?
            .validate()?;
        let reservation = self.reserve(plan)?;
        let mut builder = provider.create(descriptor, normalized_config)?;
        builder.ingest_sparse(documents)?;
        builder.set_sparse_watermark(watermark)?;
        let output = builder.finish()?;
        output.index.verify()?;
        governed::validate_build_output(plan, &output).inspect_err(|_| {
            self.contract_violation();
        })?;
        self.counters
            .build_admissions
            .fetch_add(1, Ordering::Relaxed);
        Ok(GovernedBuildOutput::new(
            output,
            plan,
            reservation,
            self.clone(),
        ))
    }

    pub fn profile_external_source<T>(
        &self,
        plan: IndexMemoryEstimate,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let plan = plan.validate()?;
        if plan.retained_bytes != 0 {
            return Err(StableError::new(
                "INDEX_MEMORY_CONTRACT",
                "external source profiling cannot retain provider memory",
            ));
        }
        let reservation = match self.reserve(plan) {
            Ok(reservation) => reservation,
            Err(error) => {
                self.counters
                    .external_profile_rejections
                    .fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        self.counters
            .external_profile_admissions
            .fetch_add(1, Ordering::Relaxed);
        let result = operation();
        drop(reservation);
        result
    }

    pub fn open(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactSnapshot,
    ) -> Result<Arc<dyn MutableIndex>> {
        if provider.artifact_open_mode() != ArtifactOpenMode::Eager {
            return Err(StableError::new(
                "INDEX_ARTIFACT_OPEN_MODE",
                "range provider cannot be opened from an eager artifact snapshot",
            ));
        }
        let plan = provider
            .open_memory(&descriptor, normalized_config, &artifact)?
            .validate()?;
        let mut reservation = self.reserve(plan)?;
        let index = provider.open(descriptor, normalized_config, artifact)?;
        let actual = index.resident_memory_bytes()?;
        governed::validate_actual(plan, actual).inspect_err(|_| {
            self.contract_violation();
        })?;
        governed::shrink_to_actual(&mut reservation, actual)?;
        self.counters
            .open_admissions
            .fetch_add(1, Ordering::Relaxed);
        Ok(governed::wrap(index, reservation, self.clone()))
    }

    fn reserve(&self, plan: IndexMemoryEstimate) -> Result<MemoryReservation> {
        let charge = plan.with_owner_overhead()?;
        self.counters
            .budget
            .reserve(to_usize(charge.peak_bytes)?)
            .map_err(|error| self.map_reservation_error(error))
    }

    pub(crate) fn grow(&self, reservation: &mut MemoryReservation, target: usize) -> Result<()> {
        if target <= reservation.bytes() {
            return Ok(());
        }
        reservation
            .grow(target - reservation.bytes())
            .map_err(|error| self.map_reservation_error(error))
    }

    fn map_reservation_error(&self, error: StableError) -> StableError {
        if error.code == "MEMORY_BUDGET_EXCEEDED" {
            self.counters.rejections.fetch_add(1, Ordering::Relaxed);
            StableError {
                code: "INDEX_MEMORY".into(),
                message: "index provider memory budget exhausted".into(),
                retryable: true,
            }
        } else {
            error
        }
    }

    pub(crate) fn apply_admission(&self) {
        self.counters
            .apply_admissions
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn contract_violation(&self) {
        self.counters
            .contract_violations
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
