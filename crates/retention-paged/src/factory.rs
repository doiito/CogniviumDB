//! Physical opening adapter; Engine and the registry do not interpret pages.

use std::sync::Arc;

use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::ArtifactRangeSnapshot;
use cognivium_retention_runtime::{
    OpenedRetentionProvider, RetentionOpenAlgorithm, RetentionOpenFactory, RetentionOpenMemoryPlan,
    RetentionOpenPlan, RetentionOpenRequest,
};
use cognivium_types::ProviderId;

use crate::delta::{RetentionDeltaConfig, RetentionDeltaStore};
use crate::provider::{
    PAGED_RETENTION_PROVIDER_ID, PagedRetentionOverlayProvider, PagedRetentionProvider,
    PagedRetentionProviderConfig, PagedRetentionResources, plan_paged_retention_open,
};

#[derive(Debug)]
pub struct PagedRetentionOpenFactory {
    provider_id: ProviderId,
    resources: PagedRetentionResources,
    _reservation: MemoryReservation,
}

impl PagedRetentionOpenFactory {
    pub fn new(resources: PagedRetentionResources) -> Result<Self> {
        let reservation = resources
            .memory()
            .reserve(std::mem::size_of::<Self>() + PAGED_RETENTION_PROVIDER_ID.len() + 64)?;
        Ok(Self {
            provider_id: ProviderId::parse(PAGED_RETENTION_PROVIDER_ID)?,
            resources,
            _reservation: reservation,
        })
    }
}

impl RetentionOpenFactory for PagedRetentionOpenFactory {
    fn provider_id(&self) -> &ProviderId {
        &self.provider_id
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.resources.memory().shares_account(memory)
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        request.deadline.check()?;
        let physical = plan_paged_retention_open(
            request.descriptor,
            request.provider_config,
            self.resources.codecs(),
        )?;
        let delta = RetentionDeltaConfig::from(request.delta);
        delta.validate()?;
        let delta_scratch = u64::try_from(
            delta
                .read_scratch_bytes(2)?
                .max(delta.verify_scratch_bytes()?),
        )
        .map_err(|_| overflow())?;
        let memory = RetentionOpenMemoryPlan {
            retained_base_bytes: physical.memory.retained_bytes,
            open_peak_bytes: physical.memory.open_peak_bytes,
            operation_peak_bytes: physical
                .memory
                .operation_peak_bytes
                .checked_add(delta_scratch)
                .ok_or_else(overflow)?,
        };
        memory.aggregate_peak()?;
        Ok(Box::new(PagedOpenAlgorithm {
            plan: RetentionOpenPlan {
                descriptor: request.descriptor.clone(),
                base_seq: cognivium_types::CommitSeq(physical.config.generation.base_seq()),
                memory,
            },
            config: physical.config,
            resources: self.resources.clone(),
            delta,
        }))
    }
}

#[derive(Debug)]
struct PagedOpenAlgorithm {
    plan: RetentionOpenPlan,
    config: PagedRetentionProviderConfig,
    resources: PagedRetentionResources,
    delta: RetentionDeltaConfig,
}

impl RetentionOpenAlgorithm for PagedOpenAlgorithm {
    fn plan(&self) -> &RetentionOpenPlan {
        &self.plan
    }
    fn open(
        self: Box<Self>,
        artifact: ArtifactRangeSnapshot,
        budget: &mut ResourceBudget,
    ) -> Result<OpenedRetentionProvider> {
        budget.check_deadline()?;
        let base = Arc::new(PagedRetentionProvider::open(
            self.plan.descriptor,
            artifact,
            self.config,
            self.resources.clone(),
            budget,
        )?);
        let delta = Arc::new(RetentionDeltaStore::new(
            self.plan.base_seq,
            self.delta,
            self.resources.memory(),
        )?);
        let opened = PagedRetentionOverlayProvider::open_with_report(base, delta, budget)?;
        Ok(OpenedRetentionProvider {
            provider: Arc::new(opened.provider),
            verification: opened.base_verification,
        })
    }
}

fn overflow() -> StableError {
    StableError::new(
        "PAGED_RETENTION_PROVIDER_LIMIT",
        "retention open adapter memory overflows",
    )
}
