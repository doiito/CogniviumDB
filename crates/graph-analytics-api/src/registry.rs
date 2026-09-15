use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_types::ProviderId;

use crate::{AlgorithmDescriptor, AnalyticsRequest, GraphProjection, KernelExecution};

pub trait GraphAnalyticsKernel: Send + Sync + std::fmt::Debug {
    fn kernel_id(&self) -> ProviderId;
    fn algorithms(&self) -> Vec<AlgorithmDescriptor>;
    fn validate(&self, request: &AnalyticsRequest) -> Result<()>;
    fn execute(
        &self,
        graph: &GraphProjection,
        request: &AnalyticsRequest,
        budget: &mut ResourceBudget,
    ) -> Result<KernelExecution>;
}

#[derive(Default)]
pub struct GraphAnalyticsRegistry {
    kernels: RwLock<BTreeMap<ProviderId, Arc<dyn GraphAnalyticsKernel>>>,
}

impl std::fmt::Debug for GraphAnalyticsRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GraphAnalyticsRegistry")
            .field(
                "kernel_count",
                &self.kernels.read().map_or(0, |map| map.len()),
            )
            .finish()
    }
}

impl GraphAnalyticsRegistry {
    pub fn register(&self, kernel: Arc<dyn GraphAnalyticsKernel>) -> Result<()> {
        let id = kernel.kernel_id();
        let algorithms = kernel.algorithms();
        if algorithms.is_empty()
            || algorithms
                .iter()
                .any(|entry| entry.id.as_str().trim().is_empty())
        {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_KERNEL",
                "kernel must declare at least one valid algorithm",
            ));
        }
        let mut kernels = self.kernels.write().map_err(|_| {
            StableError::new("LOCK_POISONED", "graph analytics registry lock poisoned")
        })?;
        if kernels.insert(id.clone(), kernel).is_some() {
            return Err(StableError::new(
                "DUPLICATE_GRAPH_ANALYTICS_KERNEL",
                id.as_str(),
            ));
        }
        Ok(())
    }

    pub fn kernel(&self, id: &ProviderId) -> Result<Arc<dyn GraphAnalyticsKernel>> {
        self.kernels
            .read()
            .map_err(|_| {
                StableError::new("LOCK_POISONED", "graph analytics registry lock poisoned")
            })?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("GRAPH_ANALYTICS_KERNEL_UNAVAILABLE", id.as_str()))
    }
}
