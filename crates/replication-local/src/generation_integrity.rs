use std::sync::Arc;

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};
use cognivium_integrity_tree::{
    IntegrityTreeRegistry, TreeBuildPlan, TreeConfiguration, TreeEnvelope, TreeLimits,
};

/// Runtime capabilities and parent-governed memory for generation integrity.
///
/// The registry is injected so persisted extension algorithm IDs are resolved
/// explicitly. The memory budget must be a child of the process resource
/// governor in production; this type never creates a hidden fallback budget.
#[derive(Debug, Clone)]
pub struct GenerationIntegrityRuntime {
    registry: Arc<IntegrityTreeRegistry>,
    memory: SharedMemoryBudget,
    limits: TreeLimits,
}

impl GenerationIntegrityRuntime {
    pub fn new(
        registry: Arc<IntegrityTreeRegistry>,
        memory: SharedMemoryBudget,
        limits: TreeLimits,
    ) -> Result<Self> {
        limits.validate()?;
        if registry.is_empty() || memory.usage().limit == 0 {
            return Err(StableError::new(
                "REPLICA_INTEGRITY_CONFIG",
                "generation integrity registry and parent memory limit must be nonzero",
            ));
        }
        Ok(Self {
            registry,
            memory,
            limits,
        })
    }

    pub fn with_builtins(memory: SharedMemoryBudget, limits: TreeLimits) -> Result<Self> {
        Self::new(
            Arc::new(IntegrityTreeRegistry::with_builtins()),
            memory,
            limits,
        )
    }

    pub fn registry(&self) -> &IntegrityTreeRegistry {
        &self.registry
    }

    pub const fn limits(&self) -> TreeLimits {
        self.limits
    }

    pub fn memory_usage(&self) -> MemoryUsage {
        self.memory.usage()
    }

    pub(crate) fn plan(&self, envelope: &TreeEnvelope) -> Result<TreeBuildPlan> {
        envelope.validate()?;
        let configuration = TreeConfiguration::new(
            envelope.descriptor.algorithm,
            envelope.descriptor.leaf_bytes,
            envelope.descriptor.algorithm_config.clone(),
        )?;
        let plan = TreeBuildPlan::new(
            envelope.descriptor.payload_bytes,
            configuration,
            &self.registry,
            self.limits,
        )?;
        if envelope.sidecar_bytes != plan.sidecar_bytes()
            || envelope.descriptor.leaf_count != plan.leaf_count()
            || envelope.descriptor.node_count != plan.node_count()
            || envelope.descriptor.level_count != plan.level_counts().len() as u32
        {
            return Err(StableError::new(
                "REPLICATION_PACKAGE_CORRUPT",
                "generation integrity envelope differs from its runtime plan",
            ));
        }
        Ok(plan)
    }

    pub(crate) fn reserve(
        &self,
        envelope: &TreeEnvelope,
    ) -> Result<(TreeBuildPlan, MemoryReservation)> {
        let plan = self.plan(envelope)?;
        let reservation = self.memory.reserve(plan.resident_bytes())?;
        Ok((plan, reservation))
    }
}
