use std::sync::Arc;

use cognivium_common::{Digest, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_retention_api::RetentionCapability;
use cognivium_types::ProviderId;

use crate::{
    MAX_RETENTION_CONFIG_BYTES, PreparedRetentionOpen, RetentionGenerationFactory,
    RetentionOpenRequest, contract, limit,
};

pub const MAX_RETENTION_FACTORIES: usize = 64;
const REGISTRY_BYTES: usize =
    4096 + MAX_RETENTION_FACTORIES * std::mem::size_of::<Arc<dyn RetentionGenerationFactory>>();
const PREPARATION_BYTES: usize = 2 * MAX_RETENTION_CONFIG_BYTES + 16 * 1024;

#[derive(Debug)]
pub struct RetentionFactoryRegistryBuilder {
    registry: RetentionFactoryRegistry,
}

#[derive(Debug)]
pub struct RetentionFactoryRegistry {
    factories: Vec<Arc<dyn RetentionGenerationFactory>>,
    memory: SharedMemoryBudget,
    _reservation: MemoryReservation,
}

impl RetentionFactoryRegistryBuilder {
    pub fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        let reservation = memory.reserve(REGISTRY_BYTES)?;
        let mut factories = Vec::new();
        factories
            .try_reserve_exact(MAX_RETENTION_FACTORIES)
            .map_err(|_| limit("retention factory registry allocation failed"))?;
        Ok(Self {
            registry: RetentionFactoryRegistry {
                factories,
                memory: memory.clone(),
                _reservation: reservation,
            },
        })
    }

    pub fn register(&mut self, factory: Arc<dyn RetentionGenerationFactory>) -> Result<()> {
        if self
            .registry
            .factories
            .iter()
            .any(|registered| registered.provider_id() == factory.provider_id())
        {
            return Err(contract("retention provider ID is already registered"));
        }
        if self.registry.factories.len() >= MAX_RETENTION_FACTORIES {
            return Err(limit("retention factory registry is full"));
        }
        if !factory.shares_parent_memory(&self.registry.memory) {
            return Err(contract("retention factory uses a different parent memory"));
        }
        self.registry.factories.push(factory);
        Ok(())
    }

    pub fn freeze(mut self) -> RetentionFactoryRegistry {
        self.registry
            .factories
            .sort_unstable_by(|a, b| a.provider_id().cmp(b.provider_id()));
        self.registry
    }
}

impl RetentionFactoryRegistry {
    pub(crate) fn factory_for(&self, id: &ProviderId) -> Result<&dyn RetentionGenerationFactory> {
        let position = self
            .factories
            .binary_search_by(|factory| factory.provider_id().cmp(id))
            .map_err(|_| contract("retention provider is not registered"))?;
        let factory = self.factories[position].as_ref();
        if !factory.shares_parent_memory(&self.memory) {
            return Err(contract("retention factory parent memory changed"));
        }
        Ok(factory)
    }

    pub fn memory(&self) -> &SharedMemoryBudget {
        &self.memory
    }
    pub fn len(&self) -> usize {
        self.factories.len()
    }
    pub fn is_empty(&self) -> bool {
        self.factories.is_empty()
    }

    pub fn prepare_open(&self, request: RetentionOpenRequest<'_>) -> Result<PreparedRetentionOpen> {
        request.deadline.check()?;
        request.delta.validate()?;
        if request.descriptor.generation.0 == 0
            || request.descriptor.format.major == 0
            || request.base_seq.0 == 0
            || request.provider_config.is_empty()
            || request.provider_config.len() > MAX_RETENTION_CONFIG_BYTES
        {
            return Err(contract(
                "retention open identity or config length is invalid",
            ));
        }
        let required = [
            RetentionCapability::DueSchedule,
            RetentionCapability::ArtifactChunkReverseLookup,
            RetentionCapability::ArtifactEvidenceReverseLookup,
            RetentionCapability::EvidenceClaimReverseLookup,
            RetentionCapability::PersistentGeneration,
            RetentionCapability::FullArtifactScrub,
        ];
        if required
            .iter()
            .any(|cap| !request.descriptor.capabilities.capabilities.contains(cap))
        {
            return Err(contract(
                "retention open requires all production capabilities",
            ));
        }
        let factory = self.factory_for(&request.descriptor.provider)?;
        let reservation = self.memory.reserve(PREPARATION_BYTES)?;
        if request.descriptor.config_digest != Digest::blake3(request.provider_config) {
            return Err(contract("retention descriptor config digest disagrees"));
        }
        let algorithm = factory.prepare_open(&request)?;
        request.deadline.check()?;
        let plan = algorithm.plan();
        if plan.descriptor != *request.descriptor || plan.base_seq != request.base_seq {
            return Err(contract("retention algorithm plan identity disagrees"));
        }
        // Availability probe, not a promise to hold all peak memory. Actual
        // adapters continue charging the same parent throughout execution.
        drop(self.memory.reserve(plan.memory.aggregate_peak()?)?);
        let frozen = plan.clone();
        Ok(PreparedRetentionOpen::new(
            algorithm,
            frozen,
            request.delta,
            request.deadline,
            self.memory.clone(),
            reservation,
        ))
    }
}
