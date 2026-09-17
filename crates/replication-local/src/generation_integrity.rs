use std::sync::Arc;

use cognivium_common::{
    Digest, MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError,
};
use cognivium_integrity_tree::{
    AlgorithmKey, IntegrityTreeRegistry, TreeBuildPlan, TreeConfiguration, TreeEnvelope,
    TreeLimits, TreePageCacheConfig, TreeReadPlan,
};
use serde::{Deserialize, Serialize};

use crate::{
    DATABASE_PREFIX, RECEIVER_CONTROL_PATH, error,
    generation_manifest::{validate_digest, validate_path},
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenerationIntegrityPolicy {
    FlatV2,
    MerkleV1 {
        configuration: TreeConfiguration,
        minimum_payload_bytes: u64,
        maximum_total_sidecar_bytes: u64,
    },
}

impl GenerationIntegrityPolicy {
    pub const fn flat_v2() -> Self {
        Self::FlatV2
    }

    pub fn merkle_v1(
        algorithm: AlgorithmKey,
        leaf_bytes: u32,
        algorithm_config: Vec<u8>,
        minimum_payload_bytes: u64,
        maximum_total_sidecar_bytes: u64,
    ) -> Result<Self> {
        let value = Self::MerkleV1 {
            configuration: TreeConfiguration::new(algorithm, leaf_bytes, algorithm_config)?,
            minimum_payload_bytes,
            maximum_total_sidecar_bytes,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::FlatV2 => Ok(()),
            Self::MerkleV1 {
                configuration,
                minimum_payload_bytes,
                maximum_total_sidecar_bytes,
            } => {
                configuration.validate()?;
                if *minimum_payload_bytes == 0 || *maximum_total_sidecar_bytes == 0 {
                    return Err(error(
                        "REPLICA_INTEGRITY_CONFIG",
                        "generation Merkle threshold and total sidecar limit must be nonzero",
                    ));
                }
                Ok(())
            }
        }
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-integrity-policy-v1\0");
        match self {
            Self::FlatV2 => hasher.update(&[0]),
            Self::MerkleV1 {
                configuration,
                minimum_payload_bytes,
                maximum_total_sidecar_bytes,
            } => {
                hasher.update(&[1]);
                hasher.update(&configuration.algorithm.id.to_be_bytes());
                hasher.update(&configuration.algorithm.version.to_be_bytes());
                hasher.update(&configuration.leaf_bytes.to_be_bytes());
                hasher.update(&(configuration.algorithm_config.len() as u64).to_be_bytes());
                hasher.update(&configuration.algorithm_config);
                hasher.update(&minimum_payload_bytes.to_be_bytes());
                hasher.update(&maximum_total_sidecar_bytes.to_be_bytes())
            }
        };
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    pub(crate) fn configuration_for(
        &self,
        relative_path: &str,
        payload_bytes: u64,
    ) -> Option<&TreeConfiguration> {
        match self {
            Self::MerkleV1 {
                configuration,
                minimum_payload_bytes,
                ..
            } if relative_path != RECEIVER_CONTROL_PATH
                && relative_path.starts_with(DATABASE_PREFIX)
                && payload_bytes >= *minimum_payload_bytes =>
            {
                Some(configuration)
            }
            _ => None,
        }
    }

    pub(crate) fn maximum_total_sidecar_bytes(&self) -> u64 {
        match self {
            Self::FlatV2 => 0,
            Self::MerkleV1 {
                maximum_total_sidecar_bytes,
                ..
            } => *maximum_total_sidecar_bytes,
        }
    }

    pub fn required_algorithm(&self) -> Option<AlgorithmKey> {
        match self {
            Self::FlatV2 => None,
            Self::MerkleV1 { configuration, .. } => Some(configuration.algorithm),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationBuildFile {
    pub(crate) relative_path: String,
    pub(crate) bytes: u64,
    pub(crate) expected_digest: Option<Digest>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct GenerationIntegrityBuildReceipt {
    pub(crate) policy_digest: Digest,
    pub(crate) generation_digest: Digest,
    pub(crate) payload_file_count: u64,
    pub(crate) payload_total_bytes: u64,
    pub(crate) integrity_file_count: u64,
    pub(crate) integrity_total_bytes: u64,
    pub(crate) maximum_resident_bytes: usize,
    pub(crate) reserved_capacity_bytes: u64,
}

impl GenerationIntegrityBuildReceipt {
    pub fn policy_digest(&self) -> &Digest {
        &self.policy_digest
    }

    pub fn generation_digest(&self) -> &Digest {
        &self.generation_digest
    }

    pub const fn payload_file_count(&self) -> u64 {
        self.payload_file_count
    }

    pub const fn payload_total_bytes(&self) -> u64 {
        self.payload_total_bytes
    }

    pub const fn integrity_file_count(&self) -> u64 {
        self.integrity_file_count
    }

    pub const fn integrity_total_bytes(&self) -> u64 {
        self.integrity_total_bytes
    }

    pub const fn maximum_resident_bytes(&self) -> usize {
        self.maximum_resident_bytes
    }

    pub const fn reserved_capacity_bytes(&self) -> u64 {
        self.reserved_capacity_bytes
    }
}

impl GenerationBuildFile {
    pub fn new(
        relative_path: impl Into<String>,
        bytes: u64,
        expected_digest: Option<Digest>,
    ) -> Result<Self> {
        let relative_path = relative_path.into();
        validate_path(&relative_path)?;
        if let Some(digest) = &expected_digest {
            validate_digest(digest, "generation build expected")?;
        }
        Ok(Self {
            relative_path,
            bytes,
            expected_digest,
        })
    }

    pub fn relative_path(&self) -> &str {
        &self.relative_path
    }

    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn expected_digest(&self) -> Option<&Digest> {
        self.expected_digest.as_ref()
    }
}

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

    pub(crate) fn build_plan(
        &self,
        payload_bytes: u64,
        configuration: &TreeConfiguration,
    ) -> Result<TreeBuildPlan> {
        TreeBuildPlan::new(
            payload_bytes,
            configuration.clone(),
            &self.registry,
            self.limits,
        )
    }

    pub(crate) fn reserve_bytes(&self, bytes: usize) -> Result<MemoryReservation> {
        self.memory.reserve(bytes)
    }

    pub(crate) fn reserve(
        &self,
        envelope: &TreeEnvelope,
    ) -> Result<(TreeBuildPlan, MemoryReservation)> {
        let plan = self.plan(envelope)?;
        let reservation = self.memory.reserve(plan.resident_bytes())?;
        Ok((plan, reservation))
    }

    pub(crate) fn paged_plan(
        &self,
        envelope: &TreeEnvelope,
        page_cache: TreePageCacheConfig,
    ) -> Result<TreeReadPlan> {
        envelope.validate()?;
        let configuration = TreeConfiguration::new(
            envelope.descriptor.algorithm,
            envelope.descriptor.leaf_bytes,
            envelope.descriptor.algorithm_config.clone(),
        )?;
        let plan = TreeReadPlan::paged(
            envelope.descriptor.payload_bytes,
            configuration,
            &self.registry,
            self.limits,
            page_cache,
        )?;
        if envelope.sidecar_bytes != plan.sidecar_bytes()
            || envelope.descriptor.leaf_count != plan.leaf_count()
            || envelope.descriptor.node_count != plan.node_count()
            || envelope.descriptor.level_count != plan.level_counts().len() as u32
        {
            return Err(StableError::new(
                "REPLICATION_PACKAGE_CORRUPT",
                "generation integrity envelope differs from its paged runtime plan",
            ));
        }
        Ok(plan)
    }

    pub(crate) fn reserve_paged(
        &self,
        envelope: &TreeEnvelope,
        page_cache: TreePageCacheConfig,
    ) -> Result<(TreeReadPlan, MemoryReservation)> {
        let plan = self.paged_plan(envelope, page_cache)?;
        let reservation = self.memory.reserve(plan.resident_bytes())?;
        Ok((plan, reservation))
    }
}
