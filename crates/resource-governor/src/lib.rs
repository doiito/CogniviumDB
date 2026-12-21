#![forbid(unsafe_code)]

mod capacity;
mod config;
mod context;
pub mod directory_cleanup;
pub mod directory_io;
pub mod durability;
mod filesystem;
mod io;
mod registry;
pub mod stream_io;
pub mod tree_cleanup;

use cognivium_common::{Digest, MemoryUsage, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

pub use capacity::{DeviceCapacityPermit, DeviceCapacityPressure, DeviceCapacitySnapshot};
pub use config::{
    DEFAULT_IO_DEADLINE_SLACK_MILLIS, DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES,
    DEFAULT_ORDERED_IDENTITY_MEMORY_HARD_BYTES, DEFAULT_QUERY_RESULT_MEMORY_HARD_BYTES,
    DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES, IoGovernorConfig, IoWeights, ResourceGovernorConfig,
};
pub use context::{IoContext, IoContextGuard, current_io_context, current_io_context_or};
pub use filesystem::{FilesystemCapacity, filesystem_available_bytes, filesystem_capacity};
pub use io::{
    DeviceIoGovernor, DeviceIoOperationLimits, DeviceIoOperationObserver, DeviceIoOperationReceipt,
    DeviceIoScopedOperation, DeviceIoSnapshot, DeviceIoSnapshotObserver, IoClass, IoClassSnapshot,
    IoDirection, IoOutcome, IoPermit, IoRequest, IoRequestKind, OPERATION_OBSERVER_MEMORY_BYTES,
    WorkloadId,
};
pub use registry::{
    DeviceIdentity, DeviceIoRegistry, DeviceIoRegistrySnapshot, RegisteredDeviceIoSnapshot,
};

#[derive(Debug, Clone)]
pub struct ResourceGovernor {
    config: ResourceGovernorConfig,
    config_digest: Digest,
    retained_memory: SharedMemoryBudget,
    device_io: DeviceIoGovernor,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResourceGovernorSnapshot {
    pub config_digest: Digest,
    pub retained_memory: MemoryUsage,
    pub device_io: DeviceIoSnapshot,
}

impl ResourceGovernor {
    pub fn new(config: ResourceGovernorConfig) -> Result<Self> {
        let device_io = DeviceIoGovernor::new(config.io.clone())?;
        Self::with_device_io(config, device_io)
    }

    pub fn with_device_io(
        config: ResourceGovernorConfig,
        device_io: DeviceIoGovernor,
    ) -> Result<Self> {
        let retained_memory = SharedMemoryBudget::new(config.retained_memory_hard_bytes);
        Self::with_parts(config, device_io, retained_memory)
    }

    /// Binds every database child memory pool to an already-admitted parent
    /// rather than creating an unrelated process root.
    pub fn with_device_io_and_parent_memory(
        config: ResourceGovernorConfig,
        device_io: DeviceIoGovernor,
        parent_memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        config.validate()?;
        if config.retained_memory_hard_bytes > parent_memory.usage().limit {
            return Err(StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                "database retained memory limit exceeds its supplied parent",
            ));
        }
        let retained_memory = parent_memory.child(config.retained_memory_hard_bytes);
        Self::with_parts(config, device_io, retained_memory)
    }

    fn with_parts(
        config: ResourceGovernorConfig,
        device_io: DeviceIoGovernor,
        retained_memory: SharedMemoryBudget,
    ) -> Result<Self> {
        config.validate()?;
        if device_io.config() != &config.io {
            return Err(StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                "injected device governor does not match the resource policy",
            ));
        }
        let encoded = serde_json::to_vec(&config).map_err(|error| {
            StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                format!("resource governor config serialization failed: {error}"),
            )
        })?;
        Ok(Self {
            config,
            config_digest: Digest::blake3(&encoded),
            retained_memory,
            device_io,
        })
    }

    pub fn config(&self) -> &ResourceGovernorConfig {
        &self.config
    }

    pub fn retained_memory(&self) -> &SharedMemoryBudget {
        &self.retained_memory
    }

    pub fn memory_pool(&self, hard_bytes: usize) -> Result<SharedMemoryBudget> {
        self.config.validate_child_memory_limit(hard_bytes)?;
        Ok(self.retained_memory.child(hard_bytes))
    }

    pub fn device_io(&self) -> &DeviceIoGovernor {
        &self.device_io
    }

    pub fn snapshot(&self) -> Result<ResourceGovernorSnapshot> {
        Ok(ResourceGovernorSnapshot {
            config_digest: self.config_digest.clone(),
            retained_memory: self.retained_memory.usage(),
            device_io: self.device_io.snapshot()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_pools_borrow_but_cannot_cross_the_process_boundary() {
        let config = ResourceGovernorConfig {
            retained_memory_hard_bytes: 256,
            query_result_memory_hard_bytes: 128,
            query_wire_memory_hard_bytes: 128,
            ordered_identity_memory_hard_bytes: 128,
            memory_consolidation_memory_hard_bytes: 128,
            page_codec_session_hard_bytes: 128,
            index_artifact_load_hard_bytes: 128,
            index_provider_memory_hard_bytes: 128,
            paged_vector_query_memory_hard_bytes: 128,
            paged_fulltext_query_memory_hard_bytes: 128,
            ..ResourceGovernorConfig::default()
        };
        let governor = ResourceGovernor::new(config).unwrap();
        let first = governor.memory_pool(256).unwrap();
        let second = governor.memory_pool(256).unwrap();
        let held = first.reserve(200).unwrap();
        assert!(second.reserve(100).is_err());
        assert_eq!(governor.snapshot().unwrap().retained_memory.used, 200);
        drop(held);
        assert_eq!(governor.snapshot().unwrap().retained_memory.used, 0);
    }

    #[test]
    fn database_memory_root_can_be_bound_to_an_existing_parent() {
        let config = ResourceGovernorConfig::default();
        let device_io = DeviceIoGovernor::new(config.io.clone()).unwrap();
        let too_small = SharedMemoryBudget::new(config.retained_memory_hard_bytes - 1);
        assert_eq!(
            ResourceGovernor::with_device_io_and_parent_memory(
                config.clone(),
                device_io.clone(),
                &too_small,
            )
            .unwrap_err()
            .code,
            "RESOURCE_GOVERNOR_CONFIG"
        );
        assert_eq!(too_small.usage().used, 0);

        let parent = SharedMemoryBudget::new(config.retained_memory_hard_bytes);
        let governor =
            ResourceGovernor::with_device_io_and_parent_memory(config, device_io, &parent).unwrap();
        let pool = governor.memory_pool(1024).unwrap();
        let held = pool.reserve(127).unwrap();
        assert_eq!(parent.usage().used, 127);
        assert_eq!(governor.snapshot().unwrap().retained_memory.used, 127);
        drop(held);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn snapshot_binds_canonical_config_digest() {
        let first = ResourceGovernor::new(ResourceGovernorConfig::default())
            .unwrap()
            .snapshot()
            .unwrap();
        let second = ResourceGovernor::new(ResourceGovernorConfig::default())
            .unwrap()
            .snapshot()
            .unwrap();
        assert_eq!(first.config_digest, second.config_digest);
        assert_eq!(first.retained_memory.used, 0);
        assert_eq!(first.device_io.device_label, "database-root");
    }

    #[test]
    fn injected_device_policy_must_match_exactly() {
        let config = ResourceGovernorConfig::default();
        let mut different = config.io.clone();
        different.max_queued_operations += 1;
        let device_io = DeviceIoGovernor::new(different).unwrap();
        assert_eq!(
            ResourceGovernor::with_device_io(config, device_io)
                .unwrap_err()
                .code,
            "RESOURCE_GOVERNOR_CONFIG"
        );
    }
}
