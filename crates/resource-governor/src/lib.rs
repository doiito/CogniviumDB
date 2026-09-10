#![forbid(unsafe_code)]

mod config;
mod context;
mod io;
pub mod stream_io;

use cognivium_common::{Digest, MemoryUsage, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

pub use config::{IoGovernorConfig, IoWeights, ResourceGovernorConfig};
pub use context::{IoContext, IoContextGuard, current_io_context, current_io_context_or};
pub use io::{
    DeviceIoGovernor, DeviceIoSnapshot, IoClass, IoClassSnapshot, IoOutcome, IoPermit, IoRequest,
    IoRequestKind, WorkloadId,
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
        config.validate()?;
        let encoded = serde_json::to_vec(&config).map_err(|error| {
            StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                format!("resource governor config serialization failed: {error}"),
            )
        })?;
        let retained_memory = SharedMemoryBudget::new(config.retained_memory_hard_bytes);
        let device_io = DeviceIoGovernor::new(config.io.clone())?;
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
        if hard_bytes == 0 || hard_bytes > self.config.retained_memory_hard_bytes {
            return Err(StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                "memory pool hard limit must fit the process retained-memory limit",
            ));
        }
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
}
