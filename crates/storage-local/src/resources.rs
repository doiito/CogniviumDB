use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_storage_columnar::ColumnCodecRegistry;
use std::sync::Arc;

use crate::LocalStorageConfig;

#[derive(Debug, Clone)]
pub struct StorageResources {
    retained_memory: SharedMemoryBudget,
    columnar_read_memory: SharedMemoryBudget,
    column_codecs: Arc<ColumnCodecRegistry>,
    device_io: DeviceIoGovernor,
}

impl StorageResources {
    pub fn new(
        retained_memory: SharedMemoryBudget,
        column_codecs: Arc<ColumnCodecRegistry>,
        device_io: DeviceIoGovernor,
    ) -> Self {
        Self::new_with_columnar_memory(
            retained_memory.clone(),
            retained_memory,
            column_codecs,
            device_io,
        )
    }

    pub fn new_with_columnar_memory(
        retained_memory: SharedMemoryBudget,
        columnar_read_memory: SharedMemoryBudget,
        column_codecs: Arc<ColumnCodecRegistry>,
        device_io: DeviceIoGovernor,
    ) -> Self {
        Self {
            retained_memory,
            columnar_read_memory,
            column_codecs,
            device_io,
        }
    }

    pub fn retained_memory(&self) -> &SharedMemoryBudget {
        &self.retained_memory
    }

    pub fn columnar_read_memory(&self) -> &SharedMemoryBudget {
        &self.columnar_read_memory
    }

    pub fn device_io(&self) -> &DeviceIoGovernor {
        &self.device_io
    }

    pub fn column_codecs(&self) -> &Arc<ColumnCodecRegistry> {
        &self.column_codecs
    }

    pub(crate) fn isolated(config: &LocalStorageConfig) -> Result<Self> {
        let columnar_limit = config
            .columnar
            .max_cached_row_group_bytes
            .checked_add(config.columnar.max_filter_cache_bytes)
            .and_then(|bytes| bytes.checked_add(config.columnar.max_row_group_bytes))
            .and_then(|bytes| bytes.checked_add(config.columnar.max_row_group_bytes))
            .and_then(|bytes| bytes.checked_add(config.columnar.max_row_group_bytes))
            .and_then(|bytes| bytes.checked_add(config.columnar.max_read_extent_bytes))
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_STORAGE_RESOURCES",
                    "isolated storage memory limit overflow",
                )
            })?;
        let root_limit = config
            .memtable_retained_hard_bytes
            .checked_add(columnar_limit)
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_STORAGE_RESOURCES",
                    "isolated storage memory limit overflow",
                )
            })?;
        let root = SharedMemoryBudget::new(root_limit);
        Ok(Self {
            retained_memory: root.child(config.memtable_retained_hard_bytes),
            columnar_read_memory: root.child(columnar_limit),
            column_codecs: Arc::new(ColumnCodecRegistry::with_builtins()),
            device_io: DeviceIoGovernor::new(IoGovernorConfig::default())?,
        })
    }

    pub(crate) fn validate(&self, config: &LocalStorageConfig) -> Result<()> {
        if self.retained_memory.usage().limit < config.memtable_retained_hard_bytes {
            return Err(StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "storage retained-memory pool is smaller than the configured memtable limit",
            ));
        }
        let columnar_limit = self.columnar_read_memory.usage().limit;
        if columnar_limit < config.columnar.max_cached_row_group_bytes
            || columnar_limit < config.columnar.max_filter_cache_bytes
            || columnar_limit < config.columnar.max_row_group_bytes
        {
            return Err(StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "storage columnar-read pool is smaller than a configured cache or source-buffer limit",
            ));
        }
        self.device_io.config().validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injected_memory_pool_must_cover_the_storage_hard_limit() {
        let config = LocalStorageConfig {
            memtable_retained_hard_bytes: 1024,
            ..LocalStorageConfig::default()
        };
        let resources = StorageResources::new(
            SharedMemoryBudget::new(1023),
            Arc::new(ColumnCodecRegistry::with_builtins()),
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        );
        assert_eq!(
            resources.validate(&config).unwrap_err().code,
            "INVALID_STORAGE_RESOURCES"
        );
    }
}
