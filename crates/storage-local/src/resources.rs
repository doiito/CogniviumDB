use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, maximum_encode_memory_bytes, maximum_isolated_columnar_memory_bytes,
};
use std::sync::Arc;

use crate::LocalStorageConfig;

#[derive(Debug, Clone)]
pub struct StorageResources {
    retained_memory: SharedMemoryBudget,
    columnar_read_memory: SharedMemoryBudget,
    metadata_memory: SharedMemoryBudget,
    column_codecs: Arc<ColumnCodecRegistry>,
    device_io: DeviceIoGovernor,
}

impl StorageResources {
    pub fn new(
        retained_memory: SharedMemoryBudget,
        column_codecs: Arc<ColumnCodecRegistry>,
        device_io: DeviceIoGovernor,
    ) -> Self {
        Self::new_with_memory_domains(
            retained_memory.clone(),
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
        Self::new_with_memory_domains(
            retained_memory.clone(),
            columnar_read_memory,
            retained_memory,
            column_codecs,
            device_io,
        )
    }

    pub fn new_with_memory_domains(
        retained_memory: SharedMemoryBudget,
        columnar_read_memory: SharedMemoryBudget,
        metadata_memory: SharedMemoryBudget,
        column_codecs: Arc<ColumnCodecRegistry>,
        device_io: DeviceIoGovernor,
    ) -> Self {
        Self {
            retained_memory,
            columnar_read_memory,
            metadata_memory,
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

    pub fn metadata_memory(&self) -> &SharedMemoryBudget {
        &self.metadata_memory
    }

    pub fn device_io(&self) -> &DeviceIoGovernor {
        &self.device_io
    }

    pub fn column_codecs(&self) -> &Arc<ColumnCodecRegistry> {
        &self.column_codecs
    }

    pub(crate) fn isolated(config: &LocalStorageConfig) -> Result<Self> {
        let columnar_limit =
            maximum_isolated_columnar_memory_bytes(&config.columnar).map_err(|_| {
                StableError::new(
                    "INVALID_STORAGE_RESOURCES",
                    "isolated storage memory limit overflow",
                )
            })?;
        let root_limit = config
            .memtable_retained_hard_bytes
            .checked_add(columnar_limit)
            .and_then(|bytes| bytes.checked_add(config.metadata_scan_memory_hard_bytes))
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
            metadata_memory: root.child(config.metadata_scan_memory_hard_bytes),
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
        if self.metadata_memory.usage().limit < config.metadata_scan_memory_hard_bytes {
            return Err(StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "storage metadata-memory pool is smaller than the configured scan limit",
            ));
        }
        if self.retained_memory.shares_account(&self.metadata_memory)
            && self.retained_memory.usage().limit
                < config
                    .memtable_retained_hard_bytes
                    .checked_add(config.metadata_scan_memory_hard_bytes)
                    .ok_or_else(|| {
                        StableError::new(
                            "INVALID_STORAGE_RESOURCES",
                            "combined storage memory requirement overflow",
                        )
                    })?
        {
            return Err(StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "shared storage memory account cannot cover memtable and metadata limits together",
            ));
        }
        let columnar_limit = self.columnar_read_memory.usage().limit;
        let maximum_encode = maximum_encode_memory_bytes(&config.columnar).map_err(|_| {
            StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "columnar writer memory requirement overflow",
            )
        })?;
        if columnar_limit < config.columnar.max_cached_row_group_bytes
            || columnar_limit < config.columnar.max_filter_cache_bytes
            || columnar_limit < config.columnar.max_row_group_bytes
            || columnar_limit < maximum_encode
        {
            return Err(StableError::new(
                "INVALID_STORAGE_RESOURCES",
                "storage columnar pool is smaller than a configured read or writer memory limit",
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

    #[test]
    fn metadata_pool_must_cover_the_configured_collection_and_stream_peak() {
        let config = LocalStorageConfig::default();
        let isolated = StorageResources::isolated(&config).unwrap();
        let resources = StorageResources::new_with_memory_domains(
            isolated.retained_memory().clone(),
            isolated.columnar_read_memory().clone(),
            SharedMemoryBudget::new(config.metadata_scan_memory_hard_bytes - 1),
            isolated.column_codecs().clone(),
            isolated.device_io().clone(),
        );
        let error = resources.validate(&config).unwrap_err();
        assert_eq!(error.code, "INVALID_STORAGE_RESOURCES");
        assert!(error.message.contains("metadata-memory"));
    }

    #[test]
    fn shared_metadata_and_memtable_account_must_cover_both_local_caps() {
        let config = LocalStorageConfig {
            memtable_retained_hard_bytes: 1_024,
            ..LocalStorageConfig::default()
        };
        let isolated = StorageResources::isolated(&config).unwrap();
        let shared = SharedMemoryBudget::new(config.metadata_scan_memory_hard_bytes);
        let resources = StorageResources::new_with_memory_domains(
            shared.clone(),
            isolated.columnar_read_memory().clone(),
            shared,
            isolated.column_codecs().clone(),
            isolated.device_io().clone(),
        );
        let error = resources.validate(&config).unwrap_err();
        assert_eq!(error.code, "INVALID_STORAGE_RESOURCES");
        assert!(error.message.contains("cannot cover memtable and metadata"));
    }
}
