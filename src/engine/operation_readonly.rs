use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_resource_governor::{
    DeviceIoOperationLimits, DeviceIoOperationObserver, ResourceGovernor,
};

use super::{
    Database, DatabaseAccessMode, DatabaseConfig, DatabaseLockMode, DatabaseRuntime, Error, Result,
    resource_error,
};

impl Database {
    /// Opens an existing replica under one parent's memory budget and one
    /// operation-scoped device admission ledger. The returned observer is only
    /// a device-I/O receipt, not a complete semantic-verification receipt.
    pub fn open_read_only_observed(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
        parent_memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<(Self, DeviceIoOperationObserver)> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "observed read-only open requires ReadOnlyReplica access mode".into(),
            ));
        }
        let base_io = runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let (observed_io, observer) = base_io
            .observe_read_operation(parent_memory, limits, deadline)
            .map_err(resource_error)?;
        let runtime = runtime.with_operation_device(
            &config.data_dir,
            &config.resources.io,
            observed_io.clone(),
        )?;
        let resources = ResourceGovernor::with_device_io_and_parent_memory(
            config.resources.clone(),
            observed_io,
            parent_memory,
        )
        .map_err(resource_error)?;
        let database = Database::open_inner(
            config,
            runtime,
            DatabaseLockMode::ExistingReadOnly,
            None,
            Some(resources),
        )?;
        Ok((database, observer))
    }
}
