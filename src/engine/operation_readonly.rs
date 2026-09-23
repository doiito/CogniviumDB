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
        let resolved = runtime.resolve_operation_device(
            &config.data_dir,
            &config.resources.io,
            limits,
            deadline,
        )?;
        let (observed_io, observer) = resolved
            .governor()
            .observe_read_operation_with_bootstrap_metadata(
                parent_memory,
                limits,
                deadline,
                resolved.receipt().metadata_operations,
            )
            .map_err(resource_error)?;
        let runtime = runtime.with_resolved_operation_device(
            resolved.identity().clone(),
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
