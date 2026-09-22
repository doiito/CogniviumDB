use std::sync::Arc;

use cognivium_replication_local::{InstalledGeneration, LocalGenerationReader};
use cognivium_resource_governor::ResourceGovernor;

use super::super::*;
use super::generation::ManagedGenerationRuntime;
use super::verify::verify_generation_database_inventory;

impl Database {
    /// Open the generation named by a managed replica root without modifying
    /// any byte in that immutable generation.
    pub fn open_managed_replica(config: DatabaseConfig) -> Result<Self> {
        Self::open_managed_replica_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn open_managed_replica_with_runtime(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<Self> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica service requires ReadOnlyReplica access mode".into(),
            ));
        }
        let managed_root = config.data_dir.clone();
        let root_io = runtime.acquire_existing_directory(&managed_root, &config.resources.io)?;
        let resources = ResourceGovernor::with_device_io(config.resources.clone(), root_io.clone())
            .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &resources,
            runtime.integrity_tree_registry(),
        )?;
        let reader =
            Arc::new(generation_runtime.open_reader(&managed_root, root_io, config.replication)?);
        let expected = reader
            .current()
            .map_err(replication_error)?
            .ok_or_else(|| {
                Error::IncompatibleFormat("managed replica has no current generation".into())
            })?;
        let database = Self::open_managed_generation(
            config,
            runtime,
            &expected,
            Some(reader.clone()),
            Some(resources),
        )?;
        let reopened = reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| corrupt_message("managed replica current disappeared while opening"))?;
        if reopened
            != expected
                .manifest
                .generation_name()
                .map_err(replication_error)?
        {
            return Err(corrupt_message(
                "managed replica generation changed while opening read-only database",
            ));
        }
        Ok(database)
    }

    pub(super) fn open_managed_generation(
        mut config: DatabaseConfig,
        runtime: DatabaseRuntime,
        expected: &InstalledGeneration,
        root_lease: Option<Arc<LocalGenerationReader>>,
        resources: Option<ResourceGovernor>,
    ) -> Result<Self> {
        config.data_dir = expected.path.join("database");
        let database = Self::open_inner(
            config,
            runtime,
            DatabaseLockMode::ExistingReadOnly,
            root_lease,
            resources,
        )?;
        let verification = database.verify()?;
        if verification.commit_seq != expected.manifest.receiver.installed_head {
            return Err(corrupt_message(
                "managed replica database head differs from receiver authority",
            ));
        }
        verify_generation_database_inventory(&database, &expected.manifest)?;
        Ok(database)
    }
}
