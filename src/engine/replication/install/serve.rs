use std::sync::Arc;

use cognivium_replication_local::{InstalledGeneration, LocalGenerationReader};
use cognivium_resource_governor::ResourceGovernor;

use super::super::*;
use super::generation::{ManagedGenerationRuntime, validate_generation_context_mode};
use super::verify::verify_generation_database_inventory;

#[derive(Debug, Clone, Copy)]
enum ManagedReplicaOpenMode {
    OnlineService,
    Verification,
}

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
        Self::open_managed_replica_inner(config, runtime, ManagedReplicaOpenMode::OnlineService)
            .map(|(database, _)| database)
    }

    /// Verifies a managed replica under a shared, read-only root lease. The
    /// opening proof is returned directly, without a second full scan.
    pub fn verify_managed_replica(config: DatabaseConfig) -> Result<VerificationReport> {
        Self::verify_managed_replica_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn verify_managed_replica_with_runtime(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<VerificationReport> {
        let (database, verification) = Self::open_managed_replica_inner(
            config,
            runtime,
            ManagedReplicaOpenMode::Verification,
        )?;
        drop(database);
        Ok(verification)
    }

    fn open_managed_replica_inner(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
        mode: ManagedReplicaOpenMode,
    ) -> Result<(Self, VerificationReport)> {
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
            Arc::new(match mode {
                ManagedReplicaOpenMode::OnlineService => {
                    generation_runtime.open_reader(&managed_root, root_io, config.replication)?
                }
                ManagedReplicaOpenMode::Verification => generation_runtime
                    .open_verification_reader(&managed_root, root_io, config.replication)?,
            });
        let expected = reader
            .current()
            .map_err(replication_error)?
            .ok_or_else(|| {
                Error::IncompatibleFormat("managed replica has no current generation".into())
            })?;
        let (database, verification) = Self::open_managed_generation_verified(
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
        Ok((database, verification))
    }

    pub(super) fn open_managed_generation(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
        expected: &InstalledGeneration,
        root_lease: Option<Arc<LocalGenerationReader>>,
        resources: Option<ResourceGovernor>,
    ) -> Result<Self> {
        Self::open_managed_generation_verified(config, runtime, expected, root_lease, resources)
            .map(|(database, _)| database)
    }

    fn open_managed_generation_verified(
        mut config: DatabaseConfig,
        runtime: DatabaseRuntime,
        expected: &InstalledGeneration,
        root_lease: Option<Arc<LocalGenerationReader>>,
        resources: Option<ResourceGovernor>,
    ) -> Result<(Self, VerificationReport)> {
        validate_generation_context_mode(&config, &expected.manifest)?;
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
        Ok((database, verification))
    }
}
