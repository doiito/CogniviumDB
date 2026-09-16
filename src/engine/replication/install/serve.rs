use cognivium_replication_local::LocalGenerationStore;

use super::super::*;

impl Database {
    /// Open the generation named by a managed replica root without modifying
    /// any byte in that immutable generation.
    pub fn open_managed_replica(config: DatabaseConfig) -> Result<Self> {
        Self::open_managed_replica_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn open_managed_replica_with_runtime(
        mut config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<Self> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica service requires ReadOnlyReplica access mode".into(),
            ));
        }
        let managed_root = config.data_dir.clone();
        let root_io = runtime.acquire_existing_directory(&managed_root, &config.resources.io)?;
        let store = LocalGenerationStore::open(&managed_root, root_io, config.replication)
            .map_err(replication_error)?;
        let expected = store.current().map_err(replication_error)?.ok_or_else(|| {
            Error::IncompatibleFormat("managed replica has no current generation".into())
        })?;
        config.data_dir = expected.path.join("database");
        let database = Self::open_inner(
            config,
            runtime,
            DatabaseLockMode::ExistingReadOnly,
            Some(store),
        )?;
        let verification = database.verify()?;
        if verification.commit_seq != expected.manifest.receiver.installed_head {
            return Err(corrupt_message(
                "managed replica database head differs from receiver authority",
            ));
        }
        let reopened = database
            ._managed_replica
            .as_ref()
            .ok_or_else(|| corrupt_message("managed replica root lease is absent"))?
            .current()
            .map_err(replication_error)?
            .ok_or_else(|| corrupt_message("managed replica current disappeared while opening"))?;
        if reopened != expected {
            return Err(corrupt_message(
                "managed replica generation changed while opening read-only database",
            ));
        }
        Ok(database)
    }
}
