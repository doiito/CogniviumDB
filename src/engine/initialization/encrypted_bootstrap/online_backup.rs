//! The public backup captures original owners under Engine and performs all I/O outside it.
use super::artifact_backup::CapturedIndexArtifactBackup;
use super::captured_backup_data::CapturedRootBackupData;
use super::*;
use crate::engine::encrypted_replication::CapturedEncryptedSourceBackup;

pub(super) struct CapturedOnlineBackup {
    data: CapturedRootBackupData,
    artifacts: Arc<CapturedIndexArtifactBackup>,
    source: Option<CapturedEncryptedSourceBackup>,
    directory: PathBuf,
    io: DeviceIoGovernor,
    target: EncryptedBootstrapResources,
    parent: SharedMemoryBudget,
    deadline: Deadline,
    _memory: MemoryReservation,
}

impl EncryptedReplayedBootstrap {
    pub(super) fn capture_online_backup(
        &mut self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        source: Option<CapturedEncryptedSourceBackup>,
        destination: DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<CapturedOnlineBackup> {
        if config.data_dir != self.database_dir
            || self.state.commit_seq != self.wal.head()
            || self.storage.head().map_err(storage_error)?.0 != self.wal.head()
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted backup owner paths or heads disagree".into(),
            });
        }
        if !self
            .backup_catalog_memory
            .shares_account(replay.catalog_memory)
        {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_BACKUP_CATALOG_ACCOUNT".into(),
                message: "encrypted backup requires its original catalog account".into(),
            });
        }
        let requested = source
            .as_ref()
            .map_or(deadline, |source| deadline.min(source.deadline()));
        let io = bind(&self.backup_governor, requested)?;
        let deadline = io
            .operation_deadline(requested)
            .map_err(encrypted_index_artifact_error)?;
        let destination = bind(&destination, deadline)?;
        let root = &self.backup_root;
        let mut bytes = add(
            size_of::<CapturedOnlineBackup>() + 512,
            mul(
                self.database_dir.as_os_str().len() + "/DATABASE_ID".len() + 64,
                8,
            )?,
        )?;
        bytes = add(bytes, root.active_key_id.len())?;
        bytes = add(
            bytes,
            mul(root.historical_key_ids.len(), size_of::<String>() + 64)?,
        )?;
        for key in &root.historical_key_ids {
            bytes = add(bytes, key.len())?;
        }
        // Two root marker plan rows and their original I/O bindings are not
        // supplied by the WAL/Storage/pack or artifact inventory.
        bytes = add(bytes, super::artifact_backup::plan_nodes_charge(0, 2)?)?;
        let memory = self
            .backup_catalog_memory
            .reserve(bytes)
            .map_err(encrypted_index_artifact_error)?;
        let artifacts = self.capture_index_artifact_backup(deadline)?;
        let data = self.capture_root_backup_data(artifacts.clone())?;
        Ok(CapturedOnlineBackup {
            data,
            artifacts,
            source,
            directory: self.database_dir.clone(),
            io,
            target: self.backup_target_resources(config, destination),
            parent: self.backup_catalog_memory.clone(),
            deadline,
            _memory: memory,
        })
    }
}

impl CapturedOnlineBackup {
    pub(super) fn publish(
        self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        output: &Path,
    ) -> Result<BackupManifest> {
        let Self {
            data,
            artifacts,
            source,
            directory,
            io,
            target,
            parent,
            deadline,
            _memory,
        } = self;
        let head = data.head();
        io.operation_deadline(deadline)
            .map_err(encrypted_index_artifact_error)?;
        encrypted_root::validate(
            &directory,
            target.root.database_id,
            &io,
            IoContext::maintenance(),
        )?;
        let source = source.map(|source| source.prepare()).transpose()?;
        let source_metadata = source.as_ref().map(|source| source.metadata());
        let mut plan = BackupPlan::new(BackupLimits::default())
            .and_then(|plan| plan.with_source_owner_memory(&parent))
            .map_err(crate::engine::backup::backup_error)?;
        if let Some(digest) = crate::engine::backup::hook_trust_snapshot_digest(config)? {
            plan = plan
                .with_hook_trust_snapshot_digest(digest)
                .map_err(crate::engine::backup::backup_error)?;
        }
        for name in ["FORMAT", "DATABASE_ID"] {
            crate::engine::backup::add_source(
                &mut plan,
                name.into(),
                directory.join(name),
                None,
                &io,
            )?;
            plan.bind_source_io(name, &io)
                .map_err(crate::engine::backup::backup_error)?;
        }
        data.authenticate_into_plan(config, replay, &mut plan)?;
        artifacts.authenticate()?.add_to_plan(&mut plan)?;
        if let Some(source) = source {
            let nodes = super::artifact_backup::plan_nodes_charge(
                plan.sources().len(),
                source.file_count(),
            )?;
            plan = source.add_to_plan(plan, nodes)?;
        }
        let backup_io = BackupIo::new(io, target.governor.clone(), IoContext::bulk())
            .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
            .map_err(crate::engine::backup::backup_error)?;
        // Retain the original resource sponsors and endpoint to the publisher's
        // final durable marker. No Runtime, Engine or Source guard is borrowed.
        cognivium_backup_local::publish_with_io(
            plan,
            output,
            head,
            crate::engine::now_millis(),
            &backup_io,
            |path| {
                let mut config = config.clone();
                config.data_dir = path.to_path_buf();
                let result = if let Some(metadata) = &source_metadata {
                    EncryptedBootstrap::verify_encrypted_replication_backup(
                        &config, &target, metadata, None,
                    )
                    .and_then(|_| {
                        EncryptedBootstrap::validate_backup_target(
                            &config,
                            &target,
                            replay,
                            head,
                            BackupTargetLayout::Unpublished,
                            true,
                        )
                    })
                } else {
                    EncryptedBootstrap::validate_existing_backup_target(
                        &config, &target, replay, head,
                    )
                };
                result.map_err(|error| match error {
                    Error::Backpressure { code, message } => StableError {
                        code,
                        message,
                        retryable: true,
                    },
                    other => StableError::new("BACKUP_CORRUPT", other.to_string()),
                })
            },
        )
        .map_err(crate::engine::backup::backup_error)
    }
}

fn bind(io: &DeviceIoGovernor, deadline: Deadline) -> Result<DeviceIoGovernor> {
    io.run_with_inherited_deadline(Some(deadline), || io.for_source_operation(io))
        .map_err(encrypted_index_artifact_error)
}
fn overflow() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_ONLINE_BACKUP_MEMORY".into(),
        message: "online backup metadata overflows".into(),
    }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
