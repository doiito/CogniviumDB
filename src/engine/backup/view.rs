use super::*;

#[derive(Debug)]
pub(in crate::engine) struct PhysicalBackupPlan {
    pub(in crate::engine) plan: BackupPlan,
    pub(in crate::engine) commit_seq: u64,
    pub(in crate::engine) wal_snapshot: crate::wal::WalSnapshot,
    pub(in crate::engine) wal_recovery_memory: cognivium_wal::WalRecoveryMemory,
}

impl Database {
    /// Runs against the same pinned physical inventory used by backup. Panics
    /// are caught until every source lease has been released, then resumed.
    pub(in crate::engine) fn with_physical_backup_plan<T>(
        &self,
        run: impl FnOnce(PhysicalBackupPlan) -> Result<T>,
    ) -> Result<T> {
        let replication_backup = self.replication.backup_view()?;
        let commit_guard = self.lock_consistent_read()?;
        let commit_seq = self.state.read().map_err(lock_error)?.commit_seq;
        let (wal_files, wal_snapshot, wal_recovery_memory) = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            let snapshot = wal.snapshot();
            if snapshot.head != commit_seq {
                return Err(corrupt_message("backup WAL head differs from state"));
            }
            (wal.backup_files()?, snapshot, wal.recovery_memory().clone())
        };
        let storage_backup = self.storage.backup_view().map_err(storage_error)?;
        let mut plan = BackupPlan::new(BackupLimits::default())
            .and_then(|plan| {
                plan.with_source_owner_memory(self.artifact_store.load_memory_budget())
            })
            .map_err(backup_error)?;
        if let Some(digest) = hook_trust_snapshot_digest(&self.config)? {
            plan = plan
                .with_hook_trust_snapshot_digest(digest)
                .map_err(backup_error)?;
        }
        add_fixed_files(self, &mut plan)?;
        add_wal_files(self, &mut plan, &wal_snapshot, wal_files)?;
        add_storage_files(
            &mut plan,
            &storage_backup,
            self.resource_governor.device_io(),
        )?;
        for file in &replication_backup.files {
            add_source(
                &mut plan,
                Path::new("replication")
                    .join(&file.relative_path)
                    .to_string_lossy()
                    .into_owned(),
                file.source.clone(),
                Some(&file.integrity),
                self.resource_governor.device_io(),
            )?;
        }
        add_artifacts(self, &mut plan)?;
        let physical = PhysicalBackupPlan {
            plan,
            commit_seq,
            wal_snapshot,
            wal_recovery_memory,
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(physical)));
        drop(storage_backup);
        drop(commit_guard);
        drop(replication_backup);
        match outcome {
            Ok(result) => result,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }
}

fn add_fixed_files(database: &Database, plan: &mut BackupPlan) -> Result<()> {
    for (name, bytes) in [
        ("FORMAT", FORMAT_CONTENT.as_bytes()),
        ("CURRENT", b"wal/MANIFEST.json\n".as_slice()),
    ] {
        add_source(
            plan,
            name.into(),
            database.config.data_dir.join(name),
            Some(&FileIntegrity {
                bytes: u64::try_from(bytes.len())
                    .map_err(|_| Error::InvalidInput("fixed file length exceeds u64".into()))?,
                digest: Digest::blake3(bytes),
            }),
            database.resource_governor.device_io(),
        )?;
    }
    Ok(())
}

fn add_wal_files(
    database: &Database,
    plan: &mut BackupPlan,
    snapshot: &crate::wal::WalSnapshot,
    wal_files: Vec<PathBuf>,
) -> Result<()> {
    if let Some(anchor) = &snapshot.retention_anchor {
        let descriptor = recovery_pack::descriptor_from_anchor(anchor)?;
        add_source(
            plan,
            anchor.artifact_path.clone(),
            recovery_pack::directory(&database.config.data_dir).join(&descriptor.file_name),
            Some(&FileIntegrity {
                bytes: descriptor.bytes,
                digest: descriptor.digest,
            }),
            database.resource_governor.device_io(),
        )?;
    }
    for source in wal_files {
        let name = source
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| corrupt_message("invalid WAL backup name"))?;
        add_source(
            plan,
            format!("wal/{name}"),
            source,
            None,
            database.resource_governor.device_io(),
        )?;
    }
    Ok(())
}

fn add_storage_files(
    plan: &mut BackupPlan,
    storage: &cognivium_storage_local::StorageBackupLease<'_>,
    governor: &DeviceIoGovernor,
) -> Result<()> {
    for source in storage.files() {
        let name = source
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| corrupt_message("invalid storage backup name"))?;
        let proof = storage
            .integrity(source)
            .ok_or_else(|| corrupt_message("storage backup lacks integrity proof"))?;
        add_source(
            plan,
            format!("base/{name}"),
            source.clone(),
            Some(proof),
            governor,
        )?;
    }
    Ok(())
}

fn add_artifacts(database: &Database, plan: &mut BackupPlan) -> Result<()> {
    let artifact_io_scope = cognivium_resource_governor::IoContext::bulk()
        .enter()
        .map_err(resource_error)?;
    let state = database.state.read().map_err(lock_error)?;
    state
        .catalog
        .index_catalog
        .visit_bound_artifacts(|id, generation, manifest_digest| {
            let key = ArtifactKey {
                index_id: id.clone(),
                generation,
            };
            add_artifact_generation(
                plan,
                &database.artifact_store,
                &key,
                manifest_digest,
                database.resource_governor.device_io(),
            )
        })
        .map_err(index_error)??;
    let retention_index =
        IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).map_err(index_error)?;
    state
        .catalog
        .retention_catalog
        .visit_bound_artifacts(|generation, manifest_digest| {
            let key = ArtifactKey {
                index_id: retention_index.clone(),
                generation,
            };
            add_artifact_generation(
                plan,
                &database.artifact_store,
                &key,
                manifest_digest,
                database.resource_governor.device_io(),
            )
        })
        .map_err(integration_corruption)??;
    drop(state);
    drop(artifact_io_scope);
    Ok(())
}
