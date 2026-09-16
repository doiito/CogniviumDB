//! Snapshot coordination only; file publication belongs to backup-local.
use super::*;
use cognivium_backup_local::{BackupIo, BackupLimits, BackupPlan, BackupSource};
use cognivium_common::{StableError, stream_io::FileIntegrity};

impl Database {
    pub fn backup(&self, output: &Path) -> Result<BackupManifest> {
        self.backup_inner(output, None)
    }

    #[cfg(feature = "fault-injection")]
    pub fn backup_with_faults(
        &self,
        output: &Path,
        controller: cognivium_backup_local::FaultController,
    ) -> Result<BackupManifest> {
        self.backup_inner(output, Some(controller))
    }

    fn backup_inner(
        &self,
        output: &Path,
        #[cfg(feature = "fault-injection")] controller: Option<
            cognivium_backup_local::FaultController,
        >,
        #[cfg(not(feature = "fault-injection"))] _controller: Option<()>,
    ) -> Result<BackupManifest> {
        let output_parent = output.parent().filter(|path| !path.as_os_str().is_empty());
        let output_parent = output_parent.unwrap_or_else(|| Path::new("."));
        let destination_io = self
            .device_io_runtime
            .acquire_existing_directory(output_parent, &self.config.resources.io)?;
        let replication_backup = self.replication.backup_view()?;
        let _commit_guard = self.lock_consistent_read()?;
        let backup_io = BackupIo::new(
            self.resource_governor.device_io().clone(),
            destination_io,
            cognivium_resource_governor::IoContext::bulk(),
        )
        .with_capacity_emergency_reserve_bytes(self.config.backup_capacity_emergency_reserve_bytes)
        .map_err(resource_error)?;
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let (wal_files, wal_snapshot, wal_recovery_memory) = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            let snapshot = wal.snapshot();
            if snapshot.head != seq {
                return Err(corrupt_message("backup WAL head differs from state"));
            }
            (wal.backup_files()?, snapshot, wal.recovery_memory().clone())
        };
        let storage_backup = self.storage.backup_view().map_err(storage_error)?;
        let mut plan = BackupPlan::new(BackupLimits::default()).map_err(backup_error)?;
        for (name, bytes) in [
            ("FORMAT", FORMAT_CONTENT.as_bytes()),
            ("CURRENT", b"wal/MANIFEST.json\n".as_slice()),
        ] {
            add_source(
                &mut plan,
                name.into(),
                self.config.data_dir.join(name),
                Some(&FileIntegrity {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(bytes),
                }),
            )?;
        }
        if let Some(anchor) = &wal_snapshot.retention_anchor {
            let descriptor = recovery_pack::descriptor_from_anchor(anchor)?;
            add_source(
                &mut plan,
                anchor.artifact_path.clone(),
                recovery_pack::directory(&self.config.data_dir).join(&descriptor.file_name),
                Some(&FileIntegrity {
                    bytes: descriptor.bytes,
                    digest: descriptor.digest,
                }),
            )?;
        }
        for source in wal_files {
            let name = source
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or_else(|| corrupt_message("invalid WAL backup name"))?;
            add_source(&mut plan, format!("wal/{name}"), source, None)?;
        }
        for source in storage_backup.files() {
            let name = source
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or_else(|| corrupt_message("invalid storage backup name"))?;
            let proof = storage_backup
                .integrity(source)
                .ok_or_else(|| corrupt_message("storage backup lacks integrity proof"))?;
            add_source(
                &mut plan,
                format!("base/{name}"),
                source.clone(),
                Some(proof),
            )?;
        }
        for file in &replication_backup.files {
            add_source(
                &mut plan,
                Path::new("replication")
                    .join(&file.relative_path)
                    .to_string_lossy()
                    .into_owned(),
                file.source.clone(),
                Some(&file.integrity),
            )?;
        }
        let artifact_io_scope = cognivium_resource_governor::IoContext::bulk()
            .enter()
            .map_err(resource_error)?;
        {
            let state = self.state.read().map_err(lock_error)?;
            for id in [
                "claim-fulltext",
                "claim-vector",
                "claim-graph",
                "claim-graph-analytics",
            ] {
                for record in state
                    .catalog
                    .index_catalog
                    .records(&IndexId::parse(id).map_err(index_error)?)
                    .map_err(index_error)?
                {
                    let Some(binding) = &record.artifact else {
                        continue;
                    };
                    if record.state == LifecycleState::Reclaimed {
                        continue;
                    }
                    let key = ArtifactKey {
                        index_id: record.descriptor.id,
                        generation: record.descriptor.generation,
                    };
                    add_artifact_generation(
                        &mut plan,
                        &self.artifact_store,
                        &key,
                        &binding.manifest_digest,
                    )?;
                }
            }
            for record in state
                .catalog
                .retention_catalog
                .records()
                .map_err(integration_corruption)?
            {
                let Some(binding) = &record.artifact else {
                    continue;
                };
                if record.state == RetentionLifecycleState::Reclaimed {
                    continue;
                }
                let key = ArtifactKey {
                    index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID)
                        .map_err(index_error)?,
                    generation: record.descriptor.generation,
                };
                add_artifact_generation(
                    &mut plan,
                    &self.artifact_store,
                    &key,
                    &binding.manifest_digest,
                )?;
            }
        }
        drop(artifact_io_scope);
        let validation_io = backup_io.destination().clone();
        let validate = |target: &Path| -> cognivium_common::Result<()> {
            let mut target_config = self.config.clone();
            target_config.data_dir = target.to_path_buf();
            recovery::visit_validated_records(
                &target_config,
                &wal_snapshot,
                recovery::HistoryResources {
                    device_io: &validation_io,
                    recovery_memory: &wal_recovery_memory,
                    context: cognivium_resource_governor::IoContext::bulk(),
                    page_codecs: &self.page_codecs,
                    namespace_counters: Some(&self.recovery_pack_namespace),
                },
                |_| Ok(()),
            )
            .map_err(|error| StableError::new("BACKUP_CORRUPT", error.to_string()))
        };
        #[cfg(feature = "fault-injection")]
        if let Some(controller) = controller {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cognivium_backup_local::publish_with_faults_and_io(
                    plan,
                    output,
                    seq,
                    now_millis(),
                    &backup_io,
                    validate,
                    controller,
                )
            }));
            // Fault-unwind is confined to the destination. Release source leases
            // outside the unwind so test-mode panics cannot poison source locks.
            drop(storage_backup);
            drop(_commit_guard);
            drop(replication_backup);
            return match result {
                Ok(result) => result.map_err(backup_error),
                Err(payload) => std::panic::resume_unwind(payload),
            };
        }
        cognivium_backup_local::publish_with_io(
            plan,
            output,
            seq,
            now_millis(),
            &backup_io,
            validate,
        )
        .map_err(backup_error)
    }
}

fn add_artifact_generation(
    plan: &mut BackupPlan,
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    expected_manifest: &Digest,
) -> Result<()> {
    let view = store.export_view(key, expected_manifest).map_err(|error| {
        let code = error.code.clone();
        let retryable = error.retryable;
        let message = format!(
            "index {} generation {} artifact export failed: {}",
            key.index_id.as_str(),
            key.generation.0,
            error.message
        );
        index_error(StableError {
            code,
            message,
            retryable,
        })
    })?;
    for (relative, (source, integrity)) in view.files {
        add_source(
            plan,
            format!("index-artifacts/{relative}"),
            source,
            Some(&integrity),
        )?;
    }
    Ok(())
}

fn add_source(
    plan: &mut BackupPlan,
    name: String,
    source: PathBuf,
    integrity: Option<&FileIntegrity>,
) -> Result<()> {
    let bytes = integrity.map_or_else(
        || fs::metadata(&source).map(|m| m.len()),
        |proof| Ok(proof.bytes),
    )?;
    plan.add(
        name,
        BackupSource {
            source,
            bytes,
            expected_digest: integrity.map(|proof| proof.digest.clone()),
        },
    )
    .map_err(backup_error)
}
pub(super) fn backup_error(error: StableError) -> Error {
    if error.code == "BACKUP_EXISTS" {
        Error::Conflict(error.message)
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::Corruption {
            offset: 0,
            reason: format!("{}: {}", error.code, error.message),
        }
    }
}
