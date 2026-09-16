//! Snapshot coordination only; file publication belongs to backup-local.
use super::*;
use cognivium_backup_local::{BackupIo, BackupLimits, BackupPlan, BackupSource};
use cognivium_common::{StableError, stream_io::FileIntegrity};

pub(super) mod view;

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
        let backup_io = BackupIo::new(
            self.resource_governor.device_io().clone(),
            destination_io,
            cognivium_resource_governor::IoContext::bulk(),
        )
        .with_capacity_emergency_reserve_bytes(self.config.backup_capacity_emergency_reserve_bytes)
        .map_err(resource_error)?;
        self.with_physical_backup_plan(|physical| {
            let validation_io = backup_io.destination().clone();
            let validate = |target: &Path| -> cognivium_common::Result<()> {
                let mut target_config = self.config.clone();
                target_config.data_dir = target.to_path_buf();
                recovery::visit_validated_records(
                    &target_config,
                    &physical.wal_snapshot,
                    recovery::HistoryResources {
                        device_io: &validation_io,
                        recovery_memory: &physical.wal_recovery_memory,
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
                return cognivium_backup_local::publish_with_faults_and_io(
                    physical.plan,
                    output,
                    physical.commit_seq,
                    now_millis(),
                    &backup_io,
                    validate,
                    controller,
                )
                .map_err(backup_error);
            }
            cognivium_backup_local::publish_with_io(
                physical.plan,
                output,
                physical.commit_seq,
                now_millis(),
                &backup_io,
                validate,
            )
            .map_err(backup_error)
        })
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
