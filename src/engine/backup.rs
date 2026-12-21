//! Snapshot coordination only; file publication belongs to backup-local.
use super::*;
use cognivium_backup_local::{BackupIo, BackupLimits, BackupPlan, BackupSource};
use cognivium_common::{StableError, stream_io::FileIntegrity};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

mod install;
pub use install::{BackupInstallMode, BackupInstallReceipt};
pub(super) mod view;

pub(in crate::engine) fn hook_trust_snapshot_digest(
    config: &DatabaseConfig,
) -> Result<Option<Digest>> {
    config
        .hook_trust_snapshot
        .as_ref()
        .map(cognivium_hook_ir::HookTrustSnapshotV2::canonical_digest)
        .transpose()
        .map_err(|_| Error::InvalidInput("Hook trust snapshot identity is invalid".into()))
}

pub(in crate::engine) fn validate_hook_trust_snapshot(
    manifest: &BackupManifest,
    config: &DatabaseConfig,
) -> Result<()> {
    let expected = hook_trust_snapshot_digest(config)?;
    if manifest.hook_trust_snapshot_digest != expected {
        return Err(Error::CodedConflict {
            code: "HOOK_TRUST_SNAPSHOT_MISMATCH".into(),
            message: "backup and operator Hook trust snapshots differ".into(),
        });
    }
    Ok(())
}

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
    governor: &DeviceIoGovernor,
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
    plan.retain_source_owner(view.source_owner())
        .map_err(backup_error)?;
    for (relative, (source, integrity)) in view.files {
        add_source(
            plan,
            format!("index-artifacts/{relative}"),
            source,
            Some(&integrity),
            governor,
        )?;
    }
    Ok(())
}

pub(in crate::engine) fn add_source(
    plan: &mut BackupPlan,
    name: String,
    source: PathBuf,
    integrity: Option<&FileIntegrity>,
    governor: &DeviceIoGovernor,
) -> Result<()> {
    let bytes = match integrity {
        Some(proof) => proof.bytes,
        None => metadata_result_operation(governor, IoContext::maintenance(), || {
            let metadata = fs::symlink_metadata(&source)
                .map_err(|error| StableError::new("BACKUP_SOURCE_IO", error.to_string()))?;
            if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
                return Err(StableError::new(
                    "BACKUP_SOURCE_INVALID",
                    "backup source is not a real regular file",
                ));
            }
            Ok(metadata.len())
        })
        .map_err(backup_error)?,
    };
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

#[cfg(test)]
mod tests {
    mod generation_pins;
    use std::time::Duration;

    use cognivium_common::{Deadline, SharedMemoryBudget};
    use cognivium_resource_governor::{DeviceIoOperationLimits, IoGovernorConfig};

    use super::*;

    #[test]
    fn unproven_backup_source_metadata_uses_the_readonly_operation_budget() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let source = directory.path().join("wal-segment");
        fs::write(&source, b"source").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024,
            maximum_metadata_operations: 1,
        };
        let (observed, observer) = governor
            .observe_read_operation(&memory, limits, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
        add_source(
            &mut plan,
            "wal/first".into(),
            source.clone(),
            None,
            &observed,
        )
        .unwrap();
        assert!(matches!(
            add_source(&mut plan, "wal/second".into(), source.clone(), None, &observed),
            Err(Error::Backpressure { code, .. }) if code == "IO_OPERATION_LIMIT"
        ));
        assert_eq!(plan.sources().len(), 1);
        assert_eq!(plan.sources()["wal/first"].bytes, 6);
        drop(observed);
        let receipt = observer.seal().unwrap();
        assert_eq!(receipt.metadata_operations, 1);
        assert_eq!(receipt.completed_write_bytes, 0);
        assert_eq!(fs::read(&source).unwrap(), b"source");

        let proof = FileIntegrity {
            bytes: 6,
            digest: Digest::blake3(b"source"),
        };
        let (observed, observer) = governor
            .observe_read_operation(&memory, limits, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let mut proven = BackupPlan::new(BackupLimits::default()).unwrap();
        add_source(
            &mut proven,
            "wal/proven".into(),
            source.clone(),
            Some(&proof),
            &observed,
        )
        .unwrap();
        drop(observed);
        assert_eq!(observer.seal().unwrap().metadata_operations, 0);

        assert!(
            add_source(
                &mut proven,
                "wal/directory".into(),
                directory.path().to_path_buf(),
                None,
                &governor,
            )
            .is_err()
        );
        #[cfg(unix)]
        {
            let link = directory.path().join("linked-segment");
            std::os::unix::fs::symlink(&source, &link).unwrap();
            assert!(add_source(&mut proven, "wal/link".into(), link, None, &governor).is_err());
        }
    }
}
