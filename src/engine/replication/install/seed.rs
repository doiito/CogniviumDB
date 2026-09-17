use std::{fs, path::PathBuf};

use cognivium_backup_local::{
    BackupIo, BackupLimits, MANIFEST as BACKUP_MANIFEST, seed_verified_snapshot_with_io,
    verify_with_manifest_and_governor,
};
use cognivium_common::{Digest, SharedMemoryBudget, StableError, stream_io::FileIntegrity};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_replication_local::{
    GenerationFile, LocalGenerationStore, LocalReceiverControl, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, metadata_result_operation},
};

use super::super::*;

#[derive(Debug, Clone)]
pub struct ManagedReplicaSeedRequest {
    pub backup_directory: PathBuf,
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedReplicaSeedReceipt {
    pub installed_head: u64,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub generation_name: String,
}

impl Database {
    /// Initialize `config.data_dir` as a managed replica root from one fully
    /// verified physical backup. This is an offline operation.
    pub fn initialize_managed_replica(
        config: DatabaseConfig,
        request: ManagedReplicaSeedRequest,
    ) -> Result<ManagedReplicaSeedReceipt> {
        Self::initialize_managed_replica_with_runtime(config, request, DatabaseRuntime::default())
    }

    pub fn initialize_managed_replica_with_runtime(
        config: DatabaseConfig,
        request: ManagedReplicaSeedRequest,
        runtime: DatabaseRuntime,
    ) -> Result<ManagedReplicaSeedReceipt> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica seed requires ReadOnlyReplica service configuration".into(),
            ));
        }
        let limits = BackupLimits::default();
        let source_io =
            runtime.acquire_existing_directory(&request.backup_directory, &config.resources.io)?;
        let (source_manifest, source_verification) = verify_with_manifest_and_governor(
            &request.backup_directory,
            &limits,
            &source_io,
            IoContext::bulk(),
        )
        .map_err(backup::backup_error)?;
        let seed = ReplicationSeed {
            lineage_id: request.lineage_id,
            source_id: request.source_id,
            term: request.term,
            base_commit_seq: source_manifest.commit_seq,
            backup_manifest_digest: source_verification.manifest_digest,
        };
        let receiver = ReplicationReceiverState::from_seed(seed).map_err(replication_error)?;

        let destination_io =
            runtime.acquire_target_directory(&config.data_dir, &config.resources.io)?;
        let mut store = LocalGenerationStore::initialize(
            &config.data_dir,
            destination_io.clone(),
            config.replication,
        )
        .map_err(replication_error)?;
        if let Some(current) = store.current().map_err(replication_error)? {
            if current.manifest.parent_generation_digest.is_none()
                && current.manifest.receiver == receiver
            {
                return receipt(&current.manifest);
            }
            return Err(Error::CodedConflict {
                code: "REPLICA_SEED_CONFLICT".into(),
                message: "managed replica root already has another initial generation".into(),
            });
        }

        let staging = store.begin_staging().map_err(replication_error)?;
        let backup_io = BackupIo::new(source_io, destination_io.clone(), IoContext::bulk())
            .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
            .map_err(backup::backup_error)?;
        let copied = seed_verified_snapshot_with_io(
            &request.backup_directory,
            staging.database_path(),
            &limits,
            &backup_io,
        )
        .map_err(backup::backup_error)?;
        if copied != source_manifest {
            return Err(corrupt_message(
                "managed replica seed backup manifest changed during copy",
            ));
        }

        let mut private_config = config.clone();
        private_config.data_dir = staging.database_path().to_path_buf();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let database = Database::open_with_runtime(private_config, runtime)?;
        let verification = database.verify()?;
        if verification.commit_seq != receiver.installed_head {
            return Err(corrupt_message(
                "managed replica seed database head differs from receiver",
            ));
        }
        drop(database);

        let receiver_control = LocalReceiverControl::initialize(
            staging.path(),
            destination_io.clone(),
            config.replication,
            SharedMemoryBudget::new(config.replication_control_memory_hard_bytes),
            receiver.clone(),
        )
        .map_err(replication_error)?;
        let mut files = generation_files_from_backup(&staging, &copied, &destination_io)?;
        let receiver_file = receiver_control.backup_file().map_err(replication_error)?;
        let receiver_relative = receiver_file
            .relative_path
            .to_str()
            .ok_or_else(|| corrupt_message("managed replica receiver path is not UTF-8"))?
            .to_owned();
        files.push(
            GenerationFile::new(receiver_relative, receiver_file.integrity)
                .map_err(replication_error)?,
        );
        drop(receiver_control);
        let manifest =
            ReplicaGenerationManifest::new(None, receiver, files).map_err(replication_error)?;
        let installed = store
            .publish(staging, &manifest)
            .map_err(replication_error)?;
        receipt(&installed.manifest)
    }
}

fn generation_files_from_backup(
    staging: &cognivium_replication_local::GenerationStaging,
    backup: &cognivium_backup_local::BackupManifest,
    governor: &DeviceIoGovernor,
) -> Result<Vec<GenerationFile>> {
    let extra = 2usize;
    let capacity = backup
        .files
        .len()
        .checked_add(extra)
        .ok_or_else(|| Error::InvalidInput("managed replica file count overflows".into()))?;
    let mut files = Vec::new();
    files.try_reserve_exact(capacity).map_err(|_| {
        Error::InvalidInput("managed replica file inventory allocation failed".into())
    })?;
    for (relative, file) in &backup.files {
        files.push(
            GenerationFile::new(
                format!("database/{relative}"),
                FileIntegrity {
                    bytes: file.bytes,
                    digest: Digest {
                        algorithm: "blake3".into(),
                        value: file.blake3.clone(),
                    },
                },
            )
            .map_err(replication_error)?,
        );
    }
    for relative in [BACKUP_MANIFEST, "LOCK"] {
        let path = staging.database_path().join(relative);
        files.push(
            GenerationFile::new(
                format!("database/{relative}"),
                file_integrity(&path, governor)?,
            )
            .map_err(replication_error)?,
        );
    }
    Ok(files)
}

pub(super) fn file_integrity(
    path: &std::path::Path,
    governor: &DeviceIoGovernor,
) -> Result<FileIntegrity> {
    let (file, bytes) = metadata_result_operation(governor, IoContext::maintenance(), || {
        let named = fs::symlink_metadata(path).map_err(replication_io)?;
        if !named.file_type().is_file() || named.file_type().is_symlink() {
            return Err(StableError::new(
                "REPLICATION_PACKAGE_CORRUPT",
                "managed replica generated control member is not a real file",
            ));
        }
        let file = fs::File::open(path).map_err(replication_io)?;
        let opened = file.metadata().map_err(replication_io)?;
        if !opened.is_file() || opened.len() != named.len() {
            return Err(StableError::new(
                "REPLICATION_PACKAGE_CORRUPT",
                "managed replica generated control member changed while opening",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
                return Err(StableError::new(
                    "REPLICATION_PACKAGE_CORRUPT",
                    "managed replica generated control identity changed",
                ));
            }
        }
        Ok((file, opened.len()))
    })
    .map_err(replication_error)?;
    let mut reader = GovernedReader::new(file, governor.clone(), IoContext::maintenance());
    let digest =
        cognivium_common::stream_io::blake3_read_exact(&mut reader, bytes).map_err(stream_error)?;
    Ok(FileIntegrity { bytes, digest })
}

fn replication_io(value: std::io::Error) -> StableError {
    StableError::new("REPLICATION_IO", value.to_string())
}

fn stream_error(value: std::io::Error) -> Error {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        replication_error(stable.clone())
    } else {
        Error::Io(value)
    }
}

fn receipt(manifest: &ReplicaGenerationManifest) -> Result<ManagedReplicaSeedReceipt> {
    Ok(ManagedReplicaSeedReceipt {
        installed_head: manifest.receiver.installed_head,
        generation_digest: manifest.generation_digest.clone(),
        receiver_state_digest: manifest.receiver_state_digest.clone(),
        generation_name: manifest.generation_name().map_err(replication_error)?,
    })
}
