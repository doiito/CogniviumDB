use std::path::PathBuf;

use cognivium_backup_local::{
    BackupIo, BackupLimits, MANIFEST as BACKUP_MANIFEST, seed_verified_snapshot_with_io,
    verify_with_manifest_and_governor,
};
use cognivium_common::Digest;
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_replication_local::{
    GenerationBuildFile, LocalReceiverControl, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, ResourceGovernor};

use super::super::*;
use super::generation::{
    ManagedGenerationBuildSummary, ManagedGenerationPublication, ManagedGenerationRuntime,
    freeze_generation_member, generation_validation_context_digest,
};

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
    pub generation: ManagedGenerationBuildSummary,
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
        let validation_context_digest = generation_validation_context_digest(&config)?;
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
        backup::validate_hook_trust_snapshot(&source_manifest, &config)?;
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
        let installer_resources =
            ResourceGovernor::with_device_io(config.resources.clone(), destination_io.clone())
                .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &installer_resources,
            runtime.integrity_tree_registry(),
        )?;
        let mut store = generation_runtime.initialize_store(
            &config.data_dir,
            destination_io.clone(),
            config.replication,
        )?;
        if let Some(current) = store.current().map_err(replication_error)? {
            if current.manifest.validation_context_digest.is_some()
                && validation_context_digest.is_none()
            {
                return Err(Error::CodedConflict {
                    code: "HOOK_TRUST_GENERATION_CONTEXT_REQUIRED".into(),
                    message: "managed replica generation requires a v2 Hook trust snapshot".into(),
                });
            }
            if current.manifest.parent_generation_digest.is_none()
                && current.manifest.receiver == receiver
                && current.manifest.validation_context_digest == validation_context_digest
            {
                return receipt(
                    &current.manifest,
                    ManagedGenerationBuildSummary::from_manifest(&current.manifest),
                );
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
        let database = Database::open_with_runtime(private_config, runtime.clone())?;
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
            installer_resources
                .memory_pool(config.replication_control_memory_hard_bytes)
                .map_err(resource_error)?,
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
            GenerationBuildFile::new(
                receiver_relative,
                receiver_file.integrity.bytes,
                Some(receiver_file.integrity.digest),
            )
            .map_err(replication_error)?,
        );
        drop(receiver_control);
        let (installed, generation) = generation_runtime.publish(
            &mut store,
            staging,
            ManagedGenerationPublication::new(None, receiver, validation_context_digest, files),
            &destination_io,
        )?;
        receipt(&installed.manifest, generation)
    }
}

fn generation_files_from_backup(
    staging: &cognivium_replication_local::GenerationStaging,
    backup: &cognivium_backup_local::BackupManifest,
    governor: &DeviceIoGovernor,
) -> Result<Vec<GenerationBuildFile>> {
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
            GenerationBuildFile::new(
                format!("database/{relative}"),
                file.bytes,
                Some(Digest {
                    algorithm: "blake3".into(),
                    value: file.blake3.clone(),
                }),
            )
            .map_err(replication_error)?,
        );
    }
    for relative in [BACKUP_MANIFEST, "LOCK"] {
        let path = staging.database_path().join(relative);
        files.push(freeze_generation_member(
            &path,
            format!("database/{relative}"),
            None,
            None,
            governor,
        )?);
    }
    Ok(files)
}

fn receipt(
    manifest: &ReplicaGenerationManifest,
    generation: ManagedGenerationBuildSummary,
) -> Result<ManagedReplicaSeedReceipt> {
    Ok(ManagedReplicaSeedReceipt {
        installed_head: manifest.receiver.installed_head,
        generation_digest: manifest.generation_digest.clone(),
        receiver_state_digest: manifest.receiver_state_digest.clone(),
        generation_name: manifest.generation_name().map_err(replication_error)?,
        generation,
    })
}
