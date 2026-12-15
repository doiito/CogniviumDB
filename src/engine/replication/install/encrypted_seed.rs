use cognivium_common::Digest;
use cognivium_replication_api::{ReplicationReceiverState, ReplicationSeed};
use cognivium_replication_local::{GenerationBuildFile, LocalReceiverControl};
use cognivium_resource_governor::ResourceGovernor;

use super::super::*;
use super::encrypted_generation::{
    encrypted_generation_context, freeze_encrypted_generation_files,
};
use super::generation::{
    ManagedGenerationBuildSummary, ManagedGenerationPublication, ManagedGenerationRuntime,
};
use super::seed::ManagedReplicaSeedRequest;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EncryptedManagedReplicaSeedReceipt {
    pub installed_head: u64,
    pub backup_manifest_digest: Digest,
    pub seed_digest: Digest,
    pub last_package_digest: Digest,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub hook_snapshot_digest: Digest,
    pub validation_context_digest: Digest,
    pub generation_name: String,
    pub generation: ManagedGenerationBuildSummary,
}

impl EncryptedDatabase {
    /// Initializes an encrypted managed-replica root from one authenticated
    /// format-2 backup that does not carry source-side replication authority.
    pub fn initialize_managed_replica(
        config: DatabaseConfig,
        request: ManagedReplicaSeedRequest,
    ) -> Result<EncryptedManagedReplicaSeedReceipt> {
        Self::initialize_managed_replica_with_runtime(config, request, DatabaseRuntime::default())
    }

    pub fn initialize_managed_replica_with_runtime(
        config: DatabaseConfig,
        request: ManagedReplicaSeedRequest,
        runtime: DatabaseRuntime,
    ) -> Result<EncryptedManagedReplicaSeedReceipt> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "encrypted managed replica seed requires ReadOnlyReplica configuration".into(),
            ));
        }
        let context = encrypted_generation_context(&config)?;
        let (source_manifest, source_verification) =
            Self::verify_managed_seed_backup(&request.backup_directory, &config, &runtime)?;
        if source_manifest.encrypted_replication.is_some() {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_REPLICA_SEED_SOURCE_OWNER".into(),
                message: "encrypted replica seed backup contains source authority".into(),
            });
        }
        let seed = ReplicationSeed {
            lineage_id: request.lineage_id,
            source_id: request.source_id,
            term: request.term,
            base_commit_seq: source_manifest.commit_seq,
            backup_manifest_digest: source_verification.manifest_digest.clone(),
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
        #[cfg(feature = "fault-injection")]
        let generation_runtime =
            generation_runtime.with_faults(runtime.replication_generation_faults());
        let mut store = generation_runtime.initialize_store(
            &config.data_dir,
            destination_io.clone(),
            config.replication,
        )?;
        if let Some(current) = store.current().map_err(replication_error)? {
            if current.manifest.parent_generation_digest.is_none()
                && current.manifest.receiver == receiver
                && current.manifest.validation_context_digest.as_ref()
                    == Some(&context.validation_context_digest)
            {
                super::encrypted_generation::verify_current_encrypted_generation(
                    &config, &runtime, &current, &context,
                )?;
                return seed_receipt(
                    &current.manifest,
                    &context,
                    ManagedGenerationBuildSummary::from_manifest(&current.manifest),
                );
            }
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_REPLICA_SEED_CONFLICT".into(),
                message: "encrypted managed replica root has another initial generation".into(),
            });
        }

        let staging = store.begin_staging().map_err(replication_error)?;
        let database_path = staging.database_path().to_path_buf();
        let mut private_config = config.clone();
        private_config.data_dir = database_path.clone();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let restored = Self::restore(
            &request.backup_directory,
            private_config.clone(),
            runtime.clone(),
        )?;
        if restored != source_manifest {
            return Err(corrupt_message(
                "encrypted managed seed backup changed during private restore",
            ));
        }
        #[cfg(test)]
        super::encrypted_faults::hit("seed_restored")?;
        let database = Self::open(private_config, runtime.clone())?;
        let mut files = freeze_encrypted_generation_files(
            &database,
            &database_path,
            receiver.installed_head,
            &destination_io,
        )?;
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
        push_receiver_file(&mut files, &receiver_control)?;
        drop(receiver_control);
        let (installed, generation) = generation_runtime.publish(
            &mut store,
            staging,
            ManagedGenerationPublication::new(
                None,
                receiver,
                Some(context.validation_context_digest.clone()),
                files,
            ),
            &destination_io,
        )?;
        seed_receipt(&installed.manifest, &context, generation)
    }
}

pub(super) fn push_receiver_file(
    files: &mut Vec<GenerationBuildFile>,
    receiver: &LocalReceiverControl,
) -> Result<()> {
    let file = receiver.backup_file().map_err(replication_error)?;
    files.push(
        GenerationBuildFile::new(
            file.relative_path
                .to_str()
                .ok_or_else(|| corrupt_message("encrypted replica receiver path is not UTF-8"))?
                .to_owned(),
            file.integrity.bytes,
            Some(file.integrity.digest),
        )
        .map_err(replication_error)?,
    );
    Ok(())
}

fn seed_receipt(
    manifest: &cognivium_replication_local::ReplicaGenerationManifest,
    context: &super::encrypted_generation::EncryptedGenerationContext,
    generation: ManagedGenerationBuildSummary,
) -> Result<EncryptedManagedReplicaSeedReceipt> {
    Ok(EncryptedManagedReplicaSeedReceipt {
        installed_head: manifest.receiver.installed_head,
        backup_manifest_digest: manifest.receiver.seed.backup_manifest_digest.clone(),
        seed_digest: manifest.receiver.seed.canonical_digest(),
        last_package_digest: manifest.receiver.last_package_digest.clone(),
        generation_digest: manifest.generation_digest.clone(),
        receiver_state_digest: manifest.receiver_state_digest.clone(),
        hook_snapshot_digest: context.hook_snapshot_digest.clone(),
        validation_context_digest: context.validation_context_digest.clone(),
        generation_name: manifest.generation_name().map_err(replication_error)?,
        generation,
    })
}
