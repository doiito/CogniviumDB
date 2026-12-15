use cognivium_common::{Deadline, Digest};
use cognivium_replication_encrypted_local::EncryptedPackageSource;
use cognivium_replication_local::{GenerationCloneReceipt, LocalReceiverControl};
use cognivium_resource_governor::ResourceGovernor;

use super::super::*;
use super::advance::minimum_generation_growth;
use super::encrypted_generation::{
    encrypted_generation_context, freeze_encrypted_generation_files, total_generation_bytes,
    verify_current_encrypted_generation,
};
use super::encrypted_seed::push_receiver_file;
use super::encrypted_wal_apply::apply_encrypted_frozen_plan;
use super::generation::{
    ManagedGenerationBuildSummary, ManagedGenerationPublication, ManagedGenerationRuntime,
};
use super::plan::{ReplicationInstallPlanSummary, freeze};
use super::wal_apply::WalApplyReceipt;

#[derive(Debug, Clone, Copy)]
pub struct EncryptedManagedReplicaInstallRequest<'a> {
    pub source: &'a EncryptedPackageSource,
    pub target_head: u64,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EncryptedManagedReplicaInstallReceipt {
    pub previous_head: u64,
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
    pub plan: ReplicationInstallPlanSummary,
    pub cloned_files: u64,
    pub cloned_bytes: u64,
    pub packages: usize,
    pub records: u64,
    pub encoded_bytes: u64,
    pub plan_memory_peak_bytes: usize,
    pub apply_memory_peak_bytes: usize,
    pub generation_growth_required_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct EncryptedInstallResourceReceipt {
    plan_memory_peak_bytes: usize,
    generation_growth_required_bytes: u64,
}

impl EncryptedDatabase {
    /// Advances an offline encrypted replica by publishing one new immutable
    /// generation. The active generation is never opened writable.
    pub fn install_managed_replica(
        config: DatabaseConfig,
        request: EncryptedManagedReplicaInstallRequest<'_>,
    ) -> Result<EncryptedManagedReplicaInstallReceipt> {
        Self::install_managed_replica_with_runtime(config, request, DatabaseRuntime::default())
    }

    pub fn install_managed_replica_with_runtime(
        config: DatabaseConfig,
        request: EncryptedManagedReplicaInstallRequest<'_>,
        runtime: DatabaseRuntime,
    ) -> Result<EncryptedManagedReplicaInstallReceipt> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "encrypted managed replica install requires ReadOnlyReplica configuration".into(),
            ));
        }
        request.deadline.check().map_err(replication_error)?;
        config
            .replication_install
            .validate(&config.resources)
            .map_err(resource_error)?;
        let context = encrypted_generation_context(&config)?;
        let root_io = runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let installer_resources =
            ResourceGovernor::with_device_io(config.resources.clone(), root_io.clone())
                .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &installer_resources,
            runtime.integrity_tree_registry(),
        )?;
        #[cfg(feature = "fault-injection")]
        let generation_runtime =
            generation_runtime.with_faults(runtime.replication_generation_faults());
        let plan_memory = installer_resources
            .memory_pool(config.replication_install.plan_memory_hard_bytes)
            .map_err(resource_error)?;
        let apply_memory = installer_resources
            .memory_pool(config.replication_install.apply_memory_hard_bytes)
            .map_err(resource_error)?;
        let mut store =
            generation_runtime.open_store(&config.data_dir, root_io.clone(), config.replication)?;
        let current = store.current().map_err(replication_error)?.ok_or_else(|| {
            Error::IncompatibleFormat("encrypted managed replica has no generation".into())
        })?;
        verify_current_encrypted_generation(&config, &runtime, &current, &context)?;
        let reopened = store.current().map_err(replication_error)?.ok_or_else(|| {
            corrupt_message("encrypted managed replica current disappeared during verification")
        })?;
        if reopened != current {
            return Err(corrupt_message(
                "encrypted managed replica generation changed during verification",
            ));
        }

        let plan = freeze(
            request.source,
            &current.manifest.receiver,
            request.target_head,
            config.replication_install,
            &plan_memory,
            request.deadline,
        )?;
        let plan_memory_peak_bytes = plan_memory.usage().peak;
        if plan.batches.is_empty() {
            return install_receipt(
                &current.manifest,
                &context,
                plan.summary,
                GenerationCloneReceipt {
                    files: 0,
                    bytes: 0,
                    directories: 0,
                    growth_reserve_bytes: 0,
                },
                None,
                EncryptedInstallResourceReceipt {
                    plan_memory_peak_bytes,
                    generation_growth_required_bytes: 0,
                },
                ManagedGenerationBuildSummary::from_manifest(&current.manifest),
            );
        }
        let minimum_growth = minimum_generation_growth(&plan.summary, &config.wal)?;
        if minimum_growth > config.replication_install.generation_growth_reserve_bytes {
            return Err(Error::Backpressure {
                code: "REPLICA_GENERATION_GROWTH".into(),
                message: "encrypted WAL lower bound exceeds generation growth reserve".into(),
            });
        }
        let mut staging = store
            .begin_clone_staging(
                &current,
                config.replication_install.generation_growth_reserve_bytes,
            )
            .map_err(replication_error)?;
        let cloned = store
            .clone_current_database_with_growth(
                &mut staging,
                &current,
                config.replication_install.generation_growth_reserve_bytes,
            )
            .map_err(replication_error)?;
        let database_path = staging.database_path().to_path_buf();
        let mut private_config = config.clone();
        private_config.data_dir = database_path.clone();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let applied = apply_encrypted_frozen_plan(
            private_config.clone(),
            runtime.clone(),
            request.source,
            &plan,
            &apply_memory,
            request.deadline,
        )?;
        #[cfg(test)]
        super::encrypted_faults::hit("install_wal_applied")?;
        #[cfg(test)]
        super::encrypted_faults::corrupt_staging_if_requested(&database_path)?;
        let database = Self::open(private_config, runtime.clone())?;
        let mut files = freeze_encrypted_generation_files(
            &database,
            &database_path,
            plan.final_receiver.installed_head,
            &root_io,
        )?;
        let final_bytes = total_generation_bytes(&files)?;
        let physical_growth = final_bytes.saturating_sub(cloned.bytes);
        let required_growth = minimum_growth.max(physical_growth);
        if required_growth > cloned.growth_reserve_bytes {
            return Err(Error::Backpressure {
                code: "REPLICA_GENERATION_GROWTH".into(),
                message: "recovered encrypted replica exceeds generation growth reserve".into(),
            });
        }
        #[cfg(test)]
        super::encrypted_faults::hit("install_recovered")?;
        drop(database);

        let receiver_control = LocalReceiverControl::initialize(
            staging.path(),
            root_io.clone(),
            config.replication,
            installer_resources
                .memory_pool(config.replication_control_memory_hard_bytes)
                .map_err(resource_error)?,
            plan.final_receiver.clone(),
        )
        .map_err(replication_error)?;
        push_receiver_file(&mut files, &receiver_control)?;
        drop(receiver_control);
        let (installed, generation) = generation_runtime.publish(
            &mut store,
            staging,
            ManagedGenerationPublication::new(
                Some(current.manifest.generation_digest.clone()),
                plan.final_receiver.clone(),
                Some(context.validation_context_digest.clone()),
                files,
            ),
            &root_io,
        )?;
        install_receipt(
            &installed.manifest,
            &context,
            plan.summary,
            cloned,
            Some(applied),
            EncryptedInstallResourceReceipt {
                plan_memory_peak_bytes,
                generation_growth_required_bytes: required_growth,
            },
            generation,
        )
    }
}

fn install_receipt(
    manifest: &cognivium_replication_local::ReplicaGenerationManifest,
    context: &super::encrypted_generation::EncryptedGenerationContext,
    plan: ReplicationInstallPlanSummary,
    cloned: GenerationCloneReceipt,
    applied: Option<WalApplyReceipt>,
    resources: EncryptedInstallResourceReceipt,
    generation: ManagedGenerationBuildSummary,
) -> Result<EncryptedManagedReplicaInstallReceipt> {
    let (packages, records, encoded_bytes, apply_memory_peak_bytes) = match applied {
        Some(receipt)
            if receipt.start_head == plan.start_head
                && receipt.target_head == plan.target_head
                && receipt.wal_head == plan.target_head =>
        {
            (
                receipt.packages,
                receipt.records,
                receipt.encoded_bytes,
                receipt.apply_memory_peak_bytes,
            )
        }
        Some(_) => {
            return Err(corrupt_message(
                "encrypted replica WAL receipt differs from install plan",
            ));
        }
        None => (0, 0, 0, 0),
    };
    if manifest.receiver.installed_head != plan.target_head
        || manifest.validation_context_digest.as_ref() != Some(&context.validation_context_digest)
    {
        return Err(corrupt_message(
            "encrypted installed generation differs from install receipt",
        ));
    }
    Ok(EncryptedManagedReplicaInstallReceipt {
        previous_head: plan.start_head,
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
        plan,
        cloned_files: cloned.files,
        cloned_bytes: cloned.bytes,
        packages,
        records,
        encoded_bytes,
        plan_memory_peak_bytes: resources.plan_memory_peak_bytes,
        apply_memory_peak_bytes,
        generation_growth_required_bytes: resources.generation_growth_required_bytes,
    })
}
