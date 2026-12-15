use cognivium_common::{Deadline, Digest};
use cognivium_replication_api::PackageSource;
use cognivium_replication_local::{
    GenerationBuildFile, GenerationCloneReceipt, LocalReceiverControl, ReplicaGenerationManifest,
};
use cognivium_resource_governor::ResourceGovernor;

use super::super::*;
use super::generation::{
    ManagedGenerationBuildSummary, ManagedGenerationPublication, ManagedGenerationRuntime,
    validate_generation_context_mode,
};
use super::plan::{ReplicationInstallPlanSummary, freeze};
use super::verify::{freeze_generation_files, verify_generation_database_inventory};
use super::wal_apply::{WalApplyOptions, apply_frozen_plan};

#[derive(Debug, Clone, Copy)]
pub struct ManagedReplicaInstallRequest<'a> {
    pub source: &'a dyn PackageSource,
    pub target_head: u64,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedReplicaInstallReceipt {
    pub previous_head: u64,
    pub installed_head: u64,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub generation_name: String,
    pub generation: ManagedGenerationBuildSummary,
    pub plan: ReplicationInstallPlanSummary,
    pub cloned_files: u64,
    pub cloned_bytes: u64,
    pub packages: usize,
    pub records: u64,
    pub encoded_bytes: u64,
    pub apply_memory_peak_bytes: usize,
}

impl Database {
    /// Advances an offline managed replica by building and atomically publishing
    /// a new immutable generation. The active generation is never modified.
    pub fn install_managed_replica(
        config: DatabaseConfig,
        request: ManagedReplicaInstallRequest<'_>,
    ) -> Result<ManagedReplicaInstallReceipt> {
        Self::install_managed_replica_with_runtime(config, request, DatabaseRuntime::default())
    }

    pub fn install_managed_replica_with_runtime(
        config: DatabaseConfig,
        request: ManagedReplicaInstallRequest<'_>,
        runtime: DatabaseRuntime,
    ) -> Result<ManagedReplicaInstallReceipt> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica install requires ReadOnlyReplica service configuration".into(),
            ));
        }
        request.deadline.check().map_err(replication_error)?;
        config
            .replication_install
            .validate(&config.resources)
            .map_err(resource_error)?;

        let managed_root = config.data_dir.clone();
        let root_io = runtime.acquire_existing_directory(&managed_root, &config.resources.io)?;
        let installer_resources =
            ResourceGovernor::with_device_io(config.resources.clone(), root_io.clone())
                .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &installer_resources,
            runtime.integrity_tree_registry(),
        )?;
        let plan_memory = installer_resources
            .memory_pool(config.replication_install.plan_memory_hard_bytes)
            .map_err(resource_error)?;
        let apply_memory = installer_resources
            .memory_pool(config.replication_install.apply_memory_hard_bytes)
            .map_err(resource_error)?;
        let recovery_memory = cognivium_wal::WalRecoveryMemory::from_budget(
            installer_resources
                .memory_pool(config.wal.recovery_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        let mut store =
            generation_runtime.open_store(&managed_root, root_io.clone(), config.replication)?;
        let current = store.current().map_err(replication_error)?.ok_or_else(|| {
            Error::IncompatibleFormat("managed replica has no current generation".into())
        })?;
        let validation_context_digest =
            validate_generation_context_mode(&config, &current.manifest)?;
        verify_current_database(&config, &runtime, &current)?;
        let reopened = store.current().map_err(replication_error)?.ok_or_else(|| {
            corrupt_message("managed replica current disappeared during install verification")
        })?;
        if reopened != current {
            return Err(corrupt_message(
                "managed replica generation changed during install verification",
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
        if plan.batches.is_empty() {
            return install_receipt(
                &current.manifest,
                plan.summary,
                GenerationCloneReceipt {
                    files: 0,
                    bytes: 0,
                    directories: 0,
                    growth_reserve_bytes: 0,
                },
                None,
                ManagedGenerationBuildSummary::from_manifest(&current.manifest),
            );
        }

        let minimum_growth = minimum_generation_growth(&plan.summary, &config.wal)?;
        if minimum_growth > config.replication_install.generation_growth_reserve_bytes {
            return Err(Error::Backpressure {
                code: "REPLICA_GENERATION_GROWTH".into(),
                message: "replication WAL lower bound exceeds generation growth reserve".into(),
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
        let applied = apply_frozen_plan(
            staging.database_path(),
            request.source,
            &plan,
            config.wal.clone(),
            root_io.clone(),
            recovery_memory,
            WalApplyOptions {
                #[cfg(feature = "fault-injection")]
                faults: config.wal_faults.clone(),
            },
            &apply_memory,
            request.deadline,
        )?;

        let mut private_config = config.clone();
        private_config.data_dir = staging.database_path().to_path_buf();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let database = Database::open_with_runtime(private_config, runtime.clone())?;
        let verification = database.verify()?;
        if verification.commit_seq != plan.final_receiver.installed_head
            || verification.commit_seq != plan.summary.target_head
        {
            return Err(corrupt_message(
                "installed replica database head differs after recovery",
            ));
        }
        let frozen_files =
            freeze_generation_files(&database, plan.final_receiver.installed_head, &root_io)?;
        if frozen_files.commit_seq != plan.summary.target_head {
            return Err(corrupt_message(
                "replica physical inventory head differs from install plan",
            ));
        }
        let final_database_bytes = frozen_files.files.iter().try_fold(0_u64, |total, file| {
            total.checked_add(file.bytes()).ok_or_else(|| {
                Error::InvalidInput("replica final database byte count overflows".into())
            })
        })?;
        let maximum_database_bytes = cloned
            .bytes
            .checked_add(cloned.growth_reserve_bytes)
            .ok_or_else(|| Error::InvalidInput("replica growth boundary overflows".into()))?;
        if final_database_bytes > maximum_database_bytes {
            return Err(Error::Backpressure {
                code: "REPLICA_GENERATION_GROWTH".into(),
                message: "recovered replica exceeds its admitted generation growth reserve".into(),
            });
        }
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
        let mut files = frozen_files.files;
        let receiver = receiver_control.backup_file().map_err(replication_error)?;
        files.push(
            GenerationBuildFile::new(
                receiver
                    .relative_path
                    .to_str()
                    .ok_or_else(|| corrupt_message("replica receiver path is not UTF-8"))?
                    .to_owned(),
                receiver.integrity.bytes,
                Some(receiver.integrity.digest),
            )
            .map_err(replication_error)?,
        );
        drop(receiver_control);
        let (installed, generation) = generation_runtime.publish(
            &mut store,
            staging,
            ManagedGenerationPublication::new(
                Some(current.manifest.generation_digest.clone()),
                plan.final_receiver.clone(),
                validation_context_digest,
                files,
            ),
            &root_io,
        )?;
        install_receipt(
            &installed.manifest,
            plan.summary,
            cloned,
            Some(applied),
            generation,
        )
    }
}

pub(super) fn minimum_generation_growth(
    plan: &ReplicationInstallPlanSummary,
    wal: &cognivium_wal::WalConfig,
) -> Result<u64> {
    // Raw replication framing uses 16 bytes per record, while a checksummed
    // WAL frame uses 40. `decoded_bytes` already includes the former.
    const ADDITIONAL_WAL_FRAME_BYTES: u64 = 24;
    const ROTATION_METADATA_ENVELOPE_BYTES: u64 = 64 * 1024;
    plan.records
        .checked_mul(ADDITIONAL_WAL_FRAME_BYTES)
        .and_then(|overhead| overhead.checked_add(plan.decoded_bytes))
        .and_then(|bytes| bytes.checked_add(u64::try_from(wal.max_manifest_bytes).ok()?))
        .and_then(|bytes| bytes.checked_add(ROTATION_METADATA_ENVELOPE_BYTES))
        .ok_or_else(|| Error::InvalidInput("replica WAL growth lower bound overflows".into()))
}

fn verify_current_database(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
    current: &cognivium_replication_local::InstalledGeneration,
) -> Result<()> {
    let mut current_config = config.clone();
    current_config.data_dir = current.path.join("database");
    let database = Database::open_inner(
        current_config,
        runtime.clone(),
        DatabaseLockMode::ExistingReadOnly,
        None,
        None,
    )?;
    let verification = database.verify()?;
    if verification.commit_seq != current.manifest.receiver.installed_head {
        return Err(corrupt_message(
            "managed replica current database head differs from receiver",
        ));
    }
    verify_generation_database_inventory(&database, &current.manifest)?;
    drop(database);
    Ok(())
}

fn install_receipt(
    manifest: &ReplicaGenerationManifest,
    plan: ReplicationInstallPlanSummary,
    cloned: GenerationCloneReceipt,
    applied: Option<super::wal_apply::WalApplyReceipt>,
    generation: ManagedGenerationBuildSummary,
) -> Result<ManagedReplicaInstallReceipt> {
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
                "replication WAL receipt differs from install plan",
            ));
        }
        None => (0, 0, 0, 0),
    };
    if manifest.receiver.installed_head != plan.target_head {
        return Err(corrupt_message(
            "installed generation head differs from install receipt plan",
        ));
    }
    Ok(ManagedReplicaInstallReceipt {
        previous_head: plan.start_head,
        installed_head: manifest.receiver.installed_head,
        generation_digest: manifest.generation_digest.clone(),
        receiver_state_digest: manifest.receiver_state_digest.clone(),
        generation_name: manifest.generation_name().map_err(replication_error)?,
        generation,
        plan,
        cloned_files: cloned.files,
        cloned_bytes: cloned.bytes,
        packages,
        records,
        encoded_bytes,
        apply_memory_peak_bytes,
    })
}
