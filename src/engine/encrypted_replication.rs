//! Durable Engine ownership for encrypted replication.
//!
//! Configuration is public here; the owner state and lifecycle stay private
//! to Engine so a caller cannot supply a foreign source-control capability.

use std::fs;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_replication_api::{
    MAX_REPLICATION_RECORD_BYTES, ReplicaId, ReplicationAcknowledgement, ReplicationSeed,
    ReplicationSourceState,
};
use cognivium_replication_encrypted_local::{
    EncryptedPackageStore, EncryptedReplicationConfig, EncryptedReplicationKeyDependencyCapture,
    EncryptedSourceBackupView, EncryptedSourceControl,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoContext, OPERATION_OBSERVER_MEMORY_BYTES,
    ResourceGovernorConfig, stream_io::metadata_result_operation_until,
};

use super::initialization::EncryptedBootstrapRoot;
use super::replication::{ReplicationRetentionStatus, ReplicationSourceStatus, replication_error};
use super::{DatabaseConfig, Error, Result, backup};

mod backup_snapshot;
pub(in crate::engine) use backup_snapshot::CapturedEncryptedSourceBackup;

pub const DEFAULT_ENCRYPTED_REPLICATION_CONTROL_MEMORY_HARD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_ENCRYPTED_REPLICATION_BACKUP_MEMORY_HARD_BYTES: usize = 512 * 1024 * 1024;
/// Smallest export child that can retain its I/O observer and one maximum
/// canonical WAL record. Package/codec scratch remains request-dependent.
pub const MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES: usize =
    MAX_REPLICATION_RECORD_BYTES as usize + OPERATION_OBSERVER_MEMORY_BYTES;
pub const DEFAULT_ENCRYPTED_REPLICATION_OPERATION_IO_BYTES: u64 = 16 * 1024 * 1024 * 1024;
pub const DEFAULT_ENCRYPTED_REPLICATION_OPERATION_METADATA: u64 = 1_000_000;
pub const DEFAULT_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS: u64 = 300_000;
pub const MAX_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS: u64 = 3_600_000;

/// Independent production resources for one encrypted replication owner.
///
/// The plaintext replication runtime has separate children and limits; the
/// two formats must never borrow each other's admission capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedReplicationRuntimeConfig {
    pub storage: EncryptedReplicationConfig,
    pub control_memory_hard_bytes: usize,
    pub export_memory_hard_bytes: usize,
    pub backup_memory_hard_bytes: usize,
    pub operation_io_limits: DeviceIoOperationLimits,
    pub owner_operation_timeout_millis: u64,
}

impl Default for EncryptedReplicationRuntimeConfig {
    fn default() -> Self {
        Self {
            storage: EncryptedReplicationConfig::default(),
            control_memory_hard_bytes: DEFAULT_ENCRYPTED_REPLICATION_CONTROL_MEMORY_HARD_BYTES,
            export_memory_hard_bytes: DEFAULT_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES,
            backup_memory_hard_bytes: DEFAULT_ENCRYPTED_REPLICATION_BACKUP_MEMORY_HARD_BYTES,
            operation_io_limits: DeviceIoOperationLimits {
                maximum_admitted_data_bytes: DEFAULT_ENCRYPTED_REPLICATION_OPERATION_IO_BYTES,
                maximum_metadata_operations: DEFAULT_ENCRYPTED_REPLICATION_OPERATION_METADATA,
            },
            owner_operation_timeout_millis: DEFAULT_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS,
        }
    }
}

impl EncryptedReplicationRuntimeConfig {
    pub fn validate(&self, resources: &ResourceGovernorConfig) -> cognivium_common::Result<()> {
        self.storage.validate()?;
        resources.validate_child_memory_limit(self.control_memory_hard_bytes)?;
        resources.validate_child_memory_limit(self.export_memory_hard_bytes)?;
        resources.validate_child_memory_limit(self.backup_memory_hard_bytes)?;
        self.operation_io_limits.validate()?;
        if !(1..=MAX_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS)
            .contains(&self.owner_operation_timeout_millis)
        {
            return Err(config_error(
                "encrypted replication owner timeout is outside its supported range",
            ));
        }
        let required_control =
            minimum_encrypted_replication_control_memory_hard_bytes(self.storage)?;
        if self.control_memory_hard_bytes < required_control {
            return Err(config_error(
                "encrypted replication control memory cannot initialize one source head",
            ));
        }
        if self.export_memory_hard_bytes < MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES {
            return Err(config_error(
                "encrypted replication export memory cannot encode one maximum record",
            ));
        }
        let required_backup = minimum_encrypted_replication_backup_memory_hard_bytes(self.storage)?;
        if self.backup_memory_hard_bytes < required_backup {
            return Err(config_error(
                "encrypted replication backup memory cannot authenticate one tail view",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn owner_deadline(&self) -> Deadline {
        Deadline::after(Duration::from_millis(self.owner_operation_timeout_millis))
    }
}

fn config_error(message: &str) -> StableError {
    StableError::new("REPLICATION_ENCRYPTED_CONFIG", message)
}

/// Smallest control child that can open the configured package namespace and
/// retry a partially initialized source with old/new I/O observers coexisting.
pub fn minimum_encrypted_replication_control_memory_hard_bytes(
    storage: EncryptedReplicationConfig,
) -> cognivium_common::Result<usize> {
    let source_transition =
        cognivium_replication_encrypted_local::minimum_source_control_memory_bytes(storage)?
            .max(
                cognivium_replication_encrypted_local::minimum_source_retention_control_memory_bytes(
                    storage,
                )?,
            )
            .checked_add(2 * OPERATION_OBSERVER_MEMORY_BYTES)
            .ok_or_else(|| {
                config_error("encrypted replication control memory requirement overflows")
            })?;
    let store_open =
        cognivium_replication_encrypted_local::minimum_package_store_open_memory_bytes(storage)?
            .checked_add(OPERATION_OBSERVER_MEMORY_BYTES)
            .ok_or_else(|| {
                config_error("encrypted replication store-open memory requirement overflows")
            })?;
    Ok(source_transition.max(store_open))
}

/// Smallest independent backup child holding one I/O observer and the larger
/// of full retained inventory or tail verify/import admission.
pub fn minimum_encrypted_replication_backup_memory_hard_bytes(
    storage: EncryptedReplicationConfig,
) -> cognivium_common::Result<usize> {
    cognivium_replication_encrypted_local::minimum_source_retained_backup_memory_bytes(storage)?
        .max(
            cognivium_replication_encrypted_local::minimum_source_tail_restore_memory_bytes(
                storage,
            )?,
        )
        .checked_add(OPERATION_OBSERVER_MEMORY_BYTES)
        .ok_or_else(|| config_error("encrypted replication backup memory requirement overflows"))
}

pub(in crate::engine) const ENCRYPTED_REPLICATION_DIRECTORY: &str = "replication-encrypted";

enum EncryptedReplicationOwnerState {
    Absent,
    Pending(EncryptedPackageStore),
    Configured(EncryptedSourceControl),
}

/// The only Engine-owned handle allowed to create or reopen encrypted source
/// authority. Producer changes run below Engine; captured backup inputs
/// authenticate independently after releasing producer guards.
pub(in crate::engine) struct EncryptedReplicationRuntime {
    state: Mutex<EncryptedReplicationOwnerState>,
    control_memory: SharedMemoryBudget,
    export_memory: SharedMemoryBudget,
    backup_memory: SharedMemoryBudget,
    config: EncryptedReplicationRuntimeConfig,
    root: PathBuf,
    governor: DeviceIoGovernor,
    provider: Arc<dyn KeyProvider>,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key_id: String,
    historical_key_ids: Vec<String>,
    hook_trust_snapshot_digest: Option<Digest>,
}

pub(in crate::engine) struct EncryptedReplicationMemoryDomains {
    control: SharedMemoryBudget,
    export: SharedMemoryBudget,
    backup: SharedMemoryBudget,
}

impl EncryptedReplicationMemoryDomains {
    pub(in crate::engine) fn new(
        control: SharedMemoryBudget,
        export: SharedMemoryBudget,
        backup: SharedMemoryBudget,
    ) -> Self {
        Self {
            control,
            export,
            backup,
        }
    }
}

pub(in crate::engine) struct EncryptedConfiguredSourceGuard<'a> {
    state: MutexGuard<'a, EncryptedReplicationOwnerState>,
}

impl Deref for EncryptedConfiguredSourceGuard<'_> {
    type Target = EncryptedSourceControl;

    fn deref(&self) -> &Self::Target {
        match &*self.state {
            EncryptedReplicationOwnerState::Configured(source) => source,
            EncryptedReplicationOwnerState::Absent | EncryptedReplicationOwnerState::Pending(_) => {
                unreachable!("configured source guard is constructed only from configured state")
            }
        }
    }
}

impl EncryptedReplicationRuntime {
    pub(in crate::engine) fn open(
        config: &DatabaseConfig,
        root_identity: &EncryptedBootstrapRoot,
        provider: Arc<dyn KeyProvider>,
        governor: DeviceIoGovernor,
        memory: EncryptedReplicationMemoryDomains,
        durable_head: u64,
    ) -> Result<Self> {
        let runtime_config = config.encrypted_replication;
        let database_dir = super::encrypted_database::lexical_absolute(&config.data_dir)?;
        let root = database_dir.join(ENCRYPTED_REPLICATION_DIRECTORY);
        let hook_trust_snapshot_digest = backup::hook_trust_snapshot_digest(config)?;
        let mut runtime = Self {
            state: Mutex::new(EncryptedReplicationOwnerState::Absent),
            control_memory: memory.control,
            export_memory: memory.export,
            backup_memory: memory.backup,
            config: runtime_config,
            root,
            governor,
            provider,
            database_id: root_identity.database_id,
            security_domain: root_identity.security_domain,
            active_key_id: root_identity.active_key_id.clone(),
            historical_key_ids: root_identity.historical_key_ids.clone(),
            hook_trust_snapshot_digest,
        };
        if !runtime.root_present()? {
            return Ok(runtime);
        }
        let hook_digest = runtime.required_hook_digest()?;
        let operation_io = runtime.observe_owner_operation()?;
        let store = runtime.open_store(operation_io, runtime.config.owner_deadline())?;
        let allowed = runtime.allowed_key_ids()?;
        match EncryptedSourceControl::open(
            store.clone(),
            allowed,
            hook_digest.clone(),
            runtime.config.owner_deadline(),
        ) {
            Ok(source) => {
                source
                    .validate_owner_context(
                        &runtime.root,
                        runtime.database_id,
                        runtime.security_domain,
                        &runtime.active_key_id,
                        &runtime.historical_key_ids,
                        &hook_digest,
                    )
                    .map_err(replication_error)?;
                let state = source.state().map_err(replication_error)?;
                validate_source_head(&state, durable_head)?;
                runtime.state = Mutex::new(EncryptedReplicationOwnerState::Configured(source));
            }
            Err(error) if error.code == "REPLICATION_NOT_CONFIGURED" => {
                runtime.state = Mutex::new(EncryptedReplicationOwnerState::Pending(store));
            }
            Err(error) => return Err(replication_error(error)),
        }
        Ok(runtime)
    }

    pub(in crate::engine) fn initialize(
        &self,
        seed: ReplicationSeed,
        durable_head: u64,
    ) -> Result<ReplicationSourceStatus> {
        seed.validate().map_err(replication_error)?;
        let mut state = self.lock_state()?;
        if let EncryptedReplicationOwnerState::Configured(source) = &*state {
            let installed = source.state().map_err(replication_error)?;
            validate_source_head(&installed, durable_head)?;
            if installed.seed != seed {
                return Err(Error::CodedConflict {
                    code: "REPLICATION_SOURCE_CONFLICT".into(),
                    message: "database already has another replication source identity".into(),
                });
            }
            return Ok(source_status(&installed));
        }
        if seed.base_commit_seq != durable_head {
            return Err(Error::CodedConflict {
                code: "REPLICATION_SEED_HEAD".into(),
                message: "replication seed backup is not at the current durable head".into(),
            });
        }
        let hook_digest = self.required_hook_digest()?;
        let operation_io = self.observe_owner_operation()?;
        if matches!(*state, EncryptedReplicationOwnerState::Absent) {
            let store = self.open_store(operation_io.clone(), self.config.owner_deadline())?;
            *state = EncryptedReplicationOwnerState::Pending(store);
        }
        let EncryptedReplicationOwnerState::Pending(store) = &*state else {
            unreachable!("configured state returned and absent state was materialized")
        };
        let store = store
            .with_write_operation(&operation_io)
            .map_err(replication_error)?;
        let source = EncryptedSourceControl::initialize(
            store,
            self.allowed_key_ids()?,
            hook_digest,
            seed,
            self.config.owner_deadline(),
        )
        .map_err(replication_error)?;
        let installed = source.state().map_err(replication_error)?;
        validate_source_head(&installed, durable_head)?;
        let status = source_status(&installed);
        drop(installed);
        *state = EncryptedReplicationOwnerState::Configured(source);
        Ok(status)
    }

    pub(in crate::engine) fn status(&self, durable_head: u64) -> Result<ReplicationSourceStatus> {
        let source = self.configured_source()?;
        let state = source.state().map_err(replication_error)?;
        validate_source_head(&state, durable_head)?;
        Ok(source_status(&state))
    }

    pub(in crate::engine) fn package_source(
        &self,
        durable_head: u64,
        deadline: Deadline,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedPackageSource> {
        let source = self.configured_source()?;
        let state = source.state().map_err(replication_error)?;
        validate_source_head(&state, durable_head)?;
        if state.exported_head != durable_head {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_REPLICATION_EXPORT_REQUIRED".into(),
                message: "encrypted replication packages do not cover the durable head".into(),
            });
        }
        drop(state);
        source.package_source(deadline).map_err(replication_error)
    }

    pub(in crate::engine) fn register_replica(
        &self,
        replica: ReplicaId,
        durable_head: u64,
    ) -> Result<ReplicationRetentionStatus> {
        let source = self.configured_source()?;
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        drop(source_state);
        let operation_io = self.observe_owner_operation()?;
        source
            .register_replica_with_io(replica, &operation_io, self.config.owner_deadline())
            .map_err(replication_error)?;
        retention_status(&source)
    }

    pub(in crate::engine) fn acknowledge_replica(
        &self,
        acknowledgement: ReplicationAcknowledgement,
        durable_head: u64,
    ) -> Result<ReplicationRetentionStatus> {
        let source = self.configured_source()?;
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        drop(source_state);
        let operation_io = self.observe_owner_operation()?;
        source
            .acknowledge_replica_with_io(
                acknowledgement,
                &operation_io,
                self.config.owner_deadline(),
            )
            .map_err(replication_error)?;
        retention_status(&source)
    }

    pub(in crate::engine) fn retention_status(
        &self,
        durable_head: u64,
    ) -> Result<ReplicationRetentionStatus> {
        let source = self.configured_source()?;
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        drop(source_state);
        retention_status(&source)
    }

    pub(in crate::engine) fn key_dependency_capture(
        &self,
        durable_head: u64,
    ) -> Result<EncryptedReplicationKeyDependencyCapture> {
        let state = self.lock_state()?;
        let EncryptedReplicationOwnerState::Configured(source) = &*state else {
            return Ok(EncryptedReplicationKeyDependencyCapture::empty());
        };
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        drop(source_state);
        source.key_dependency_capture().map_err(replication_error)
    }

    pub(in crate::engine) fn reclaim_packages(
        &self,
        durable_head: u64,
    ) -> Result<cognivium_replication_local::PackageReclamationReceipt> {
        let source = self.configured_source()?;
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        drop(source_state);
        let operation_io = self.observe_owner_operation()?;
        let reclaimed = source
            .reclaim_acknowledged_prefix_with_io(&operation_io, self.config.owner_deadline())
            .map_err(replication_error)?;
        Ok(cognivium_replication_local::PackageReclamationReceipt {
            floor: reclaimed.floor(),
            packages: reclaimed.packages(),
            payload_bytes: reclaimed.payload_bytes(),
        })
    }

    pub(in crate::engine) fn configured_source(
        &self,
    ) -> Result<EncryptedConfiguredSourceGuard<'_>> {
        let state = self.lock_state()?;
        if !matches!(*state, EncryptedReplicationOwnerState::Configured(_)) {
            return Err(not_configured());
        }
        Ok(EncryptedConfiguredSourceGuard { state })
    }

    pub(in crate::engine) fn with_backup_view<T>(
        &self,
        run: impl FnOnce(Option<&EncryptedSourceBackupView<'_>>) -> Result<T>,
    ) -> Result<T> {
        let state = self.lock_state()?;
        let EncryptedReplicationOwnerState::Configured(source) = &*state else {
            return run(None);
        };
        let (operation_io, _observer) = self
            .governor
            .observe_operation(
                &self.backup_memory,
                self.config.operation_io_limits,
                self.config.owner_deadline(),
            )
            .map_err(replication_error)?;
        let view = source
            .backup_retained_view_with_resources(
                &operation_io,
                &self.backup_memory,
                self.config.owner_deadline(),
            )
            .map_err(replication_error)?;
        run(Some(&view))
    }

    pub(in crate::engine) fn require_checkpoint_ready(&self, durable_head: u64) -> Result<()> {
        let state = self.lock_state()?;
        let EncryptedReplicationOwnerState::Configured(source) = &*state else {
            return Ok(());
        };
        let source_state = source.state().map_err(replication_error)?;
        validate_source_head(&source_state, durable_head)?;
        if source_state.exported_head != durable_head {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_REPLICATION_EXPORT_REQUIRED".into(),
                message: "encrypted replication must export the durable head before checkpoint"
                    .into(),
            });
        }
        drop(source_state);
        source
            .key_dependency_snapshot()
            .map_err(replication_error)?;
        Ok(())
    }

    pub(in crate::engine) fn observe_export_operation(
        &self,
        deadline: Deadline,
    ) -> Result<DeviceIoGovernor> {
        self.governor
            .observe_operation(
                &self.export_memory,
                self.config.operation_io_limits,
                deadline,
            )
            .map(|(governor, _observer)| governor)
            .map_err(replication_error)
    }

    pub(in crate::engine) fn export_memory(&self) -> &SharedMemoryBudget {
        &self.export_memory
    }

    fn root_present(&self) -> Result<bool> {
        let deadline = self.config.owner_deadline();
        let operation_io = self.observe_owner_operation()?;
        metadata_result_operation_until(
            &operation_io,
            IoContext::commit_recovery(),
            deadline,
            || match fs::symlink_metadata(&self.root) {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(_) => Err(StableError::new(
                    "REPLICATION_ENCRYPTED_IO",
                    "encrypted replication root inspection failed",
                )),
            },
        )
        .map_err(replication_error)
    }

    fn observe_owner_operation(&self) -> Result<DeviceIoGovernor> {
        self.governor
            .observe_operation(
                &self.control_memory,
                self.config.operation_io_limits,
                self.config.owner_deadline(),
            )
            .map(|(governor, _observer)| governor)
            .map_err(replication_error)
    }

    fn open_store(
        &self,
        operation_io: DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<EncryptedPackageStore> {
        EncryptedPackageStore::open(
            &self.root,
            operation_io,
            self.config.storage,
            self.provider.clone(),
            self.database_id,
            self.security_domain,
            self.active_key_id.clone(),
            self.control_memory.clone(),
            deadline,
        )
        .map_err(replication_error)
    }

    fn allowed_key_ids(&self) -> Result<Vec<String>> {
        let count = self
            .historical_key_ids
            .len()
            .checked_add(1)
            .ok_or_else(|| {
                Error::InvalidInput("encrypted replication key policy is invalid".into())
            })?;
        let mut allowed = Vec::new();
        allowed
            .try_reserve_exact(count)
            .map_err(|_| Error::Backpressure {
                code: "MEMORY_ALLOCATION_FAILED".into(),
                message: "encrypted replication key policy allocation failed".into(),
            })?;
        allowed.push(self.active_key_id.clone());
        allowed.extend(self.historical_key_ids.iter().cloned());
        Ok(allowed)
    }

    fn required_hook_digest(&self) -> Result<Digest> {
        self.hook_trust_snapshot_digest
            .clone()
            .ok_or_else(|| Error::CodedConflict {
                code: "HOOK_TRUST_SNAPSHOT_REQUIRED".into(),
                message: "encrypted replication requires an operator Hook trust snapshot".into(),
            })
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, EncryptedReplicationOwnerState>> {
        self.state.lock().map_err(|_| Error::RecoveryRequired {
            code: "ENCRYPTED_REPLICATION_RUNTIME_POISONED".into(),
            message: "encrypted replication requires authenticated reopen".into(),
        })
    }
}

fn validate_source_head(state: &ReplicationSourceState, durable_head: u64) -> Result<()> {
    if state.seed.base_commit_seq > durable_head || state.exported_head > durable_head {
        Err(super::persistence::corrupt_message(
            "encrypted replication source state exceeds the database durable head",
        ))
    } else {
        Ok(())
    }
}

fn source_status(state: &ReplicationSourceState) -> ReplicationSourceStatus {
    ReplicationSourceStatus {
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_base_commit_seq: state.seed.base_commit_seq,
        seed_digest: state.seed.canonical_digest(),
        exported_head: state.exported_head,
        last_package_digest: state.last_package_digest.clone(),
        revision: state.revision,
    }
}

fn retention_status(source: &EncryptedSourceControl) -> Result<ReplicationRetentionStatus> {
    let state = source.retention_state().map_err(replication_error)?;
    Ok(ReplicationRetentionStatus {
        required_replicas: state.replicas.len(),
        acknowledged_replicas: state
            .replicas
            .values()
            .filter(|value| value.is_some())
            .count(),
        reclamation_floor: state.reclamation_floor().map_err(replication_error)?,
        revision: state.revision,
    })
}

fn not_configured() -> Error {
    Error::CodedConflict {
        code: "REPLICATION_NOT_CONFIGURED".into(),
        message: "replication source is not configured".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;

    #[test]
    fn runtime_defaults_and_each_independent_resource_limit_are_validated() {
        let resources = ResourceGovernorConfig::default();
        let defaults = EncryptedReplicationRuntimeConfig::default();
        defaults.validate(&resources).unwrap();
        let minimum =
            minimum_encrypted_replication_control_memory_hard_bytes(defaults.storage).unwrap();
        let backup_minimum =
            minimum_encrypted_replication_backup_memory_hard_bytes(defaults.storage).unwrap();
        EncryptedReplicationRuntimeConfig {
            control_memory_hard_bytes: minimum,
            export_memory_hard_bytes: MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES,
            backup_memory_hard_bytes: backup_minimum,
            ..defaults
        }
        .validate(&resources)
        .unwrap();
        let staging_heavy_storage = EncryptedReplicationConfig {
            max_staging_entries: 100_000,
            ..defaults.storage
        };
        let staging_heavy_minimum =
            minimum_encrypted_replication_control_memory_hard_bytes(staging_heavy_storage).unwrap();
        EncryptedReplicationRuntimeConfig {
            storage: staging_heavy_storage,
            control_memory_hard_bytes: staging_heavy_minimum,
            ..defaults
        }
        .validate(&resources)
        .unwrap();
        assert!(
            EncryptedReplicationRuntimeConfig {
                storage: staging_heavy_storage,
                control_memory_hard_bytes: staging_heavy_minimum - 1,
                ..defaults
            }
            .validate(&resources)
            .is_err()
        );

        for invalid in [
            EncryptedReplicationRuntimeConfig {
                control_memory_hard_bytes: minimum - 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                export_memory_hard_bytes: MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES
                    - 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                backup_memory_hard_bytes: backup_minimum - 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                control_memory_hard_bytes: resources.retained_memory_hard_bytes + 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                export_memory_hard_bytes: resources.retained_memory_hard_bytes + 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                backup_memory_hard_bytes: resources.retained_memory_hard_bytes + 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                operation_io_limits: DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 0,
                    ..defaults.operation_io_limits
                },
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                operation_io_limits: DeviceIoOperationLimits {
                    maximum_metadata_operations: 0,
                    ..defaults.operation_io_limits
                },
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                owner_operation_timeout_millis: 0,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                owner_operation_timeout_millis: MAX_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS + 1,
                ..defaults
            },
            EncryptedReplicationRuntimeConfig {
                storage: EncryptedReplicationConfig {
                    max_catalog_entries: 0,
                    ..defaults.storage
                },
                ..defaults
            },
        ] {
            assert!(invalid.validate(&resources).is_err());
        }
    }

    #[test]
    fn owner_deadline_uses_the_frozen_configured_duration() {
        let config = EncryptedReplicationRuntimeConfig {
            owner_operation_timeout_millis: 30_000,
            ..EncryptedReplicationRuntimeConfig::default()
        };
        assert!(config.owner_deadline().check().is_ok());
    }

    #[test]
    fn operation_observer_memory_fits_the_control_child() {
        let config = EncryptedReplicationRuntimeConfig::default();
        let memory = SharedMemoryBudget::new(config.control_memory_hard_bytes);
        let reservation = memory
            .reserve(cognivium_resource_governor::OPERATION_OBSERVER_MEMORY_BYTES)
            .unwrap();
        assert_eq!(memory.usage().used, reservation.bytes());
        drop(reservation);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn exact_export_memory_holds_one_observer_and_maximum_record() {
        let memory =
            SharedMemoryBudget::new(MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES);
        let governor =
            DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default())
                .unwrap();
        let (observed, observer) = governor
            .observe_operation(
                &memory,
                EncryptedReplicationRuntimeConfig::default().operation_io_limits,
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap();
        let record = memory
            .reserve(MAX_REPLICATION_RECORD_BYTES as usize)
            .unwrap();
        assert_eq!(
            memory.usage().used,
            MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES
        );
        drop(record);
        drop(observed);
        drop(observer);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn exact_backup_memory_holds_one_observer_and_full_inventory_admission() {
        let config = EncryptedReplicationRuntimeConfig::default();
        let minimum =
            minimum_encrypted_replication_backup_memory_hard_bytes(config.storage).unwrap();
        let memory = SharedMemoryBudget::new(minimum);
        let governor =
            DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default())
                .unwrap();
        let (observed, observer) = governor
            .observe_operation(
                &memory,
                config.operation_io_limits,
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap();
        let retained = memory
            .reserve(
                cognivium_replication_encrypted_local::minimum_source_retained_backup_memory_bytes(
                    config.storage,
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(memory.usage().used, minimum);
        drop(retained);
        drop(observed);
        drop(observer);
        assert_eq!(memory.usage().used, 0);
    }
}
