use std::{
    fs,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use cognivium_common::{
    Digest, MemoryReservation, Result, SharedMemoryBudget, StableError, stream_io::FileIntegrity,
};
use cognivium_replication_api::{
    ReplicaId, ReplicationAcknowledgement, ReplicationRetentionState, ReplicationSourceState,
    RetentionAdmission,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{
    ReplicationBackupFile, bounded_json, capacity, corrupt, error,
    faults::{RetentionFaultPoint, RetentionHooks},
    io,
    store::LocalReplicationConfig,
};

pub const RETENTION_FILE: &str = "RETENTION.json";
const INITIAL_FILE: &str = "RETENTION.init";
const NEXT_FILE: &str = "RETENTION.next";
const RETENTION_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionEnvelope {
    format_version: u16,
    state: ReplicationRetentionState,
    state_digest: Digest,
}

#[derive(Debug)]
struct ResidentRetentionState {
    state: ReplicationRetentionState,
    _memory: MemoryReservation,
}

#[derive(Debug, Clone)]
pub struct RetentionStateHandle(Arc<ResidentRetentionState>);

impl Deref for RetentionStateHandle {
    type Target = ReplicationRetentionState;

    fn deref(&self) -> &Self::Target {
        &self.0.state
    }
}

#[derive(Debug, Clone)]
struct RetentionStorage {
    root: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: SharedMemoryBudget,
    hooks: RetentionHooks,
}

#[derive(Debug)]
struct RetentionRuntime {
    state: RetentionStateHandle,
    recovery_required: bool,
}

#[derive(Debug, Clone)]
pub struct LocalRetentionControl {
    storage: RetentionStorage,
    operation: Arc<Mutex<()>>,
    runtime: Arc<Mutex<RetentionRuntime>>,
}

impl LocalRetentionControl {
    pub fn initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
    ) -> Result<Self> {
        Self::initialize_with_hooks(
            root,
            governor,
            config,
            memory,
            source,
            RetentionHooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn initialize_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
        controller: crate::RetentionFaultController,
    ) -> Result<Self> {
        Self::initialize_with_hooks(
            root,
            governor,
            config,
            memory,
            source,
            RetentionHooks { controller },
        )
    }

    fn initialize_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
        hooks: RetentionHooks,
    ) -> Result<Self> {
        let storage = RetentionStorage::open(root, governor, config, memory, hooks)?;
        let expected = ReplicationRetentionState::new(source)?;
        let state = if storage.exists()? {
            let installed = storage.load()?;
            ensure_source_binding(&installed, source)?;
            installed
        } else {
            storage.remove_temporaries()?;
            let state = storage.resident(expected)?;
            storage.publish_initial(&state)?;
            state
        };
        storage.remove_temporaries()?;
        Ok(Self::from_parts(storage, state))
    }

    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
    ) -> Result<Self> {
        Self::open_with_hooks(
            root,
            governor,
            config,
            memory,
            source,
            RetentionHooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
        controller: crate::RetentionFaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(
            root,
            governor,
            config,
            memory,
            source,
            RetentionHooks { controller },
        )
    }

    fn open_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
        hooks: RetentionHooks,
    ) -> Result<Self> {
        let storage = RetentionStorage::open(root, governor, config, memory, hooks)?;
        if !storage.exists()? {
            storage.remove_temporaries()?;
            return Err(error(
                "REPLICATION_RETENTION_NOT_CONFIGURED",
                "replication retention authority is not initialized",
            ));
        }
        let state = storage.load()?;
        ensure_source_binding(&state, source)?;
        storage.remove_temporaries()?;
        Ok(Self::from_parts(storage, state))
    }

    pub fn state(&self) -> Result<RetentionStateHandle> {
        let runtime = self.runtime.lock().map_err(lock_error)?;
        if runtime.recovery_required {
            return Err(error(
                "REPLICATION_RETENTION_RECOVERY_REQUIRED",
                "replication retention publication outcome requires reopen",
            ));
        }
        Ok(runtime.state.clone())
    }

    pub fn register(
        &self,
        source: &ReplicationSourceState,
        replica: ReplicaId,
    ) -> Result<RetentionAdmission> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        self.update(source, |state| {
            let aligned = state.align_source(source)?;
            let registered = state.register(replica)?;
            Ok(
                if aligned == RetentionAdmission::Installed
                    || registered == RetentionAdmission::Installed
                {
                    RetentionAdmission::Installed
                } else {
                    RetentionAdmission::AlreadyInstalled
                },
            )
        })
    }

    pub fn acknowledge(
        &self,
        source: &ReplicationSourceState,
        acknowledgement: ReplicationAcknowledgement,
        authoritative_digest: &Digest,
    ) -> Result<RetentionAdmission> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        self.update(source, |state| {
            state.align_source(source)?;
            state.acknowledge(source, acknowledgement, authoritative_digest)
        })
    }

    pub fn align_source(&self, source: &ReplicationSourceState) -> Result<RetentionAdmission> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        self.update(source, |state| state.align_source(source))
    }

    pub fn backup_file(&self) -> Result<ReplicationBackupFile> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        let (durable, integrity) = self.storage.load_with_integrity()?;
        let runtime = self.runtime.lock().map_err(lock_error)?;
        if runtime.recovery_required || *durable != *runtime.state {
            return Err(corrupt(
                "durable retention state differs from its resident authority",
            ));
        }
        Ok(ReplicationBackupFile::new(
            RETENTION_FILE,
            self.storage.root.join(RETENTION_FILE),
            integrity,
        ))
    }

    fn update(
        &self,
        source: &ReplicationSourceState,
        mutate: impl FnOnce(&mut ReplicationRetentionState) -> Result<RetentionAdmission>,
    ) -> Result<RetentionAdmission> {
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        if runtime.recovery_required {
            return Err(error(
                "REPLICATION_RETENTION_RECOVERY_REQUIRED",
                "replication retention publication outcome requires reopen",
            ));
        }
        ensure_source_binding(&runtime.state, source)?;
        let mut next = (*runtime.state).clone();
        let admission = mutate(&mut next)?;
        if admission == RetentionAdmission::AlreadyInstalled {
            return Ok(admission);
        }
        let next = self.storage.resident(next)?;
        if let Err(failure) = self.storage.publish_replace(&next) {
            runtime.recovery_required |= failure.uncertain;
            return Err(failure.error);
        }
        runtime.state = next;
        Ok(admission)
    }

    fn from_parts(storage: RetentionStorage, state: RetentionStateHandle) -> Self {
        Self {
            storage,
            operation: Arc::new(Mutex::new(())),
            runtime: Arc::new(Mutex::new(RetentionRuntime {
                state,
                recovery_required: false,
            })),
        }
    }
}

impl RetentionStorage {
    fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        hooks: RetentionHooks,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        Ok(Self {
            root,
            governor,
            context,
            config,
            memory,
            hooks,
        })
    }

    fn exists(&self) -> Result<bool> {
        io::path_exists(
            &self.root.join(RETENTION_FILE),
            &self.governor,
            self.context,
        )
    }

    fn resident(&self, state: ReplicationRetentionState) -> Result<RetentionStateHandle> {
        state.validate()?;
        let reservation = self
            .memory
            .reserve(self.config.retention_state_memory_upper_bound()?)?;
        Ok(RetentionStateHandle(Arc::new(ResidentRetentionState {
            state,
            _memory: reservation,
        })))
    }

    fn load(&self) -> Result<RetentionStateHandle> {
        self.load_with_integrity().map(|value| value.0)
    }

    fn load_with_integrity(&self) -> Result<(RetentionStateHandle, FileIntegrity)> {
        let reservation = self
            .memory
            .reserve(self.config.retention_state_memory_upper_bound()?)?;
        let bytes = io::read_bounded(
            &self.root.join(RETENTION_FILE),
            self.config.max_retention_bytes,
            "retention control",
            &self.governor,
            self.context,
        )?;
        let envelope: RetentionEnvelope = serde_json::from_slice(&bytes)
            .map_err(|value| corrupt(format!("replication retention is invalid: {value}")))?;
        validate_envelope(&envelope)?;
        let integrity = FileIntegrity {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        Ok((
            RetentionStateHandle(Arc::new(ResidentRetentionState {
                state: envelope.state,
                _memory: reservation,
            })),
            integrity,
        ))
    }

    fn publish_initial(&self, state: &RetentionStateHandle) -> Result<()> {
        let bytes = self.encode(state)?;
        let _capacity = self.reserve_capacity()?;
        let temporary = self.root.join(INITIAL_FILE);
        let mut cleanup = PendingFile::new(temporary.clone());
        let mut file = io::create_new_file(&temporary, &self.governor, self.context)?;
        self.hooks.hit(RetentionFaultPoint::InitialCreated)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        self.hooks.hit(RetentionFaultPoint::InitialWritten)?;
        io::sync_file(&file, &self.governor, self.context)?;
        self.hooks.hit(RetentionFaultPoint::InitialSynced)?;
        drop(file);
        if !io::rename_no_replace(
            &temporary,
            &self.root.join(RETENTION_FILE),
            &self.governor,
            self.context,
        )? {
            return Err(error(
                "REPLICATION_RETENTION_CONFLICT",
                "replication retention was initialized concurrently",
            ));
        }
        cleanup.installed = true;
        self.hooks
            .hit(RetentionFaultPoint::InitialRenamed)
            .map_err(publication_uncertain)?;
        io::sync_directory(&self.root, &self.governor, self.context)
            .map_err(publication_uncertain)?;
        self.hooks
            .hit(RetentionFaultPoint::InitialRootSynced)
            .map_err(publication_uncertain)
    }

    fn publish_replace(
        &self,
        state: &RetentionStateHandle,
    ) -> std::result::Result<(), PublishFailure> {
        let bytes = self.encode(state).map_err(PublishFailure::stable)?;
        let _capacity = self.reserve_capacity().map_err(PublishFailure::stable)?;
        self.remove_temporaries().map_err(PublishFailure::stable)?;
        let next = self.root.join(NEXT_FILE);
        let mut cleanup = PendingFile::new(next.clone());
        let mut file = io::create_new_file(&next, &self.governor, self.context)
            .map_err(PublishFailure::stable)?;
        self.hooks
            .hit(RetentionFaultPoint::NextCreated)
            .map_err(PublishFailure::stable)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)
            .map_err(PublishFailure::stable)?;
        self.hooks
            .hit(RetentionFaultPoint::NextWritten)
            .map_err(PublishFailure::stable)?;
        io::sync_file(&file, &self.governor, self.context).map_err(PublishFailure::stable)?;
        self.hooks
            .hit(RetentionFaultPoint::NextSynced)
            .map_err(PublishFailure::stable)?;
        drop(file);
        self.hooks
            .hit(RetentionFaultPoint::BeforeReplace)
            .map_err(PublishFailure::stable)?;
        io::rename_replace(
            &next,
            &self.root.join(RETENTION_FILE),
            &self.governor,
            self.context,
        )
        .map_err(PublishFailure::stable)?;
        cleanup.installed = true;
        self.hooks
            .hit(RetentionFaultPoint::Replaced)
            .map_err(PublishFailure::uncertain)?;
        io::sync_directory(&self.root, &self.governor, self.context)
            .map_err(PublishFailure::uncertain)?;
        self.hooks
            .hit(RetentionFaultPoint::ReplaceRootSynced)
            .map_err(PublishFailure::uncertain)
    }

    fn encode(&self, state: &RetentionStateHandle) -> Result<Vec<u8>> {
        bounded_json::serialize(
            &RetentionEnvelope {
                format_version: RETENTION_FORMAT_VERSION,
                state: (**state).clone(),
                state_digest: state.canonical_digest(),
            },
            self.config.max_retention_bytes,
        )
        .map_err(|value| error("REPLICATION_RETENTION_WRITE", value.to_string()))
    }

    fn reserve_capacity(&self) -> Result<DeviceCapacityPermit> {
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let requested = capacity::file_publication_upper_bound(
            self.config.max_retention_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    fn remove_temporaries(&self) -> Result<()> {
        let mut removed = false;
        for name in [INITIAL_FILE, NEXT_FILE] {
            let path = self.root.join(name);
            if io::path_exists(&path, &self.governor, self.context)? {
                io::remove_file(&path, &self.governor, self.context)?;
                removed = true;
            }
        }
        if removed {
            io::sync_directory(&self.root, &self.governor, self.context)?;
        }
        Ok(())
    }
}

fn ensure_source_binding(
    retention: &ReplicationRetentionState,
    source: &ReplicationSourceState,
) -> Result<()> {
    retention.validate()?;
    source.validate()?;
    if retention.lineage_id != source.seed.lineage_id
        || retention.seed_digest != source.seed.canonical_digest()
    {
        return Err(error(
            "REPLICATION_RETENTION_IDENTITY",
            "replication retention authority is bound to another source seed",
        ));
    }
    Ok(())
}

fn validate_envelope(envelope: &RetentionEnvelope) -> Result<()> {
    envelope.state.validate()?;
    if envelope.format_version != RETENTION_FORMAT_VERSION
        || envelope.state_digest != envelope.state.canonical_digest()
    {
        return Err(corrupt(
            "replication retention version or canonical digest is invalid",
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct PublishFailure {
    error: StableError,
    uncertain: bool,
}

impl PublishFailure {
    fn stable(error: StableError) -> Self {
        Self {
            error,
            uncertain: false,
        }
    }

    fn uncertain(error: StableError) -> Self {
        Self {
            error,
            uncertain: true,
        }
    }
}

#[derive(Debug)]
struct PendingFile {
    path: PathBuf,
    installed: bool,
}

impl PendingFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        if !self.installed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn publication_uncertain(value: StableError) -> StableError {
    error(
        "REPLICATION_RETENTION_PUBLICATION_UNCERTAIN",
        format!("replication retention publication requires reopen: {value}"),
    )
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    error(
        "REPLICATION_RETENTION_LOCK",
        "replication retention control lock is poisoned",
    )
}
