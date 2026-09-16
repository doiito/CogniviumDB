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
    BatchAdmission, PackageSource, ReplicationBatch, ReplicationSeed, ReplicationSourceState,
    ReplicationTermTransition,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{
    ReplicationBackupFile, bounded_json, capacity, corrupt, error,
    faults::{SourceFaultPoint, SourceHooks},
    io,
    store::LocalReplicationConfig,
};

const SOURCE_FILE: &str = "SOURCE.json";
const NEXT_FILE: &str = "SOURCE.next";
const INITIAL_FILE: &str = "SOURCE.init";
const SOURCE_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceEnvelope {
    format_version: u16,
    state: ReplicationSourceState,
    state_digest: Digest,
}

#[derive(Debug)]
struct ResidentSourceState {
    state: ReplicationSourceState,
    _memory: MemoryReservation,
}

#[derive(Debug, Clone)]
pub struct SourceStateHandle(Arc<ResidentSourceState>);

impl Deref for SourceStateHandle {
    type Target = ReplicationSourceState;

    fn deref(&self) -> &Self::Target {
        &self.0.state
    }
}

#[derive(Debug, Clone)]
struct ControlStorage {
    root: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: SharedMemoryBudget,
    hooks: SourceHooks,
}

#[derive(Debug, Clone)]
pub struct LocalSourceControl {
    storage: ControlStorage,
    operation: Arc<Mutex<()>>,
    runtime: Arc<Mutex<ControlRuntime>>,
}

#[derive(Debug)]
pub struct SourceControlSession<'a> {
    control: &'a LocalSourceControl,
    _operation: std::sync::MutexGuard<'a, ()>,
}

#[derive(Debug)]
struct ControlRuntime {
    state: SourceStateHandle,
    recovery_required: bool,
}

impl LocalSourceControl {
    pub fn initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        seed: ReplicationSeed,
    ) -> Result<Self> {
        Self::initialize_with_hooks(root, governor, config, memory, seed, SourceHooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn initialize_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        seed: ReplicationSeed,
        controller: crate::SourceFaultController,
    ) -> Result<Self> {
        Self::initialize_with_hooks(
            root,
            governor,
            config,
            memory,
            seed,
            SourceHooks { controller },
        )
    }

    fn initialize_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        seed: ReplicationSeed,
        hooks: SourceHooks,
    ) -> Result<Self> {
        let storage = ControlStorage::open(root, governor, config, memory, hooks)?;
        let expected = ReplicationSourceState::from_seed(seed)?;
        let handle = if storage.source_exists()? {
            let installed = storage.load_handle()?;
            if installed.seed != expected.seed {
                return Err(error(
                    "REPLICATION_SOURCE_CONFLICT",
                    "replication source is already initialized with another seed",
                ));
            }
            installed
        } else {
            storage.remove_stale_temporary()?;
            let handle = storage.resident(expected)?;
            storage.publish_initial(&handle)?;
            handle
        };
        storage.remove_stale_temporary()?;
        Ok(Self::from_parts(storage, handle))
    }

    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, config, memory, SourceHooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        controller: crate::SourceFaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, config, memory, SourceHooks { controller })
    }

    fn open_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        hooks: SourceHooks,
    ) -> Result<Self> {
        let storage = ControlStorage::open(root, governor, config, memory, hooks)?;
        if !storage.source_exists()? {
            storage.remove_stale_temporary()?;
            return Err(error(
                "REPLICATION_NOT_CONFIGURED",
                "replication source control is not initialized",
            ));
        }
        let handle = storage.load_handle()?;
        storage.remove_stale_temporary()?;
        Ok(Self::from_parts(storage, handle))
    }

    pub fn state(&self) -> Result<SourceStateHandle> {
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        Ok(runtime.state.clone())
    }

    pub fn begin_operation(&self) -> Result<SourceControlSession<'_>> {
        Ok(SourceControlSession {
            control: self,
            _operation: self.operation.lock().map_err(lock_error)?,
        })
    }

    /// Re-read and validate the durable authority before it is copied by a
    /// database backup. The returned proof binds the exact source bytes.
    pub fn backup_file(&self) -> Result<ReplicationBackupFile> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        let (durable, integrity) = self.storage.load_handle_with_integrity()?;
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        if *durable != *runtime.state {
            return Err(corrupt(
                "durable replication source state differs from its resident authority",
            ));
        }
        Ok(ReplicationBackupFile::new(
            SOURCE_FILE,
            self.storage.root.join(SOURCE_FILE),
            integrity,
        ))
    }

    fn install_locked(&self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let mut next_state = (*runtime.state).clone();
        let admission = next_state.install(batch)?;
        if admission == BatchAdmission::AlreadyInstalled {
            return Ok(admission);
        }
        let next = self.storage.resident(next_state)?;
        if let Err(failure) = self.storage.publish_replace(&next) {
            runtime.recovery_required |= failure.uncertain;
            return Err(failure.error);
        }
        runtime.state = next;
        Ok(admission)
    }

    pub fn advance_term(&self, transition: &ReplicationTermTransition) -> Result<()> {
        let _operation = self.operation.lock().map_err(lock_error)?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let mut next_state = (*runtime.state).clone();
        next_state.advance_term(transition)?;
        let next = self.storage.resident(next_state)?;
        if let Err(failure) = self.storage.publish_replace(&next) {
            runtime.recovery_required |= failure.uncertain;
            return Err(failure.error);
        }
        runtime.state = next;
        Ok(())
    }

    /// Reconcile durable source progress from the immutable local spool.
    pub fn reconcile(&self, packages: &crate::LocalPackageStore) -> Result<u64> {
        self.begin_operation()?.reconcile(packages)
    }

    pub fn root(&self) -> &Path {
        &self.storage.root
    }

    fn from_parts(storage: ControlStorage, state: SourceStateHandle) -> Self {
        Self {
            storage,
            operation: Arc::new(Mutex::new(())),
            runtime: Arc::new(Mutex::new(ControlRuntime {
                state,
                recovery_required: false,
            })),
        }
    }
}

impl SourceControlSession<'_> {
    pub fn state(&self) -> Result<SourceStateHandle> {
        self.control.state()
    }

    pub fn reconcile(&self, packages: &crate::LocalPackageStore) -> Result<u64> {
        self.reconcile_through(packages, u64::MAX)
    }

    pub fn reconcile_through(
        &self,
        packages: &crate::LocalPackageStore,
        maximum_head: u64,
    ) -> Result<u64> {
        let initial = self.control.state()?;
        if initial.exported_head > maximum_head {
            return Err(error(
                "REPLICATION_SOURCE_AHEAD",
                "replication source progress exceeds the allowed durable head",
            ));
        }
        if initial.exported_head > initial.seed.base_commit_seq {
            let package = packages.verify(&initial.last_package_digest)?;
            if package.last_commit_seq != initial.exported_head
                || package.package_digest != initial.last_package_digest
            {
                return Err(corrupt(
                    "replication source state is ahead of its immutable spool",
                ));
            }
        }
        drop(initial);
        let mut installed = 0u64;
        loop {
            let head = self.control.state()?.exported_head;
            let Some(candidate) = packages.next_batch(head)? else {
                return Ok(installed);
            };
            if candidate.last_commit_seq > maximum_head {
                return Err(error(
                    "REPLICATION_SOURCE_AHEAD",
                    "replication spool package exceeds the allowed durable head",
                ));
            }
            let verified = packages.verify(&candidate.package_digest)?;
            if verified != candidate {
                return Err(corrupt(
                    "replication spool manifest changed during source reconciliation",
                ));
            }
            if self.control.install_locked(&verified)? == BatchAdmission::Install {
                installed = installed.checked_add(1).ok_or_else(|| {
                    error(
                        "REPLICATION_CONTROL_LIMIT",
                        "replication reconciliation count overflows",
                    )
                })?;
            }
        }
    }

    pub fn record_published(
        &self,
        packages: &crate::LocalPackageStore,
        batch: &ReplicationBatch,
    ) -> Result<BatchAdmission> {
        let verified = packages.verify(&batch.package_digest)?;
        if &verified != batch {
            return Err(corrupt(
                "published replication package differs from its source receipt",
            ));
        }
        self.control.install_locked(&verified)
    }
}

impl ControlRuntime {
    fn ensure_healthy(&self) -> Result<()> {
        if self.recovery_required {
            Err(error(
                "REPLICATION_CONTROL_RECOVERY_REQUIRED",
                "replication source publication outcome requires reopen",
            ))
        } else {
            Ok(())
        }
    }
}

impl ControlStorage {
    fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        hooks: SourceHooks,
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

    fn source_exists(&self) -> Result<bool> {
        io::path_exists(&self.root.join(SOURCE_FILE), &self.governor, self.context)
    }

    fn resident(&self, state: ReplicationSourceState) -> Result<SourceStateHandle> {
        state.validate()?;
        let reservation = self
            .memory
            .reserve(self.config.source_state_memory_upper_bound()?)?;
        Ok(SourceStateHandle(Arc::new(ResidentSourceState {
            state,
            _memory: reservation,
        })))
    }

    fn load_handle(&self) -> Result<SourceStateHandle> {
        self.load_handle_with_integrity().map(|(handle, _)| handle)
    }

    fn load_handle_with_integrity(&self) -> Result<(SourceStateHandle, FileIntegrity)> {
        let reservation = self
            .memory
            .reserve(self.config.source_state_memory_upper_bound()?)?;
        let bytes = io::read_bounded(
            &self.root.join(SOURCE_FILE),
            self.config.max_control_bytes,
            "source control",
            &self.governor,
            self.context,
        )?;
        let envelope: SourceEnvelope = serde_json::from_slice(&bytes)
            .map_err(|value| corrupt(format!("replication source control is invalid: {value}")))?;
        validate_envelope(&envelope)?;
        let integrity = FileIntegrity {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        Ok((
            SourceStateHandle(Arc::new(ResidentSourceState {
                state: envelope.state,
                _memory: reservation,
            })),
            integrity,
        ))
    }

    fn publish_initial(&self, state: &SourceStateHandle) -> Result<()> {
        let bytes = self.encode(state)?;
        let _capacity = self.reserve_capacity()?;
        let temporary = self.root.join(INITIAL_FILE);
        let mut cleanup = PendingFile::new(temporary.clone());
        let mut file = io::create_new_file(&temporary, &self.governor, self.context)?;
        self.hooks.hit(SourceFaultPoint::InitialCreated)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        self.hooks.hit(SourceFaultPoint::InitialWritten)?;
        io::sync_file(&file, &self.governor, self.context)?;
        self.hooks.hit(SourceFaultPoint::InitialSynced)?;
        drop(file);
        if !io::rename_no_replace(
            &temporary,
            &self.root.join(SOURCE_FILE),
            &self.governor,
            self.context,
        )? {
            return Err(error(
                "REPLICATION_SOURCE_CONFLICT",
                "replication source was initialized concurrently",
            ));
        }
        cleanup.installed = true;
        self.hooks
            .hit(SourceFaultPoint::InitialRenamed)
            .map_err(source_publication_uncertain)?;
        io::sync_directory(&self.root, &self.governor, self.context)
            .map_err(source_publication_uncertain)?;
        self.hooks
            .hit(SourceFaultPoint::InitialRootSynced)
            .map_err(source_publication_uncertain)
    }

    fn publish_replace(
        &self,
        state: &SourceStateHandle,
    ) -> std::result::Result<(), PublishFailure> {
        let bytes = self.encode(state).map_err(PublishFailure::stable)?;
        let _capacity = self.reserve_capacity().map_err(PublishFailure::stable)?;
        self.remove_stale_temporary()
            .map_err(PublishFailure::stable)?;
        let next = self.root.join(NEXT_FILE);
        let mut cleanup = PendingFile::new(next.clone());
        let mut file = io::create_new_file(&next, &self.governor, self.context)
            .map_err(PublishFailure::stable)?;
        self.hooks
            .hit(SourceFaultPoint::NextCreated)
            .map_err(PublishFailure::stable)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)
            .map_err(PublishFailure::stable)?;
        self.hooks
            .hit(SourceFaultPoint::NextWritten)
            .map_err(PublishFailure::stable)?;
        io::sync_file(&file, &self.governor, self.context).map_err(PublishFailure::stable)?;
        self.hooks
            .hit(SourceFaultPoint::NextSynced)
            .map_err(PublishFailure::stable)?;
        drop(file);
        self.hooks
            .hit(SourceFaultPoint::BeforeReplace)
            .map_err(PublishFailure::stable)?;
        io::rename_replace(
            &next,
            &self.root.join(SOURCE_FILE),
            &self.governor,
            self.context,
        )
        .map_err(PublishFailure::stable)?;
        cleanup.installed = true;
        self.hooks
            .hit(SourceFaultPoint::Replaced)
            .map_err(PublishFailure::uncertain)?;
        io::sync_directory(&self.root, &self.governor, self.context)
            .map_err(PublishFailure::uncertain)?;
        self.hooks
            .hit(SourceFaultPoint::ReplaceRootSynced)
            .map_err(PublishFailure::uncertain)
    }

    fn encode(&self, state: &SourceStateHandle) -> Result<Vec<u8>> {
        let envelope = SourceEnvelope {
            format_version: SOURCE_FORMAT_VERSION,
            state: (**state).clone(),
            state_digest: state.canonical_digest(),
        };
        bounded_json::serialize(&envelope, self.config.max_control_bytes).map_err(|value| {
            let code = if value.is_io() {
                "REPLICATION_CONTROL_LIMIT"
            } else {
                "REPLICATION_CONTROL_WRITE"
            };
            error(code, value.to_string())
        })
    }

    fn reserve_capacity(&self) -> Result<DeviceCapacityPermit> {
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let requested = capacity::file_publication_upper_bound(
            self.config.max_control_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    fn remove_stale_temporary(&self) -> Result<()> {
        let mut removed = false;
        for name in [NEXT_FILE, INITIAL_FILE] {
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

fn validate_envelope(envelope: &SourceEnvelope) -> Result<()> {
    envelope.state.validate()?;
    if envelope.format_version != SOURCE_FORMAT_VERSION
        || envelope.state_digest != envelope.state.canonical_digest()
    {
        return Err(corrupt(
            "replication source control version or digest is invalid",
        ));
    }
    Ok(())
}

fn source_publication_uncertain(value: StableError) -> StableError {
    error(
        "REPLICATION_CONTROL_PUBLICATION_UNCERTAIN",
        format!("replication source publication requires reopen: {value}"),
    )
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    error(
        "REPLICATION_CONTROL_LOCK",
        "replication source control lock is poisoned",
    )
}
