use std::{
    fs,
    ops::Deref,
    path::{Path, PathBuf},
    sync::Arc,
};

use cognivium_common::{
    Digest, MemoryReservation, Result, SharedMemoryBudget, stream_io::FileIntegrity,
};
use cognivium_replication_api::ReplicationReceiverState;
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{
    ReplicationBackupFile, bounded_json, capacity, corrupt, error, io,
    store::LocalReplicationConfig,
};

const RECEIVER_FILE: &str = "RECEIVER.json";
const INITIAL_FILE: &str = "RECEIVER.init";
const RECEIVER_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiverEnvelope {
    format_version: u16,
    state: ReplicationReceiverState,
    state_digest: Digest,
}

#[derive(Debug)]
struct ResidentReceiverState {
    state: ReplicationReceiverState,
    _memory: MemoryReservation,
}

#[derive(Debug, Clone)]
pub struct ReceiverStateHandle(Arc<ResidentReceiverState>);

impl Deref for ReceiverStateHandle {
    type Target = ReplicationReceiverState;

    fn deref(&self) -> &Self::Target {
        &self.0.state
    }
}

/// Immutable receiver authority embedded in one replica generation.
#[derive(Debug)]
pub struct LocalReceiverControl {
    root: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: SharedMemoryBudget,
    state: ReceiverStateHandle,
}

impl LocalReceiverControl {
    pub fn initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        state: ReplicationReceiverState,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        state.validate()?;
        if io::path_exists(&root.join(RECEIVER_FILE), &governor, context)? {
            let installed = load_handle_at(&root, &governor, context, config, &memory)?.0;
            if *installed != state {
                return Err(error(
                    "REPLICA_RECEIVER_CONFLICT",
                    "replica generation already has another receiver state",
                ));
            }
            return Ok(Self {
                root,
                governor,
                context,
                config,
                memory,
                state: installed,
            });
        }
        let reservation = memory.reserve(config.control_state_memory_upper_bound()?)?;
        let state = ReceiverStateHandle(Arc::new(ResidentReceiverState {
            state,
            _memory: reservation,
        }));
        let control = Self {
            root,
            governor,
            context,
            config,
            memory,
            state,
        };
        control.remove_stale_initial()?;
        control.publish_initial()?;
        Ok(control)
    }

    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        if !io::path_exists(&root.join(RECEIVER_FILE), &governor, context)? {
            return Err(error(
                "REPLICA_NOT_INITIALIZED",
                "replica generation receiver state is absent",
            ));
        }
        let state = load_handle_at(&root, &governor, context, config, &memory)?.0;
        Ok(Self {
            root,
            governor,
            context,
            config,
            memory,
            state,
        })
    }

    /// Validates one immutable generation control without retaining a second
    /// resident state or reading the same control file twice.
    pub fn verify_immutable_state(
        root: impl AsRef<Path>,
        governor: &DeviceIoGovernor,
        config: LocalReplicationConfig,
        expected: &ReplicationReceiverState,
    ) -> Result<FileIntegrity> {
        let root = root.as_ref();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(root, governor, context)?;
        verify_state_at(root, governor, context, config, expected)
    }

    pub fn state(&self) -> ReceiverStateHandle {
        self.state.clone()
    }

    pub fn backup_file(&self) -> Result<ReplicationBackupFile> {
        let (durable, integrity) = self.load_handle_with_integrity()?;
        if *durable != *self.state {
            return Err(corrupt(
                "durable replica receiver differs from its resident authority",
            ));
        }
        Ok(ReplicationBackupFile::new(
            RECEIVER_FILE,
            self.root.join(RECEIVER_FILE),
            integrity,
        ))
    }

    fn load_handle_with_integrity(&self) -> Result<(ReceiverStateHandle, FileIntegrity)> {
        load_handle_at(
            &self.root,
            &self.governor,
            self.context,
            self.config,
            &self.memory,
        )
    }

    fn publish_initial(&self) -> Result<()> {
        let bytes = self.encode()?;
        let _capacity = self.reserve_capacity()?;
        let temporary = self.root.join(INITIAL_FILE);
        let mut cleanup = PendingFile::new(temporary.clone());
        let mut file = io::create_new_file(&temporary, &self.governor, self.context)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        io::sync_file(&file, &self.governor, self.context)?;
        drop(file);
        if !io::rename_no_replace(
            &temporary,
            &self.root.join(RECEIVER_FILE),
            &self.governor,
            self.context,
        )? {
            return Err(error(
                "REPLICA_RECEIVER_CONFLICT",
                "replica receiver was initialized concurrently",
            ));
        }
        cleanup.installed = true;
        io::sync_directory(&self.root, &self.governor, self.context)
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let envelope = ReceiverEnvelope {
            format_version: RECEIVER_FORMAT_VERSION,
            state: (*self.state).clone(),
            state_digest: self.state.canonical_digest(),
        };
        bounded_json::serialize(&envelope, self.config.max_control_bytes).map_err(|value| {
            error(
                "REPLICA_RECEIVER_WRITE",
                format!("replica receiver serialization failed: {value}"),
            )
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

    fn remove_stale_initial(&self) -> Result<()> {
        let path = self.root.join(INITIAL_FILE);
        if io::path_exists(&path, &self.governor, self.context)? {
            io::remove_file(&path, &self.governor, self.context)?;
            io::sync_directory(&self.root, &self.governor, self.context)?;
        }
        Ok(())
    }
}

fn load_handle_at(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: &SharedMemoryBudget,
) -> Result<(ReceiverStateHandle, FileIntegrity)> {
    let reservation = memory.reserve(config.control_state_memory_upper_bound()?)?;
    let bytes = io::read_bounded(
        &root.join(RECEIVER_FILE),
        config.max_control_bytes,
        "receiver control",
        governor,
        context,
    )?;
    let envelope: ReceiverEnvelope = serde_json::from_slice(&bytes)
        .map_err(|value| corrupt(format!("replica receiver control is invalid: {value}")))?;
    validate_envelope(&envelope)?;
    let integrity = FileIntegrity {
        bytes: bytes.len() as u64,
        digest: Digest::blake3(&bytes),
    };
    Ok((
        ReceiverStateHandle(Arc::new(ResidentReceiverState {
            state: envelope.state,
            _memory: reservation,
        })),
        integrity,
    ))
}

pub(crate) fn verify_state_at(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    expected: &ReplicationReceiverState,
) -> Result<FileIntegrity> {
    let bytes = io::read_bounded(
        &root.join(RECEIVER_FILE),
        config.max_control_bytes,
        "receiver control",
        governor,
        context,
    )?;
    let envelope: ReceiverEnvelope = serde_json::from_slice(&bytes)
        .map_err(|value| corrupt(format!("replica receiver control is invalid: {value}")))?;
    validate_envelope(&envelope)?;
    if &envelope.state != expected {
        return Err(corrupt(
            "replica generation receiver differs from its manifest authority",
        ));
    }
    Ok(FileIntegrity {
        bytes: bytes.len() as u64,
        digest: Digest::blake3(&bytes),
    })
}

fn validate_envelope(envelope: &ReceiverEnvelope) -> Result<()> {
    envelope.state.validate()?;
    if envelope.format_version != RECEIVER_FORMAT_VERSION
        || envelope.state_digest != envelope.state.canonical_digest()
    {
        return Err(corrupt(
            "replica receiver version or canonical digest is invalid",
        ));
    }
    Ok(())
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
