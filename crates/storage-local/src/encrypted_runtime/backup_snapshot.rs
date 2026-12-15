//! Same-owner, bounded live Storage capture and detached authentication.
mod durable;
mod inventory;
pub use inventory::{
    EncryptedStorageBackupFile, EncryptedStorageBackupFiles, EncryptedStorageBackupName,
};

use super::*;
use crate::encrypted_manifest::files::{
    ResidentControlVersion,
    control_reader::{AuthenticatedHead, ControlReader, VerifiedControlModel},
};
use crate::read_view::FileReadView;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_resource_governor::DeviceIoGovernor;

struct Resources {
    config: crate::LocalStorageConfig,
    root: OwnedRoot,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
    governor: DeviceIoGovernor,
}

impl EncryptedStorageBackupSnapshot {
    pub fn source_io(&self) -> &DeviceIoGovernor {
        &self.resources.governor
    }
}

/// Original live Storage at S. Keep the original database/root lock and key
/// policy alive for this capability's entire lifetime; it confers no writes.
pub struct EncryptedStorageBackupSnapshot {
    control: Arc<ResidentControlVersion>,
    view: Arc<FileReadView>,
    resources: Resources,
    logical_head: CommitSeq,
    durable_head: CommitSeq,
    generation: u64,
    _owner: MemoryReservation,
}

pub struct AuthenticatedEncryptedStorageBackupSnapshot {
    head: AuthenticatedHead,
    model: VerifiedControlModel,
    source: EncryptedStorageBackupSnapshot,
}

impl fmt::Debug for EncryptedStorageBackupSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedStorageBackupSnapshot")
            .field("generation", &self.generation)
            .field("durable_head", &self.durable_head)
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for AuthenticatedEncryptedStorageBackupSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticatedEncryptedStorageBackupSnapshot")
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

impl LocalStorage {
    /// Capture only physical readonly inputs. During private bootstrap this is
    /// allowed before WAL verification; it does not open the recovery/write
    /// gate. Callers must prove semantic S against complete authenticated history.
    pub fn capture_encrypted_backup_snapshot(&self) -> Result<EncryptedStorageBackupSnapshot> {
        if !self.encrypted {
            return Err(StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "Storage snapshot requires encrypted Storage",
            ));
        }
        self.require_writable_mode()?;
        self.ensure_write_healthy()?;
        let governor = match self.device_io.capture_required_operation() {
            Ok(governor) => governor,
            Err(error) if error.code == "IO_OPERATION_REQUIRED" => {
                self.device_io.capture_write_operation()?
            }
            Err(error) => return Err(error),
        };
        governor.operation_deadline(Deadline::unbounded())?;
        // Match existing publication lock order; never wait for provider work.
        let runtime = self.lock_encrypted_runtime()?;
        let state = self.state.try_read().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => crate::transaction::maintenance_busy(),
            std::sync::TryLockError::Poisoned(_) => {
                StableError::new("LOCK_POISONED", "Storage snapshot State lock poisoned")
            }
        })?;
        let detached = runtime.owner.as_ref().ok_or_else(incomplete)?;
        runtime.physical_metrics.key_owners.snapshot()?;
        let fee = capture_bytes(&runtime.root)?;
        let owner = runtime.memory.reserve(fee).map_err(|_| memory_error())?;
        let (control, view, generation, durable_head) = detached.capture_backup_members()?;
        if !Arc::ptr_eq(&view, &state.file_view)
            || generation != runtime.manifest.generation
            || durable_head != view.manifest.durable_delta_watermark
            || durable_head > state.head
        {
            return Err(corrupt("Storage snapshot publication and State differ"));
        }
        let root = try_clone_root(&runtime.root)?;
        let resources = Resources {
            config: self.config.clone(),
            root,
            provider: runtime.provider.clone(),
            memory: runtime.memory.clone(),
            governor,
        };
        resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        Ok(EncryptedStorageBackupSnapshot {
            control,
            view,
            resources,
            logical_head: state.head,
            durable_head,
            generation,
            _owner: owner,
        })
    }
}

impl EncryptedStorageBackupSnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn durable_head(&self) -> CommitSeq {
        self.durable_head
    }
    pub fn logical_head(&self) -> CommitSeq {
        self.logical_head
    }

    pub fn authenticate(self) -> Result<AuthenticatedEncryptedStorageBackupSnapshot> {
        self.resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        let mut keys = [""; 1 + crate::encrypted_manifest::root::MAX_HISTORICAL_KEY_IDS];
        let n = self.resources.root.historical_key_ids.len();
        keys[0] = &self.resources.root.active_key_id;
        for (slot, key) in keys[1..]
            .iter_mut()
            .zip(&self.resources.root.historical_key_ids)
        {
            *slot = key;
        }
        let root = TrustedEncryptedRoot {
            database_id: self.resources.root.database_id,
            security_domain: self.resources.root.security_domain,
            active_key_id: keys[0],
            historical_key_ids: &keys[1..n + 1],
        };
        root.validate()?;
        let reader = ControlReader {
            config: &self.resources.config,
            governor: &self.resources.governor,
            memory: &self.resources.memory,
            provider: self.resources.provider.as_ref(),
            root,
            allowed_keys: &keys[..n + 1],
        };
        let (head, model) = self.control.authenticate_with(&reader)?;
        if head.head.generation != self.generation
            || head.head.durable_head != self.durable_head.0
            || model.manifest.generation != self.generation
            || model.manifest.logical != self.view.manifest
        {
            return Err(corrupt(
                "Storage captured model differs from original file view",
            ));
        }
        let count = model
            .manifest
            .physical
            .len()
            .checked_add(2)
            .ok_or_else(memory_error)?;
        if count > self.resources.config.max_directory_entries {
            return Err(memory_error());
        }
        for (index, physical) in model.manifest.physical.iter().enumerate() {
            let input = physical_input(&self.view, index).ok_or_else(unsupported)?;
            if input.bytes != physical.physical_bytes {
                return Err(corrupt("Storage original physical input length differs"));
            }
        }
        self.resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        Ok(AuthenticatedEncryptedStorageBackupSnapshot {
            head,
            model,
            source: self,
        })
    }
}

impl AuthenticatedEncryptedStorageBackupSnapshot {
    pub fn generation(&self) -> u64 {
        self.source.generation
    }
    pub fn durable_head(&self) -> CommitSeq {
        self.source.durable_head
    }
    pub fn logical_head(&self) -> CommitSeq {
        self.source.logical_head
    }
    pub fn source_io(&self) -> &DeviceIoGovernor {
        &self.source.resources.governor
    }
    pub fn files(&self) -> EncryptedStorageBackupFiles<'_> {
        EncryptedStorageBackupFiles {
            snapshot: self,
            position: 0,
        }
    }
}

fn physical_input(
    view: &FileReadView,
    index: usize,
) -> Option<cognivium_storage_columnar::PhysicalBackupInput<'_>> {
    if let Some(base) = view.bases.get(index) {
        base.physical_backup_input()
    } else {
        view.runs
            .get(index.checked_sub(view.bases.len())?)?
            .physical_backup_input()
    }
}

fn capture_bytes(root: &OwnedRoot) -> Result<usize> {
    let mut bytes = size_of::<AuthenticatedEncryptedStorageBackupSnapshot>()
        .checked_add(
            root.historical_key_ids
                .len()
                .checked_mul(size_of::<String>())
                .ok_or_else(memory_error)?,
        )
        .and_then(|n| {
            n.checked_add((root.historical_key_ids.len() + 2).checked_mul(size_of::<[usize; 8]>())?)
        })
        .and_then(|n| n.checked_add(root.active_key_id.len()))
        .ok_or_else(memory_error)?;
    for key in &root.historical_key_ids {
        bytes = bytes.checked_add(key.len()).ok_or_else(memory_error)?;
    }
    Ok(bytes)
}

fn try_clone_root(root: &OwnedRoot) -> Result<OwnedRoot> {
    fn string(value: &str) -> Result<String> {
        let mut out = String::new();
        out.try_reserve_exact(value.len())
            .map_err(|_| memory_error())?;
        out.push_str(value);
        Ok(out)
    }
    let mut historical_key_ids = Vec::new();
    historical_key_ids
        .try_reserve_exact(root.historical_key_ids.len())
        .map_err(|_| memory_error())?;
    for key in &root.historical_key_ids {
        historical_key_ids.push(string(key)?);
    }
    Ok(OwnedRoot {
        database_id: root.database_id,
        security_domain: root.security_domain,
        active_key_id: string(&root.active_key_id)?,
        historical_key_ids,
    })
}

fn memory_error() -> StableError {
    StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "Storage snapshot exceeds its original memory budget".into(),
        retryable: true,
    }
}
fn unsupported() -> StableError {
    StableError::new(
        "STORAGE_BACKUP_INPUT_UNAVAILABLE",
        "original Storage source has no complete readonly physical input",
    )
}
