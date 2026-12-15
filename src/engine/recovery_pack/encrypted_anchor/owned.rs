//! Prepaid Root ownership of original pack inputs; no KMS or I/O under locks.
use std::sync::{Arc, Mutex, MutexGuard};

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;
use cognivium_recovery_pack_local::{EncryptedPackPhysicalSource, PackInspection};

use super::*;

// Canonical PACK names need 32/36 bytes; Digest is blake3/64 hex bytes.
// Include String growth slack and Arc/allocation bookkeeping before allocation.
const STRING_CAPACITY: usize = 2 * (64 + 64 + MAX_KEY_ID_BYTES + 16 + 64);
const ARC_OVERHEAD: usize = 2 * size_of::<usize>() + size_of::<[usize; 8]>();

#[derive(Default)]
struct KeyState {
    owners: usize,
    epoch: u64,
    invalid: bool,
}

struct Registry {
    state: Mutex<KeyState>,
    account: SharedMemoryBudget,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key: [u8; 32],
    _memory: MemoryReservation,
}

pub(in crate::engine) struct PackOwners {
    current: Mutex<Option<Arc<PackVersion>>>,
    registry: Arc<Registry>,
}

pub(in crate::engine) struct PackOwnerAdmission {
    registry: Arc<Registry>,
    memory: MemoryReservation,
}

pub(in crate::engine) struct PackVersion {
    descriptor: EncryptedPackDescriptor,
    source: EncryptedPackPhysicalSource,
    anchor_binding: [u8; 32],
    registry: Arc<Registry>,
    historical: bool,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for PackVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PackVersion").finish_non_exhaustive()
    }
}

fn invalid() -> Error {
    Error::RecoveryRequired {
        code: "RECOVERY_PACK_OWNERS_UNTRUSTED".into(),
        message: "recovery pack version ownership is unavailable or differs from its parent".into(),
    }
}

fn reserve(account: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    account.reserve(bytes).map_err(|_| Error::Backpressure {
        code: "RECOVERY_PACK_OWNER_MEMORY".into(),
        message: "recovery pack owner exceeds its original catalog memory budget".into(),
    })
}

fn binding(anchor: &WalRetentionAnchor, epoch: u64) -> Result<[u8; 32]> {
    let mut sink = DigestWriter::default();
    // Streaming all fields of the authenticated parent also binds future fields.
    serde_json::to_writer(&mut sink, &(epoch, anchor))?;
    Ok(sink.finish().0)
}

impl PackOwners {
    pub(in crate::engine) fn new(
        account: &SharedMemoryBudget,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key: &str,
    ) -> Result<Self> {
        let memory = reserve(
            account,
            size_of::<Registry>() + size_of::<Self>() + ARC_OVERHEAD,
        )?;
        Ok(Self {
            current: Mutex::new(None),
            registry: Arc::new(Registry {
                state: Mutex::new(KeyState::default()),
                account: account.clone(),
                database_id,
                security_domain,
                active_key: *blake3::hash(active_key.as_bytes()).as_bytes(),
                _memory: memory,
            }),
        })
    }

    pub(in crate::engine) fn admit(&self) -> Result<PackOwnerAdmission> {
        self.key_snapshot()?;
        let memory = reserve(
            &self.registry.account,
            size_of::<PackVersion>() + ARC_OVERHEAD + STRING_CAPACITY,
        )?;
        Ok(PackOwnerAdmission {
            registry: self.registry.clone(),
            memory,
        })
    }

    pub(in crate::engine) fn current(
        &self,
        anchor: Option<&WalRetentionAnchor>,
        epoch: Option<u64>,
    ) -> Result<Option<Arc<PackVersion>>> {
        self.key_snapshot()?;
        let current = self.current.lock().map_err(|_| invalid())?.clone();
        match (&current, anchor, epoch) {
            (None, None, None) => Ok(None),
            (Some(version), Some(anchor), Some(epoch)) => {
                version.require_binding(anchor, epoch)?;
                Ok(current)
            }
            _ => Err(invalid()),
        }
    }

    pub(in crate::engine) fn prepare_install<'a>(
        &'a self,
        version: &Arc<PackVersion>,
        anchor: &WalRetentionAnchor,
        epoch: u64,
    ) -> Result<MutexGuard<'a, Option<Arc<PackVersion>>>> {
        self.key_snapshot()?;
        if !Arc::ptr_eq(&self.registry, &version.registry) {
            return Err(invalid());
        }
        version.require_binding(anchor, epoch)?;
        self.current.lock().map_err(|_| invalid())
    }

    pub(in crate::engine) fn key_snapshot(&self) -> Result<(usize, u64)> {
        let state = self.registry.state.lock().map_err(|_| invalid())?;
        if state.invalid {
            return Err(invalid());
        }
        Ok((state.owners, state.epoch))
    }
}

impl PackOwnerAdmission {
    /// Both callers supply the independent WAL parent and the descriptor/source
    /// pair from the same complete authenticated visit or sealed candidate proof.
    pub(in crate::engine) fn finish(
        self,
        source: EncryptedPackPhysicalSource,
        descriptor: EncryptedPackDescriptor,
        anchor: &WalRetentionAnchor,
        epoch: u64,
    ) -> Result<Arc<PackVersion>> {
        let capacity = descriptor
            .file_name
            .capacity()
            .checked_add(descriptor.logical.file_name.capacity())
            .and_then(|n| n.checked_add(descriptor.key_id.capacity()))
            .and_then(|n| n.checked_add(descriptor.logical.digest.algorithm.capacity()))
            .and_then(|n| n.checked_add(descriptor.logical.digest.value.capacity()))
            .ok_or_else(invalid)?;
        if capacity > STRING_CAPACITY
            || descriptor.database_id != self.registry.database_id
            || descriptor.security_domain != self.registry.security_domain
            || descriptor.generation != epoch
            || descriptor.physical_digest != source.physical_digest()
            || descriptor.physical_bytes != source.physical_bytes()
        {
            return Err(invalid());
        }
        source
            .require_descriptor_binding(&descriptor)
            .map_err(provider_error)?;
        let anchor_binding = binding(anchor, epoch)?;
        let historical =
            *blake3::hash(descriptor.key_id.as_bytes()).as_bytes() != self.registry.active_key;
        // Allocate before registering; failure/unwind cannot leak a key count.
        let mut version = Arc::new(PackVersion {
            descriptor,
            source,
            anchor_binding,
            registry: self.registry,
            historical: false,
            _memory: self.memory,
        });
        if historical {
            let mut state = version.registry.state.lock().map_err(|_| invalid())?;
            if state.invalid {
                return Err(invalid());
            }
            let owners = state.owners.checked_add(1).ok_or_else(invalid)?;
            let epoch = state.epoch.checked_add(1).ok_or_else(invalid)?;
            state.owners = owners;
            state.epoch = epoch;
            drop(state);
            Arc::get_mut(&mut version)
                .expect("private pack version")
                .historical = true;
        }
        Ok(version)
    }
}

#[cfg(test)]
#[path = "owned/tests.rs"]
mod tests;

impl PackVersion {
    pub(in crate::engine) fn descriptor(&self) -> &EncryptedPackDescriptor {
        &self.descriptor
    }
    pub(in crate::engine) fn source(&self) -> &EncryptedPackPhysicalSource {
        &self.source
    }
    pub(in crate::engine) fn require_binding(
        &self,
        anchor: &WalRetentionAnchor,
        epoch: u64,
    ) -> Result<()> {
        if epoch != self.descriptor.generation || binding(anchor, epoch)? != self.anchor_binding {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Drop for PackVersion {
    fn drop(&mut self) {
        if !self.historical {
            return;
        }
        let Ok(mut state) = self.registry.state.lock() else {
            return;
        };
        match (state.owners.checked_sub(1), state.epoch.checked_add(1)) {
            (Some(owners), Some(epoch)) => {
                state.owners = owners;
                state.epoch = epoch;
            }
            _ => state.invalid = true,
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine) enum PackHistory<'a> {
    Startup(&'a PackOwners),
    Current(&'a PackOwners),
}

impl PackHistory<'_> {
    pub(in crate::engine) fn visit(
        self,
        anchor: &WalRetentionAnchor,
        database_dir: &Path,
        config: &RecoveryPackConfig,
        resources: RecoveryPackResources<'_>,
        read: EncryptedPackReadContext<'_>,
        visitor: impl FnMut(u64, &[u8]) -> cognivium_common::Result<()>,
    ) -> Result<PackInspection> {
        resources.check_deadline().map_err(provider_error)?;
        let (Self::Startup(owners) | Self::Current(owners)) = self;
        let current = owners.current.lock().map_err(|_| invalid())?.clone();
        if let Some(version) = current {
            owners.key_snapshot()?;
            version.require_binding(anchor, read.expected.generation)?;
            return version
                .source
                .visit_with_resources(&version.descriptor, config, resources, read, visitor)
                .map_err(provider_error);
        }
        if matches!(self, Self::Current(_)) {
            return Err(invalid());
        }
        // Admission precedes descriptor deserialization, namespace and provider.
        let pending = owners.admit()?;
        let descriptor = descriptor_from_anchor(anchor, config, read.expected)?;
        let (source, inspection) =
            cognivium_recovery_pack_local::open_encrypted_source_and_visit_with_resources(
                &directory(database_dir),
                &descriptor,
                config,
                resources,
                read,
                visitor,
            )
            .map_err(provider_error)?;
        let version = pending.finish(source, descriptor, anchor, read.expected.generation)?;
        resources.check_deadline().map_err(provider_error)?;
        let mut current = owners.prepare_install(&version, anchor, read.expected.generation)?;
        if current.is_some() {
            return Err(invalid());
        }
        *current = Some(version);
        Ok(inspection)
    }
}
