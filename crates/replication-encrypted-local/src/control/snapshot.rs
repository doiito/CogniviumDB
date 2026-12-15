//! Provider-free fixed-Control ownership and lock-independent last-drop audit.
use std::ops::Deref;
use std::sync::{Arc, Mutex, TryLockError};

use cognivium_common::{Deadline, MemoryReservation, Result, StableError};
use cognivium_envelope_crypto::{KeyProvider, MAX_KEY_ID_BYTES};
use cognivium_replication_api::{ReplicationRetentionState, ReplicationSourceState};
use cognivium_resource_governor::{DeviceIoGovernor, stream_io::GovernedReader};

use super::{
    CONTROL_MEMORY_ENVELOPE_BYTES, ControlRuntime, EncryptedRetentionStateHandle,
    EncryptedSourceControl, EncryptedSourceStateHandle, MAX_ALLOWED_KEY_IDS, ResidentSourceHead,
    allocation, corrupt, lock_error,
};
use crate::EncryptedReplicationConfig;
use crate::control_model::{
    EncryptedRetentionHead, EncryptedSourceHead, FixedControlRole, fixed_control_identity,
};
use crate::framed_object::open_fixed_object;

mod ranges;
pub(super) use ranges::CatalogRangeToken;

#[derive(Debug, Default)]
struct LeaseState {
    total: u64,
    historical: u64,
    epoch: u64,
    invalid: bool,
    ranges: ranges::CatalogRanges,
}

#[derive(Debug)]
pub(crate) struct RuntimeOwner {
    pub(super) operation: Mutex<()>,
    state: Mutex<ControlRuntime>,
    leases: Mutex<LeaseState>,
    pub(super) context: super::shared_owner::OwnerContext,
}

// The existing resident envelope sponsors the fixed coordinator and its two
// Arc headers as well as the fixed head. Dynamic models retain their original
// separate maximum-control-byte charge. No second account/allocation is added.
const _: () = assert!(
    size_of::<RuntimeOwner>() + size_of::<ResidentSourceHead>() + 4 * size_of::<usize>()
        < CONTROL_MEMORY_ENVELOPE_BYTES
);

impl RuntimeOwner {
    pub(super) fn new(state: ControlRuntime, context: super::shared_owner::OwnerContext) -> Self {
        Self {
            operation: Mutex::new(()),
            state: Mutex::new(state),
            leases: Mutex::new(LeaseState::default()),
            context,
        }
    }

    pub(super) fn lease_capture(&self) -> Result<(u64, u64)> {
        let (control, _, epoch) = self.lease_dependency_capture()?;
        Ok((control, epoch))
    }
}

impl Deref for RuntimeOwner {
    type Target = Mutex<ControlRuntime>;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

struct SnapshotOwner {
    owner: Arc<RuntimeOwner>,
    source: Option<EncryptedSourceStateHandle>,
    retention: Option<EncryptedRetentionStateHandle>,
    _root: Arc<crate::store::PackageRootOwner>,
    provider: Arc<dyn KeyProvider>,
    device: DeviceIoGovernor,
    config: EncryptedReplicationConfig,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    hook_digest: cognivium_common::Digest,
    allowed: Vec<String>,
    historical: bool,
    registered: bool,
    _reservation: MemoryReservation,
}

/// Owned versions of the two fixed source Control objects. Capture performs
/// no provider or physical I/O, and clones share one prepaid lease. This is
/// not a catalog/package inventory or a complete backup snapshot.
#[derive(Clone)]
pub struct EncryptedSourceControlSnapshot(Arc<SnapshotOwner>);

impl std::fmt::Debug for EncryptedSourceControlSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSourceControlSnapshot")
            .field("has_retention", &self.0.retention.is_some())
            .finish_non_exhaustive()
    }
}

fn untrusted() -> StableError {
    StableError::new(
        "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED",
        "encrypted Control snapshot ownership is unavailable",
    )
}

fn busy<T>(error: TryLockError<T>) -> StableError {
    match error {
        TryLockError::WouldBlock => StableError {
            code: "REPLICATION_SOURCE_SNAPSHOT_BUSY".into(),
            message: "encrypted Control snapshot source is busy".into(),
            retryable: true,
        },
        TryLockError::Poisoned(error) => lock_error(error),
    }
}

impl EncryptedSourceControl {
    pub fn capture_control_snapshot(
        &self,
        requested: Deadline,
    ) -> Result<EncryptedSourceControlSnapshot> {
        requested.check()?;
        let bytes = snapshot_memory_bytes(self.storage.allowed_key_ids.len())?;
        let reservation = self.storage.store.memory.reserve(bytes)?;
        let _operation = self.runtime.operation.try_lock().map_err(busy)?;
        let runtime = self.runtime.try_lock().map_err(busy)?;
        let captured = self.capture_control_snapshot_locked(&runtime, reservation, requested)?;
        drop(runtime);
        drop(_operation);
        requested.check()?;
        Ok(captured)
    }

    pub(super) fn capture_control_snapshot_locked(
        &self,
        runtime: &ControlRuntime,
        reservation: MemoryReservation,
        requested: Deadline,
    ) -> Result<EncryptedSourceControlSnapshot> {
        runtime.ensure_healthy()?;
        requested.check()?;
        let historical = runtime.state.0.key_id != self.storage.store.active_key_id
            || runtime
                .retention
                .as_ref()
                .is_some_and(|head| head.key_id() != self.storage.store.active_key_id);
        let mut captured = Arc::new(SnapshotOwner {
            owner: self.runtime.clone(),
            source: Some(runtime.state.clone()),
            retention: runtime.retention.clone(),
            _root: self.storage.store.root_owner(),
            provider: self.storage.store.provider.clone(),
            device: self.storage.store.governor.clone(),
            config: self.storage.store.config,
            database_id: self.storage.store.database_id,
            security_domain: self.storage.store.security_domain,
            hook_digest: self.storage.hook_trust_snapshot_digest.clone(),
            allowed: self.storage.allowed_key_ids.clone(),
            historical,
            registered: false,
            _reservation: reservation,
        });
        let mut leases = self.runtime.leases.lock().map_err(lock_error)?;
        if leases.invalid {
            return Err(untrusted());
        }
        let Some(((total, count), epoch)) = leases
            .total
            .checked_add(1)
            .zip(leases.historical.checked_add(u64::from(historical)))
            .zip(leases.epoch.checked_add(1))
        else {
            leases.invalid = true;
            return Err(untrusted());
        };
        leases.total = total;
        leases.historical = count;
        leases.epoch = epoch;
        Arc::get_mut(&mut captured)
            .expect("private pending Control snapshot")
            .registered = true;
        drop(leases);
        // No callbacks, provider or physical work is invoked while any guard
        // is held. Expiration refunds the same admission and lease on return.
        Ok(EncryptedSourceControlSnapshot(captured))
    }
}

pub(super) fn snapshot_memory_bytes(keys: usize) -> Result<usize> {
    if keys == 0 || keys > MAX_ALLOWED_KEY_IDS {
        return Err(untrusted());
    }
    keys.checked_mul(size_of::<String>() + 2 * MAX_KEY_ID_BYTES)
        .and_then(|n| n.checked_add(size_of::<SnapshotOwner>() + 1024))
        .ok_or_else(|| allocation("encrypted Control snapshot metadata size overflows"))
}

impl EncryptedSourceControlSnapshot {
    pub(super) fn source_handle(&self) -> &EncryptedSourceStateHandle {
        self.0.source.as_ref().expect("live Control snapshot")
    }

    pub(super) fn retention_handle(&self) -> Option<&EncryptedRetentionStateHandle> {
        self.0.retention.as_ref()
    }

    pub fn state(&self) -> &ReplicationSourceState {
        self.0
            .source
            .as_ref()
            .expect("live Control snapshot")
            .deref()
    }

    pub fn retention_state(&self) -> Option<&ReplicationRetentionState> {
        self.0.retention.as_deref()
    }

    /// Bind an input to its independent live parent before composing a backup.
    pub fn require_owner(&self, owner: &EncryptedSourceControl) -> Result<()> {
        if !Arc::ptr_eq(&self.0.owner, &owner.runtime) {
            return Err(untrusted());
        }
        self.0.owner.lease_capture()?;
        Ok(())
    }

    /// Authenticate the original inodes outside the source operation/runtime
    /// locks, charging the caller's existing verification memory and cumulative
    /// device operation. Owner metadata stays charged to its original parent;
    /// verification buffers need not occupy the producer's Control child.
    /// No fallback to the current namespace is permitted.
    pub fn verify_with_resources(
        &self,
        operation_io: &DeviceIoGovernor,
        memory: &cognivium_common::SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<()> {
        let owner = &self.0;
        owner.owner.lease_capture()?;
        if !owner.device.shares_domain(operation_io) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "encrypted Control snapshot I/O belongs to another device",
            ));
        }
        let deadline = operation_io.operation_deadline(requested)?;
        let governor = operation_io.capture_required_operation()?;
        // The reader pays plaintext/frames, not a second decoded model and
        // its canonical validation workspace. Reuse the established model
        // envelope, paid from the caller's same scratch parent before I/O.
        let _model_memory = memory.reserve(super::resident_memory_bytes(
            owner.config.max_control_bytes,
        )?)?;
        let mut slots = [""; MAX_ALLOWED_KEY_IDS];
        for (slot, key) in slots.iter_mut().zip(&owner.allowed) {
            *slot = key;
        }
        let allowed = &slots[..owner.allowed.len()];
        let source = &owner.source.as_ref().expect("live Control snapshot").0;
        let opened = open_fixed_object(
            GovernedReader::with_deadline(
                source.source.cursor(),
                governor.clone(),
                cognivium_resource_governor::IoContext::maintenance(),
                deadline,
            ),
            owner.provider.as_ref(),
            allowed,
            owner.config.max_allowed_key_ids,
            fixed_control_identity(
                owner.database_id,
                owner.security_domain,
                FixedControlRole::SourceHead,
            )?,
            owner.config.max_control_bytes,
            memory,
        )?;
        let head = EncryptedSourceHead::decode_canonical(
            opened.plaintext(),
            owner.database_id,
            owner.security_domain,
            &owner.hook_digest,
            allowed,
            owner.config,
        )?;
        if head != source.head
            || opened.binding() != source.source.binding
            || opened.key_id() != source.key_id
        {
            return Err(corrupt(
                "encrypted Control snapshot source differs from captured authority",
            ));
        }
        drop(head);
        drop(opened);
        if let Some(retention) = &owner.retention {
            let opened = open_fixed_object(
                GovernedReader::with_deadline(
                    retention.physical_source().cursor(),
                    governor,
                    cognivium_resource_governor::IoContext::maintenance(),
                    deadline,
                ),
                owner.provider.as_ref(),
                allowed,
                owner.config.max_allowed_key_ids,
                fixed_control_identity(
                    owner.database_id,
                    owner.security_domain,
                    FixedControlRole::RetentionHead,
                )?,
                owner.config.max_control_bytes,
                memory,
            )?;
            let head = EncryptedRetentionHead::decode_canonical_unbound(
                opened.plaintext(),
                owner.database_id,
                owner.security_domain,
                owner.config,
            )?;
            if &head != retention.head()
                || opened.binding() != retention.binding()
                || opened.key_id() != retention.key_id()
            {
                return Err(corrupt(
                    "encrypted Control snapshot retention differs from captured authority",
                ));
            }
        }
        operation_io.operation_deadline(deadline)?;
        Ok(())
    }
}

impl Drop for SnapshotOwner {
    fn drop(&mut self) {
        if !self.registered {
            return;
        }
        let Ok(mut leases) = self.owner.leases.lock() else {
            return;
        };
        // Release the original read capabilities before the last-drop fact
        // becomes visible. These fields own no user callbacks or runtime lock.
        drop(self.source.take());
        drop(self.retention.take());
        let next = leases
            .total
            .checked_sub(1)
            .zip(leases.historical.checked_sub(u64::from(self.historical)))
            .zip(leases.epoch.checked_add(1));
        match next {
            Some(((total, historical), epoch)) => {
                leases.total = total;
                leases.historical = historical;
                leases.epoch = epoch;
            }
            None => leases.invalid = true,
        }
    }
}

#[cfg(test)]
mod tests;
