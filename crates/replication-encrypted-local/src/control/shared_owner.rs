//! Authenticate repeated constructors before joining the physical-root owner.
use std::sync::{Arc, TryLockError};

use cognivium_common::{Deadline, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_replication_api::ReplicationSeed;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::{ControlStorage, ResidentCatalog, RuntimeOwner, corrupt, lock_error};
use crate::EncryptedReplicationConfig;

/// Fixed-size context, sponsored by the original resident/root-owner envelopes.
/// Clones below retain existing capabilities; they allocate no new accounts.
pub(super) struct OwnerContext {
    fingerprint: [u8; 32],
    config: EncryptedReplicationConfig,
    memory: SharedMemoryBudget,
    provider: Arc<dyn KeyProvider>,
    device: DeviceIoGovernor,
    io: IoContext,
}

impl std::fmt::Debug for OwnerContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSourceOwnerContext")
            .finish_non_exhaustive()
    }
}

impl OwnerContext {
    pub(super) fn new(storage: &ControlStorage) -> Self {
        Self {
            fingerprint: fingerprint(storage),
            config: storage.store.config,
            memory: storage.store.memory.clone(),
            provider: storage.store.provider.clone(),
            device: storage.store.governor.clone(),
            io: storage.store.context,
        }
    }

    fn require(&self, storage: &ControlStorage) -> Result<()> {
        if self.fingerprint != fingerprint(storage)
            || self.config != storage.store.config
            || !self.memory.shares_account(&storage.store.memory)
            || !Arc::ptr_eq(&self.provider, &storage.store.provider)
            || !self.device.shares_domain(&storage.store.governor)
            || self.io != storage.store.context
        {
            return Err(corrupt(
                "encrypted replication shared owner context differs",
            ));
        }
        Ok(())
    }
}

fn fingerprint(storage: &ControlStorage) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.replication.source-owner.v1\0");
    let mut field = |bytes: &[u8]| {
        hash.update(&bytes.len().to_le_bytes());
        hash.update(bytes);
    };
    field(storage.store.root().as_os_str().as_encoded_bytes());
    field(&storage.store.database_id);
    field(&storage.store.security_domain);
    field(storage.store.active_key_id.as_bytes());
    field(&storage.allowed_key_ids.len().to_le_bytes());
    for key in &storage.allowed_key_ids {
        field(key.as_bytes());
    }
    let cognivium_common::Digest { algorithm, value } = &storage.hook_trust_snapshot_digest;
    field(algorithm.as_bytes());
    field(value.as_bytes());
    *hash.finalize().as_bytes()
}

impl ControlStorage {
    pub(super) fn authenticate_existing(
        &self,
        owner: &Arc<RuntimeOwner>,
        seed: Option<&ReplicationSeed>,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        owner.context.require(self)?;
        let _operation = owner.operation.try_lock().map_err(coordinator_lock_error)?;
        owner.lease_capture()?;
        let (cached, catalog, retention) = {
            let runtime = owner.try_lock().map_err(coordinator_lock_error)?;
            runtime.ensure_healthy()?;
            if seed.is_some_and(|seed| seed != &runtime.state.seed) {
                return Err(StableError::new(
                    "REPLICATION_SOURCE_CONFLICT",
                    "encrypted replication source uses another seed",
                ));
            }
            (
                runtime.state.clone(),
                runtime.catalog.clone(),
                runtime.retention.clone(),
            )
        };
        // Constructor serialization never holds the weak slot mutex. Only this
        // original source-operation guard spans KMS/I/O; hot state reads remain
        // available, and a concurrent constructor fails busy without waiting.
        self.prepare_catalog(false, governor, deadline)?;
        let (physical, physical_catalog) = self.load_authority(governor, deadline)?;
        let physical_retention =
            self.load_retention_read_only(&physical.0.head, &physical_catalog, governor, deadline)?;
        self.store
            .require_source_root_members(true, governor, deadline)?;
        let retention_matches = match (&retention, &physical_retention) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.head() == b.head() && a.binding() == b.binding() && a.key_id() == b.key_id()
            }
            _ => false,
        };
        if physical.0.head != cached.0.head
            || physical.0.source.binding != cached.0.source.binding
            || physical.0.key_id != cached.0.key_id
            || !same_catalog(&catalog, &physical_catalog)
            || !retention_matches
        {
            // An authenticated but different authority cannot replace a live
            // coordinator. Preserve its original handles/leases and fence it.
            owner.lock().map_err(lock_error)?.recovery_required = true;
            return Err(corrupt(
                "encrypted replication shared owner authority differs",
            ));
        }
        deadline.check()?;
        Ok(())
    }
}

fn same_catalog(a: &ResidentCatalog, b: &ResidentCatalog) -> bool {
    if a.entries != b.entries || a.historical_records != b.historical_records {
        return false;
    }
    let (mut left, mut right) = (a.tail.as_deref(), b.tail.as_deref());
    while let (Some(a), Some(b)) = (left, right) {
        if a.descriptor != b.descriptor || a.entry != b.entry {
            return false;
        }
        left = a.previous.as_deref();
        right = b.previous.as_deref();
    }
    left.is_none() && right.is_none()
}

fn coordinator_lock_error<T>(error: TryLockError<T>) -> StableError {
    match error {
        TryLockError::WouldBlock => crate::store::source_busy(),
        TryLockError::Poisoned(error) => lock_error(error),
    }
}
