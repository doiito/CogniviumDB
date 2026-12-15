use std::fmt;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::{ControlStorage, EncryptedSourceControl, lock_error};
use crate::error::{corrupt, limit};
use crate::{EncryptedPackageStore, EncryptedReplicationConfig, io};

/// Authenticated low-cardinality dependencies on historical encryption keys.
///
/// Counts include selected local source authority and owned Control snapshots. They do
/// not expose key identifiers, paths, object identities or replication data,
/// and they never authorize an external KMS key transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedReplicationKeyDependencySnapshot {
    pub source_head_historical_objects: u64,
    pub retention_head_historical_objects: u64,
    pub catalog_historical_objects: u64,
    pub package_manifest_historical_objects: u64,
    pub package_payload_historical_objects: u64,
    pub historical_control_snapshot_owners: u64,
    pub historical_catalog_snapshot_owners: u64,
    pub local_retirement_ready: bool,
}

/// Private-authority capture used for optimistic double-checked audits.
/// Authority digests are intentionally inaccessible and omitted from Debug.
#[derive(Clone, PartialEq, Eq)]
pub struct EncryptedReplicationKeyDependencyCapture {
    snapshot: EncryptedReplicationKeyDependencySnapshot,
    source_authority_digest: Option<Digest>,
    retention_authority_digest: Option<Digest>,
    control_snapshot_epoch: u64,
}

impl fmt::Debug for EncryptedReplicationKeyDependencyCapture {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedReplicationKeyDependencyCapture")
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl EncryptedReplicationKeyDependencyCapture {
    pub const fn empty() -> Self {
        Self {
            snapshot: EncryptedReplicationKeyDependencySnapshot::empty(),
            source_authority_digest: None,
            retention_authority_digest: None,
            control_snapshot_epoch: 0,
        }
    }

    pub const fn from_inspected_snapshot(
        snapshot: EncryptedReplicationKeyDependencySnapshot,
    ) -> Self {
        Self {
            snapshot,
            source_authority_digest: None,
            retention_authority_digest: None,
            control_snapshot_epoch: 0,
        }
    }

    pub const fn snapshot(&self) -> EncryptedReplicationKeyDependencySnapshot {
        self.snapshot
    }
}

impl EncryptedReplicationKeyDependencySnapshot {
    pub const fn empty() -> Self {
        Self {
            source_head_historical_objects: 0,
            retention_head_historical_objects: 0,
            catalog_historical_objects: 0,
            package_manifest_historical_objects: 0,
            package_payload_historical_objects: 0,
            historical_control_snapshot_owners: 0,
            historical_catalog_snapshot_owners: 0,
            local_retirement_ready: true,
        }
    }
}

impl EncryptedSourceControl {
    /// Captures the exact resident source authority below the source operation
    /// lock. Package payloads are not opened or decrypted: their independently
    /// authenticated key bindings are already part of each catalog reference.
    pub fn key_dependency_snapshot(&self) -> Result<EncryptedReplicationKeyDependencySnapshot> {
        Ok(self.key_dependency_capture()?.snapshot())
    }

    pub fn key_dependency_capture(&self) -> Result<EncryptedReplicationKeyDependencyCapture> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let (snapshot_owners, catalog_owners, control_snapshot_epoch) =
            self.runtime.lease_dependency_capture()?;

        let active = self.storage.store.active_key_id.as_str();
        require_dependency_object_limit(
            runtime.catalog.entries,
            runtime.retention.is_some(),
            self.storage.store.config,
        )?;
        let mut snapshot = EncryptedReplicationKeyDependencySnapshot {
            source_head_historical_objects: historical(runtime.state.0.key_id.as_str(), active),
            retention_head_historical_objects: runtime
                .retention
                .as_ref()
                .map_or(0, |retention| historical(retention.key_id(), active)),
            historical_control_snapshot_owners: snapshot_owners,
            historical_catalog_snapshot_owners: catalog_owners,
            ..EncryptedReplicationKeyDependencySnapshot::empty()
        };

        let mut current = runtime.catalog.tail.as_deref();
        let mut visited = 0_usize;
        while let Some(record) = current {
            visited = visited
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication dependency count overflows"))?;
            snapshot.catalog_historical_objects = checked_add(
                snapshot.catalog_historical_objects,
                historical(record.descriptor.key_id(), active),
            )?;
            snapshot.package_manifest_historical_objects = checked_add(
                snapshot.package_manifest_historical_objects,
                historical(
                    record.entry.reference().physical_manifest().key_id(),
                    active,
                ),
            )?;
            snapshot.package_payload_historical_objects = checked_add(
                snapshot.package_payload_historical_objects,
                historical(record.entry.reference().payload_key_id(), active),
            )?;
            current = record.previous.as_deref();
        }
        if visited != runtime.catalog.entries {
            return Err(corrupt(
                "encrypted replication dependency catalog differs from resident authority",
            ));
        }
        snapshot.local_retirement_ready = snapshot.source_head_historical_objects == 0
            && snapshot.retention_head_historical_objects == 0
            && snapshot.catalog_historical_objects == 0
            && snapshot.package_manifest_historical_objects == 0
            && snapshot.package_payload_historical_objects == 0;
        snapshot.local_retirement_ready &= snapshot.historical_control_snapshot_owners == 0
            && snapshot.historical_catalog_snapshot_owners == 0;
        Ok(EncryptedReplicationKeyDependencyCapture {
            snapshot,
            source_authority_digest: Some(runtime.state.0.head.body_digest().clone()),
            retention_authority_digest: runtime
                .retention
                .as_ref()
                .map(|retention| retention.head().body_digest().clone()),
            control_snapshot_epoch,
        })
    }

    /// Authenticates the selected source authority below a shared package-root
    /// lock. This path never repairs an interrupted writer or deletes orphaned
    /// objects; either condition must be handled by a writable owner first.
    #[expect(
        clippy::too_many_arguments,
        reason = "trusted read-only identity, key policy and resource capabilities stay explicit"
    )]
    pub fn inspect_key_dependencies(
        root: &Path,
        governor: DeviceIoGovernor,
        config: EncryptedReplicationConfig,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: String,
        allowed_key_ids: Vec<String>,
        hook_trust_snapshot_digest: Option<Digest>,
        memory: SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<EncryptedReplicationKeyDependencySnapshot> {
        if allowed_key_ids.first().map(String::as_str) != Some(active_key_id.as_str()) {
            return Err(corrupt(
                "encrypted replication dependency key policy is not active-first",
            ));
        }
        let deadline = governor.operation_deadline(requested)?;
        let inspection = governor.capture_required_operation()?;
        if !io::private_directory_exists(root, &inspection, IoContext::maintenance(), deadline)? {
            return Ok(EncryptedReplicationKeyDependencySnapshot::empty());
        }
        let hook_trust_snapshot_digest = hook_trust_snapshot_digest.ok_or_else(|| {
            cognivium_common::StableError::new(
                "HOOK_TRUST_SNAPSHOT_REQUIRED",
                "encrypted replication requires an operator Hook trust snapshot",
            )
        })?;
        let store = EncryptedPackageStore::open_existing_read_only(
            root,
            inspection,
            config,
            provider,
            database_id,
            security_domain,
            active_key_id,
            memory,
            deadline,
        )?;
        let storage = ControlStorage::new(store, allowed_key_ids, hook_trust_snapshot_digest)?;
        let (governor, deadline) = storage.read_operation(deadline)?;
        if !storage.source_exists(&governor, deadline)? {
            storage
                .store
                .require_source_root_members(false, &governor, deadline)?;
            return Ok(EncryptedReplicationKeyDependencySnapshot::empty());
        }
        storage.prepare_catalog(false, &governor, deadline)?;
        let (source, catalog) = storage.load_authority(&governor, deadline)?;
        let retention =
            storage.load_retention_read_only(&source.0.head, &catalog, &governor, deadline)?;
        storage
            .store
            .require_source_root_members(true, &governor, deadline)?;
        Self::from_parts(storage, source, catalog, retention)?.key_dependency_snapshot()
    }
}

fn historical(key_id: &str, active_key_id: &str) -> u64 {
    u64::from(key_id != active_key_id)
}

fn checked_add(current: u64, increment: u64) -> Result<u64> {
    current
        .checked_add(increment)
        .ok_or_else(|| limit("encrypted replication dependency count overflows"))
}

fn require_dependency_object_limit(
    catalog_entries: usize,
    has_retention: bool,
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let selected = catalog_entries
        .checked_mul(3)
        .and_then(|value| value.checked_add(1 + usize::from(has_retention)))
        .ok_or_else(|| limit("encrypted replication dependency object count overflows"))?;
    if selected > config.max_dependency_objects {
        return Err(limit(
            "encrypted replication dependency object limit is exhausted",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dependency_object_limit_has_an_exact_boundary() {
        let exact = EncryptedReplicationConfig {
            max_dependency_objects: 11,
            ..EncryptedReplicationConfig::default()
        };
        require_dependency_object_limit(3, true, exact).unwrap();
        assert_eq!(
            require_dependency_object_limit(
                3,
                true,
                EncryptedReplicationConfig {
                    max_dependency_objects: 10,
                    ..exact
                },
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_LIMIT"
        );
    }
}
