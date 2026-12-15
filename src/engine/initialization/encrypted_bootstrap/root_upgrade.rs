//! Short Engine capture, original-account physical completion, memory handoff.
use super::super::root_metadata::map_error;
use super::wal_owner::root_upgrade::RootUpgradeLease;
use super::*;

mod protocol;
pub(super) mod retention;
#[cfg(test)]
mod tests;

pub(in crate::engine) struct CapturedRootUpgrade {
    directory: PathBuf,
    storage: Arc<LocalStorage>,
    governor: DeviceIoGovernor,
    parent: SharedMemoryBudget,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    head: u64,
    deadline: Deadline,
    lease: RootUpgradeLease,
    _memory: MemoryReservation,
}

/// Not Clone. Bytes being visible are insufficient to construct this value.
pub(in crate::engine) struct DurableRootFence {
    capture: CapturedRootUpgrade,
}

impl EncryptedReplayedBootstrap {
    pub(super) fn capture_root_upgrade(&self, requested: Deadline) -> Result<CapturedRootUpgrade> {
        let governor = self
            .backup_governor
            .capture_required_write_operation()
            .map_err(map_error)?;
        let deadline = governor.operation_deadline(requested).map_err(map_error)?;
        let head = ready_head(self)?;
        let memory = self
            .backup_catalog_memory
            .reserve(capture_bytes(self.database_dir.as_os_str().len())?)
            .map_err(map_error)?;
        let lease = self
            .wal
            .capture_root_upgrade(head, &self.backup_catalog_memory, deadline)?;
        Ok(CapturedRootUpgrade {
            directory: self.database_dir.clone(),
            storage: self.storage.clone(),
            governor,
            parent: self.backup_catalog_memory.clone(),
            database_id: self.backup_root.database_id,
            security_domain: self.backup_root.security_domain,
            head,
            deadline,
            lease,
            _memory: memory,
        })
    }
}

impl CapturedRootUpgrade {
    #[cfg(test)]
    pub(super) fn complete_at_for_test(
        self,
        mut observe: impl FnMut(&'static str) -> Result<()>,
    ) -> Result<DurableRootFence> {
        let mut bridge = |point| {
            observe(match point {
                protocol::Point::Checked => "checked",
                protocol::Point::Created => "created",
                protocol::Point::Permissions => "permissions",
                protocol::Point::Written => "written",
                protocol::Point::FileSynced => "file_synced",
                protocol::Point::Renamed => "renamed",
                protocol::Point::DirectorySynced => "directory_synced",
                protocol::Point::Verified => "verified",
            })
        };
        let mut hooks = protocol::Hooks::default();
        hooks.after = Some(&mut bridge);
        self.complete_inner(&mut hooks)
    }

    pub(in crate::engine) fn complete(self) -> Result<DurableRootFence> {
        self.complete_inner(&mut protocol::Hooks::default())
    }

    fn complete_inner(self, hooks: &mut protocol::Hooks<'_>) -> Result<DurableRootFence> {
        let original = self.governor.clone();
        original
            .run_with_inherited_deadline(Some(self.deadline), || {
                Ok(protocol::publish(&self, hooks))
            })
            .map_err(map_error)??;
        self.require_physical_ready()?;
        Ok(DurableRootFence { capture: self })
    }

    fn require_physical_ready(&self) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.governor
            .capture_required_write_operation()
            .map_err(map_error)?;
        self.lease.require_unchanged()?;
        if self
            .storage
            .encrypted_write_ready_head()
            .map_err(storage_error)?
            .0
            != self.head
        {
            return Err(stale());
        }
        Ok(())
    }

    fn require_current(&self, source: &EncryptedReplayedBootstrap) -> Result<()> {
        self.governor
            .for_source_operation(&source.backup_governor)
            .map_err(map_error)?;
        if !self.parent.shares_account(&source.backup_catalog_memory)
            || !Arc::ptr_eq(&self.storage, &source.storage)
            || self.database_id != source.backup_root.database_id
            || self.security_domain != source.backup_root.security_domain
            || ready_head(source)? != self.head
        {
            return Err(stale());
        }
        self.lease
            .require_current(&source.wal, &source.backup_catalog_memory, self.head)?;
        self.require_physical_ready()
    }
}

impl DurableRootFence {
    pub(super) fn original_deadline(&self) -> Deadline {
        self.capture.deadline
    }

    pub(super) fn original_governor(&self) -> DeviceIoGovernor {
        self.capture.governor.clone()
    }

    pub(super) fn require_current(&self, source: &EncryptedReplayedBootstrap) -> Result<()> {
        self.capture.require_current(source)
    }
}

fn ready_head(source: &EncryptedReplayedBootstrap) -> Result<u64> {
    if !source.storage_replay_ready || source.unresolved.is_some() {
        return Err(Error::RecoveryRequired {
            code: "ENCRYPTED_ROOT_UPGRADE_NOT_READY".into(),
            message: "root upgrade requires fully resolved writable replay".into(),
        });
    }
    source.wal.require_readable()?;
    let head = source.state.commit_seq;
    if source.wal.head() != head
        || source
            .storage
            .encrypted_write_ready_head()
            .map_err(storage_error)?
            .0
            != head
    {
        return Err(stale());
    }
    Ok(head)
}

fn capture_bytes(path_bytes: usize) -> Result<usize> {
    // Actual object/path, conservative path-copy capacity, and fixed bounded
    // metadata/stack/error scratch. Never reserve using a length from disk.
    path_bytes
        .checked_add(64)
        .and_then(|n| n.checked_mul(4))
        .and_then(|n| n.checked_add(size_of::<CapturedRootUpgrade>() + 4096))
        .ok_or_else(|| Error::InvalidInput("root upgrade admission overflow".into()))
}

fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_ROOT_UPGRADE_STALE".into(),
        message: "root upgrade differs from its original live owners or head".into(),
    }
}
