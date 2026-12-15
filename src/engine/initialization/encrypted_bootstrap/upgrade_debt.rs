//! Only a real original exclusive root and authenticated None history may
//! retire a known upgrade prefix. A filename or observed head is not proof.
use super::super::{
    database_lock_owner::ExclusiveRootDirectoryRef,
    root_metadata::{RootMetadataIo, TEMPORARY, identity, incompatible, map_error},
};
use super::*;
use cognivium_common::database_format::{ENCRYPTED_ROOT_V3, EncryptedRootFormat};
use std::fs::{File, Metadata};

#[cfg(test)]
pub(super) fn repair_at_for_test(
    config: &DatabaseConfig,
    resources: &EncryptedBootstrapResources,
    parent: &SharedMemoryBudget,
    head: u64,
    observe: impl Fn(&'static str) -> Result<()> + Sync,
) -> Result<()> {
    let root = DatabaseLock::acquire(
        &config.data_dir,
        &resources.governor,
        IoContext::commit_recovery(),
    )?;
    let bridge = |point| {
        observe(match point {
            RepairPoint::Authenticated => "authenticated",
            RepairPoint::Checked => "checked",
            RepairPoint::Deleted => "deleted",
            RepairPoint::DirectorySynced => "directory_synced",
            RepairPoint::Verified => "verified",
        })
    };
    let mut pending = inspect(&root, &config.data_dir, resources)?.ok_or_else(incompatible)?;
    pending.hook = Some(&bridge);
    if head == 0 {
        pending.repair_zero(resources).map(|_| ())
    } else {
        let memory = MemoryConsolidationMemory::new_replay(parent.clone());
        let replay = super::tests::replay_resources(config, parent, &memory);
        pending
            .repair_nonempty(config, resources, &replay, head)
            .map(|_| ())
    }
}
#[cfg(test)]
mod tests;

pub(super) struct PendingUpgrade<'a> {
    root: ExclusiveRootDirectoryRef<'a>,
    path: &'a Path,
    governor: DeviceIoGovernor,
    deadline: Deadline,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    marker: Metadata,
    marker_bytes: [u8; 50],
    temporary: File,
    temporary_metadata: Metadata,
    prefix: [u8; 50],
    prefix_len: usize,
    #[cfg(test)]
    hook: Option<&'a (dyn Fn(RepairPoint) -> Result<()> + Sync)>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RepairPoint {
    Authenticated,
    Checked,
    Deleted,
    DirectorySynced,
    Verified,
}

/// Produced only after actual history authentication and the directory barrier.
pub(super) struct AuthenticatedRemoval<'a> {
    pub(super) head: u64,
    _root: ExclusiveRootDirectoryRef<'a>,
}

pub(super) fn inspect<'a>(
    lock: &'a DatabaseLock,
    path: &'a Path,
    resources: &'a EncryptedBootstrapResources,
) -> Result<Option<PendingUpgrade<'a>>> {
    let root = lock.borrow_exclusive_directory()?;
    let governor = resources
        .governor
        .capture_write_operation()
        .map_err(map_error)?;
    let deadline = governor
        .operation_deadline(Deadline::unbounded())
        .map_err(map_error)?;
    let io = RootMetadataIo::new(root.directory(), path, &governor, deadline);
    if io.optional(TEMPORARY)?.is_none() {
        return Ok(None);
    }
    io.require_directory()?;
    io.require_database_id(resources.root.database_id)?;
    let (_, marker, marker_bytes) = io.read_fixed::<50>("FORMAT")?;
    EncryptedRootFormat::decode(&marker_bytes).map_err(|e| Error::IncompatibleFormat(e.message))?;
    let (temporary, temporary_metadata, prefix, prefix_len) = io.read_prefix::<50>(TEMPORARY)?;
    if !ENCRYPTED_ROOT_V3.starts_with(&prefix[..prefix_len]) {
        return Err(incompatible());
    }
    Ok(Some(PendingUpgrade {
        root,
        path,
        governor,
        deadline,
        database_id: resources.root.database_id,
        security_domain: resources.root.security_domain,
        marker,
        marker_bytes,
        temporary,
        temporary_metadata,
        prefix,
        prefix_len,
        #[cfg(test)]
        hook: None,
    }))
}

impl<'a> PendingUpgrade<'a> {
    fn io(&self) -> RootMetadataIo<'_> {
        RootMetadataIo::new(
            self.root.directory(),
            self.path,
            &self.governor,
            self.deadline,
        )
    }

    fn require_resources(&self, resources: &EncryptedBootstrapResources) -> Result<()> {
        if resources.root.database_id != self.database_id
            || resources.root.security_domain != self.security_domain
        {
            return Err(incompatible());
        }
        self.governor
            .for_source_operation(&resources.governor)
            .map_err(map_error)?;
        self.io().require_directory()
    }

    pub(super) fn repair_zero(
        self,
        resources: &EncryptedBootstrapResources,
    ) -> Result<AuthenticatedRemoval<'a>> {
        self.require_resources(resources)?;
        self.governor
            .run_with_inherited_deadline(Some(self.deadline), || {
                Ok(self.repair_zero_inner(resources))
            })
            .map_err(map_error)??;
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(AuthenticatedRemoval {
            head: 0,
            _root: self.root,
        })
    }

    fn repair_zero_inner(&self, resources: &EncryptedBootstrapResources) -> Result<()> {
        let wal = EncryptedWalReadOnly::open_existing_with_resources(
            self.path,
            resources.wal_resources(),
        )
        .map_err(crate::wal::map_error)?;
        if wal.head() != 0 {
            return Err(replay_required());
        }
        if wal.retention_anchor().is_some()
            || wal.retention_anchor_epoch().is_some()
            || !wal.unresolved_commits().is_empty()
        {
            return Err(incompatible());
        }
        // Actual strict selected-byte scan under original WAL memory. There
        // is no catalog parent here, and no fresh pool or synthetic boolean.
        let count = wal
            .visit_authenticated_records(|_| {
                Err(StableError::new(
                    "ROOT_UPGRADE_ZERO_RECORDS",
                    "zero-head upgrade recovery encountered a WAL record",
                ))
            })
            .map_err(crate::wal::map_error)?;
        if count != 0 {
            return Err(incompatible());
        }
        let mut historical = [""; crate::engine::MAX_DATABASE_HISTORICAL_KEY_IDS];
        let keys = &resources.root.historical_key_ids;
        if keys.len() > historical.len() {
            return Err(incompatible());
        }
        for (slot, key) in historical.iter_mut().zip(keys) {
            *slot = key.as_str();
        }
        let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
            self.path,
            resources.storage_config.clone(),
            resources.storage_resources.clone(),
            resources.provider.as_ref(),
            EncryptedBootstrapResources::storage_root(&resources.root, &historical[..keys.len()]),
        )
        .map_err(storage_error)?;
        storage
            .require_encrypted_read_only_replay()
            .map_err(storage_error)?;
        if storage.head().map_err(storage_error)? != CommitSeq(0) {
            return Err(replay_required());
        }
        #[cfg(test)]
        self.hit(RepairPoint::Authenticated)?;
        self.remove_authenticated()
    }

    pub(super) fn repair_nonempty(
        self,
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
    ) -> Result<AuthenticatedRemoval<'a>> {
        self.require_resources(resources)?;
        if config.data_dir != self.path {
            return Err(incompatible());
        }
        self.governor
            .run_with_inherited_deadline(Some(self.deadline), || {
                Ok(self.repair_nonempty_inner(config, resources, replay, expected_head))
            })
            .map_err(map_error)??;
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(AuthenticatedRemoval {
            head: expected_head,
            _root: self.root,
        })
    }

    fn repair_nonempty_inner(
        &self,
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
    ) -> Result<()> {
        use super::super::encrypted_history::EncryptedRecordSource;
        let wal = EncryptedWalReadOnly::open_existing_with_resources(
            self.path,
            resources.wal_resources(),
        )
        .map_err(crate::wal::map_error)?;
        if expected_head == 0 || wal.head() != expected_head {
            return Err(incompatible());
        }
        let history = EncryptedReadOnlyHistorySource {
            wal: &wal,
            read: EncryptedHistoryReadContext {
                database_dir: self.path,
                pack_config: &config.recovery.pack,
                governor: &self.governor,
                page_codecs: &replay.page_codecs,
                provider: resources.provider.as_ref(),
                root: &resources.root,
                memory: replay.catalog_memory,
            },
        };
        let head =
            history.visit_decoded(|record| encrypted_root::require_legacy_record(&record))?;
        if head != expected_head {
            return Err(incompatible());
        }
        #[cfg(test)]
        self.hit(RepairPoint::Authenticated)?;
        self.remove_authenticated()
    }

    fn remove_authenticated(&self) -> Result<()> {
        self.governor.capture_write_operation().map_err(map_error)?;
        let io = self.io();
        io.require_directory()?;
        let (_, marker, bytes) = io.read_fixed::<50>("FORMAT")?;
        if identity(&marker) != identity(&self.marker) || bytes != self.marker_bytes {
            return Err(incompatible());
        }
        io.require_database_id(self.database_id)?;
        let opened = io.meta(|| self.temporary.metadata())?;
        if identity(&opened) != identity(&self.temporary_metadata) {
            return Err(incompatible());
        }
        let (_, selected, bytes, n) = io.read_prefix::<50>(TEMPORARY)?;
        if identity(&selected) != identity(&self.temporary_metadata)
            || n != self.prefix_len
            || bytes != self.prefix
        {
            return Err(incompatible());
        }
        io.require_selected(TEMPORARY, &opened, n as u64)?;
        #[cfg(test)]
        self.hit(RepairPoint::Checked)?;
        io.meta(|| {
            rustix::fs::unlinkat(
                self.root.directory(),
                TEMPORARY,
                rustix::fs::AtFlags::empty(),
            )
            .map_err(std::io::Error::from)
        })?;
        #[cfg(test)]
        self.hit(RepairPoint::Deleted)?;
        io.meta(|| self.root.directory().sync_all())?;
        #[cfg(test)]
        self.hit(RepairPoint::DirectorySynced)?;
        io.require_directory()?;
        io.require_no_debt()?;
        #[cfg(test)]
        self.hit(RepairPoint::Verified)?;
        Ok(())
    }

    #[cfg(test)]
    fn hit(&self, point: RepairPoint) -> Result<()> {
        self.hook.map_or(Ok(()), |hook| hook(point))
    }
}
