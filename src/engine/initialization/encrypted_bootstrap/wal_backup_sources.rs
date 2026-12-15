//! Original Control/current inputs, owned through actual backup publication.
use super::artifact_backup::CapturedIndexArtifactBackup;
use super::*;
use cognivium_backup_local::{BackupReadSource, BackupSource, BackupSourceExtent};
use cognivium_common::positioned_io::PositionedRead;
use cognivium_wal::{AuthenticatedEncryptedWalBackupSnapshot, EncryptedWalBackupSnapshot};
use std::{fmt, io};

pub(in crate::engine) struct CapturedWalBackupSources {
    snapshot: EncryptedWalBackupSnapshot,
    root: Arc<CapturedIndexArtifactBackup>,
    directory: PathBuf,
    io: DeviceIoGovernor,
    memory: MemoryReservation,
}

pub(super) struct AuthenticatedWalBackupSources {
    snapshot: AuthenticatedEncryptedWalBackupSnapshot,
    root: Arc<CapturedIndexArtifactBackup>,
    directory: PathBuf,
    io: DeviceIoGovernor,
    memory: MemoryReservation,
}

struct Owner {
    snapshot: AuthenticatedEncryptedWalBackupSnapshot,
    _root: Arc<CapturedIndexArtifactBackup>,
    directory: PathBuf,
    io: DeviceIoGovernor,
    // All paths, adapters and new map metadata are prepaid before allocation.
    _memory: MemoryReservation,
}

struct Input {
    owner: Arc<Owner>,
    index: usize,
}

impl EncryptedReplayedBootstrap {
    pub(in crate::engine) fn capture_wal_backup_sources(
        &mut self,
        root: Arc<CapturedIndexArtifactBackup>,
    ) -> Result<CapturedWalBackupSources> {
        root.require_owner(self)?;
        let path = self.database_dir.as_os_str().len();
        let bytes = add(
            size_of::<CapturedWalBackupSources>().max(size_of::<Owner>())
                + 2 * size_of::<usize>()
                + 512,
            mul(add(path, 64)?, 4)?,
        )?;
        let memory = self
            .backup_catalog_memory
            .reserve(bytes)
            .map_err(metadata_error)?;
        let directory = self.database_dir.clone();
        let snapshot = self
            .wal
            .access()?
            .capture_backup_snapshot()
            .map_err(crate::wal::map_error)?;
        let io = root
            .original_io()?
            .for_source_operation(snapshot.source_io())
            .map_err(metadata_error)?;
        Ok(CapturedWalBackupSources {
            snapshot,
            root,
            directory,
            io,
            memory,
        })
    }
}

impl CapturedWalBackupSources {
    pub(in crate::engine) fn head(&self) -> u64 {
        self.snapshot.head()
    }

    #[cfg(test)]
    pub(in crate::engine) fn authenticate_into_plan(self, plan: &mut BackupPlan) -> Result<()> {
        self.authenticate_with(|_| Ok(()))?.add_to_plan(plan)
    }

    pub(super) fn authenticate_with(
        self,
        visitor: impl FnMut(cognivium_wal::RecoveredFrame) -> cognivium_common::Result<()>,
    ) -> Result<AuthenticatedWalBackupSources> {
        let Self {
            snapshot,
            root,
            directory,
            io,
            memory,
        } = self;
        let snapshot = io
            .run_with_inherited_deadline(None, || snapshot.authenticate(visitor))
            .map_err(crate::wal::map_error)?;
        Ok(AuthenticatedWalBackupSources {
            snapshot,
            root,
            directory,
            io,
            memory,
        })
    }
}

impl AuthenticatedWalBackupSources {
    pub(super) fn snapshot(&self) -> &AuthenticatedEncryptedWalBackupSnapshot {
        &self.snapshot
    }

    pub(super) fn add_to_plan(self, plan: &mut BackupPlan) -> Result<()> {
        let Self {
            snapshot,
            root,
            directory,
            io,
            mut memory,
        } = self;
        let deadline = io
            .operation_deadline(Deadline::unbounded())
            .map_err(metadata_error)?;
        let count = snapshot.files().len();
        let path = add(directory.as_os_str().len(), "/wal/".len() + 32)?;
        let per_file = add(
            mul(path, 2)?,
            2 * ("wal/".len() + 32) + 2 * ("blake3".len() + 64),
        )?;
        let mut bytes = add(
            super::artifact_backup::plan_nodes_charge(plan.sources().len(), count)?,
            mul(count, per_file)?,
        )?;
        let pinned = snapshot
            .files()
            .filter(|file| file.pinned_source().is_some())
            .count();
        bytes = add(
            bytes,
            mul(pinned, size_of::<Input>() + 2 * size_of::<usize>() + 64)?,
        )?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        memory.grow(bytes).map_err(metadata_error)?;
        let owner = Arc::new(Owner {
            snapshot,
            _root: root,
            directory,
            io,
            _memory: memory,
        });
        plan.retain_source_owner(owner.clone())
            .map_err(crate::engine::backup::backup_error)?;
        for (index, file) in owner.snapshot.files().enumerate() {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            let local = file.name().to_string();
            let name = format!("wal/{local}");
            let source = BackupSource {
                source: owner.directory.join("wal").join(local),
                bytes: file.bytes(),
                expected_digest: Some(Digest::from_blake3_bytes(file.digest())),
            };
            if file.pinned_source().is_some() {
                let input = Arc::new(Input {
                    owner: owner.clone(),
                    index,
                });
                let extent = if file.is_prefix() {
                    BackupSourceExtent::Prefix
                } else {
                    BackupSourceExtent::Complete
                };
                plan.add_pinned(name.clone(), source, input, extent)
                    .map_err(crate::engine::backup::backup_error)?;
            } else {
                // Only sealed immutable names use a path; the same captured
                // history/key owner remains live, with no per-history-file FD.
                plan.add(name.clone(), source)
                    .map_err(crate::engine::backup::backup_error)?;
            }
            plan.bind_source_io(&name, &owner.io)
                .map_err(crate::engine::backup::backup_error)?;
        }
        owner
            .io
            .operation_deadline(deadline)
            .map_err(metadata_error)?;
        Ok(())
    }
}

impl Input {
    fn source(&self) -> io::Result<&dyn PositionedRead> {
        self.owner
            .snapshot
            .files()
            .nth(self.index)
            .and_then(|file| file.pinned_source())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "captured WAL input is unavailable",
                )
            })
    }
}
impl PositionedRead for Input {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        self.source()?.read_at(output, offset)
    }
    fn physical_len(&self) -> io::Result<u64> {
        self.source()?.physical_len()
    }
}
impl BackupReadSource for Input {
    fn physical_bytes(&self) -> io::Result<u64> {
        self.physical_len()
    }
}
impl fmt::Debug for CapturedWalBackupSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedWalBackupSources")
            .field("head", &self.head())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedWalBackupOwner")
            .field("head", &self.snapshot.head())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedWalBackupInput")
            .finish_non_exhaustive()
    }
}
fn metadata_error(error: StableError) -> Error {
    super::encrypted_index_artifact_error(error)
}
fn overflow() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_WAL_BACKUP_MEMORY".into(),
        message: "captured WAL backup metadata exceeds address space".into(),
    }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
