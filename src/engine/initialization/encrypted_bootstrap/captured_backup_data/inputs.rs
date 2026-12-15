//! Bare original inputs; publisher performs each admission exactly once.
use super::*;
use cognivium_backup_local::{BackupReadSource, BackupSource, BackupSourceExtent};
use cognivium_common::positioned_io::PositionedRead;
use cognivium_storage_local::AuthenticatedEncryptedStorageBackupSnapshot;
use std::{fmt, io};

struct StorageOwner {
    snapshot: AuthenticatedEncryptedStorageBackupSnapshot,
    context: Arc<Context>,
    io: DeviceIoGovernor,
    _memory: MemoryReservation,
}
struct StorageInput {
    owner: Arc<StorageOwner>,
    index: usize,
}
struct PackInput {
    pack: Arc<PackVersion>,
    context: Arc<Context>,
    _memory: MemoryReservation,
}

fn file_charge(directory: &Path, local: &str, prefix: &str) -> Result<usize> {
    add(
        mul(
            add(
                add(directory.as_os_str().len(), prefix.len() + 1)?,
                local.len(),
            )?,
            2,
        )?,
        add(mul(add(prefix.len(), local.len())?, 2)?, 2 * (6 + 64) + 128)?,
    )
}

pub(super) fn add_storage(
    snapshot: AuthenticatedEncryptedStorageBackupSnapshot,
    context: Arc<Context>,
    io: DeviceIoGovernor,
    plan: &mut BackupPlan,
) -> Result<()> {
    let count = snapshot.files().len();
    let mut bytes = add(
        size_of::<StorageOwner>() + 128,
        super::super::artifact_backup::plan_nodes_charge(plan.sources().len(), count)?,
    )?;
    for file in snapshot.files() {
        bytes = add(
            bytes,
            add(
                file_charge(&context.directory, file.name().as_str(), "base/")?,
                size_of::<StorageInput>() + 128,
            )?,
        )?;
    }
    let memory = context.parent.reserve(bytes).map_err(metadata_error)?;
    let owner = Arc::new(StorageOwner {
        snapshot,
        context,
        io,
        _memory: memory,
    });
    plan.retain_source_owner(owner.clone())
        .map_err(crate::engine::backup::backup_error)?;
    for (index, file) in owner.snapshot.files().enumerate() {
        let local = file.name();
        let name = format!("base/{local}");
        let source = BackupSource {
            source: owner.context.directory.join("base").join(local.as_str()),
            bytes: file.bytes(),
            expected_digest: Some(Digest::from_blake3_bytes(file.digest())),
        };
        plan.add_pinned(
            name.clone(),
            source,
            Arc::new(StorageInput {
                owner: owner.clone(),
                index,
            }),
            BackupSourceExtent::Complete,
        )
        .map_err(crate::engine::backup::backup_error)?;
        plan.bind_source_io(&name, &owner.io)
            .map_err(crate::engine::backup::backup_error)?;
    }
    owner
        .io
        .operation_deadline(Deadline::unbounded())
        .map_err(metadata_error)?;
    Ok(())
}

pub(super) fn add_pack(
    pack: Arc<PackVersion>,
    context: Arc<Context>,
    plan: &mut BackupPlan,
) -> Result<()> {
    let bytes = add(
        size_of::<PackInput>() + 128,
        add(
            super::super::artifact_backup::plan_nodes_charge(plan.sources().len(), 1)?,
            file_charge(
                &context.directory,
                &pack.descriptor().file_name,
                "recovery-encrypted/",
            )?,
        )?,
    )?;
    let memory = context.parent.reserve(bytes).map_err(metadata_error)?;
    let input = Arc::new(PackInput {
        pack,
        context,
        _memory: memory,
    });
    let descriptor = input.pack.descriptor();
    let name = format!("recovery-encrypted/{}", descriptor.file_name);
    let source = BackupSource {
        source: input.context.directory.join(&name),
        bytes: descriptor.physical_bytes,
        expected_digest: Some(Digest::from_blake3_bytes(descriptor.physical_digest)),
    };
    plan.add_pinned(
        name.clone(),
        source,
        input.clone(),
        BackupSourceExtent::Complete,
    )
    .map_err(crate::engine::backup::backup_error)?;
    plan.bind_source_io(&name, &input.context.io)
        .map_err(crate::engine::backup::backup_error)?;
    plan.retain_source_owner(input)
        .map_err(crate::engine::backup::backup_error)
}

impl PositionedRead for StorageInput {
    fn read_at(&self, out: &mut [u8], offset: u64) -> io::Result<usize> {
        self.owner
            .snapshot
            .files()
            .nth(self.index)
            .ok_or_else(unavailable)?
            .pinned_source()
            .read_at(out, offset)
    }
    fn physical_len(&self) -> io::Result<u64> {
        self.owner
            .snapshot
            .files()
            .nth(self.index)
            .ok_or_else(unavailable)?
            .pinned_source()
            .physical_len()
    }
}
impl BackupReadSource for StorageInput {
    fn physical_bytes(&self) -> io::Result<u64> {
        self.physical_len()
    }
}
impl PositionedRead for PackInput {
    fn read_at(&self, out: &mut [u8], offset: u64) -> io::Result<usize> {
        self.pack.source().physical_input().read_at(out, offset)
    }
    fn physical_len(&self) -> io::Result<u64> {
        self.pack.source().physical_input().physical_len()
    }
}
impl BackupReadSource for PackInput {
    fn physical_bytes(&self) -> io::Result<u64> {
        self.physical_len()
    }
}
fn unavailable() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "captured Storage input unavailable",
    )
}
impl fmt::Debug for StorageOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedStorageOwner")
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for StorageInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedStorageInput")
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for PackInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedPackInput").finish_non_exhaustive()
    }
}
