use std::collections::BTreeSet;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, FilesystemCapacity, IoContext,
    directory_io::{
        DIRECTORY_BATCH_MEMORY_BYTES, DIRECTORY_HANDLE_MEMORY_BYTES, GovernedDirectory,
    },
    filesystem_capacity,
    stream_io::{
        GovernedReader, metadata_operation, metadata_operation_until,
        metadata_result_operation_until,
    },
};

use crate::error::{corrupt, io_error, limit};

const PRIVATE_DIRECTORY_MODE: u32 = 0o700;
const PRIVATE_FILE_MODE: u32 = 0o600;

pub(crate) fn ensure_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<bool> {
    metadata_result_operation_until(governor, context, deadline, || {
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && metadata.permissions().mode() & 0o777 == PRIVATE_DIRECTORY_MODE =>
            {
                Ok(false)
            }
            Ok(_) => Err(corrupt(
                "encrypted replication path is not a real directory",
            )),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                DirBuilder::new()
                    .mode(PRIVATE_DIRECTORY_MODE)
                    .create(path)
                    .map_err(io_error)?;
                Ok(true)
            }
            Err(error) => Err(io_error(error)),
        }
    })
}

pub(crate) fn create_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_operation_until(governor, context, deadline, || {
        DirBuilder::new().mode(PRIVATE_DIRECTORY_MODE).create(path)
    })
    .map_err(map_governed)
}

pub(crate) fn require_private_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = fs::symlink_metadata(path).map_err(io_error)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_DIRECTORY_MODE
        {
            return Err(corrupt(
                "encrypted replication path is not a private directory",
            ));
        }
        Ok(())
    })
}

#[derive(Clone, Copy)]
enum SourceRootValidation {
    ExistingPreflight,
    Pending,
    Configured,
}

/// Reject unknown or wrongly typed owner-root members before store open can
/// create or reconcile anything. An absent root is the only accepted missing
/// path; known incomplete subsets are left for the durable open path to
/// complete or classify.
pub(crate) fn validate_existing_source_root(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    validate_source_root(
        path,
        SourceRootValidation::ExistingPreflight,
        governor,
        context,
        deadline,
    )
}

/// Validate the stable owner root after controlled temporary reconciliation.
/// A pending store has no source authority and may have no catalog yet.
pub(crate) fn require_source_root_members(
    path: &Path,
    configured: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    let validation = if configured {
        SourceRootValidation::Configured
    } else {
        SourceRootValidation::Pending
    };
    validate_source_root(path, validation, governor, context, deadline)
}

fn validate_source_root(
    path: &Path,
    validation: SourceRootValidation,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    const LOCK: u16 = 1 << 0;
    const PACKAGES: u16 = 1 << 1;
    const CATALOG: u16 = 1 << 2;
    const SOURCE: u16 = 1 << 3;
    const NEXT: u16 = 1 << 4;
    const INITIAL: u16 = 1 << 5;
    const BACKUP_ANCHOR: u16 = 1 << 6;
    const BACKUP_ANCHOR_NEXT: u16 = 1 << 7;
    const RETENTION: u16 = 1 << 8;
    const RETENTION_NEXT: u16 = 1 << 9;
    const RETENTION_INITIAL: u16 = 1 << 10;

    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && matches!(validation, SourceRootValidation::ExistingPreflight) =>
            {
                return Ok(());
            }
            Err(error) => return Err(io_error(error)),
        };
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_DIRECTORY_MODE
        {
            return Err(corrupt(
                "encrypted replication owner root is not a private directory",
            ));
        }

        let mut observed = 0_u16;
        for entry in fs::read_dir(path).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("encrypted replication owner member is not UTF-8"))?;
            let (bit, directory) = match name.as_str() {
                crate::store::LOCK_FILE => (LOCK, false),
                crate::store::PACKAGES_DIRECTORY => (PACKAGES, true),
                crate::control::CATALOG_DIRECTORY => (CATALOG, true),
                crate::control::SOURCE_FILE => (SOURCE, false),
                crate::control::NEXT_FILE => (NEXT, false),
                crate::control::INITIAL_FILE => (INITIAL, false),
                crate::control::BACKUP_ANCHOR_FILE => (BACKUP_ANCHOR, false),
                crate::control::BACKUP_ANCHOR_NEXT_FILE => (BACKUP_ANCHOR_NEXT, false),
                crate::control::RETENTION_FILE => (RETENTION, false),
                crate::control::RETENTION_NEXT_FILE => (RETENTION_NEXT, false),
                crate::control::RETENTION_INITIAL_FILE => (RETENTION_INITIAL, false),
                _ => {
                    return Err(corrupt(
                        "encrypted replication owner root has an unknown member",
                    ));
                }
            };
            if observed & bit != 0 {
                return Err(corrupt(
                    "encrypted replication owner root has a duplicate member",
                ));
            }
            observed |= bit;
            let member = fs::symlink_metadata(entry.path()).map_err(io_error)?;
            let valid = if directory {
                member.is_dir()
                    && !member.file_type().is_symlink()
                    && member.permissions().mode() & 0o777 == PRIVATE_DIRECTORY_MODE
            } else {
                member.is_file()
                    && !member.file_type().is_symlink()
                    && member.permissions().mode() & 0o777 == PRIVATE_FILE_MODE
            };
            if !valid {
                return Err(corrupt(
                    "encrypted replication owner root member type is invalid",
                ));
            }
        }

        let stable =
            observed & !(NEXT | INITIAL | BACKUP_ANCHOR_NEXT | RETENTION_NEXT | RETENTION_INITIAL);
        match validation {
            SourceRootValidation::ExistingPreflight => Ok(()),
            SourceRootValidation::Pending
                if stable == (LOCK | PACKAGES) || stable == (LOCK | PACKAGES | CATALOG) =>
            {
                if observed == stable {
                    Ok(())
                } else {
                    Err(corrupt(
                        "encrypted replication pending root retains temporary control state",
                    ))
                }
            }
            SourceRootValidation::Configured
                if observed == (LOCK | PACKAGES | CATALOG | SOURCE)
                    || observed == (LOCK | PACKAGES | CATALOG | SOURCE | BACKUP_ANCHOR)
                    || observed == (LOCK | PACKAGES | CATALOG | SOURCE | RETENTION)
                    || observed
                        == (LOCK | PACKAGES | CATALOG | SOURCE | RETENTION | BACKUP_ANCHOR) =>
            {
                Ok(())
            }
            SourceRootValidation::Pending | SourceRootValidation::Configured => Err(corrupt(
                "encrypted replication owner root member set is inconsistent",
            )),
        }
    })
}

pub(crate) fn create_new_read_write_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<File> {
    metadata_operation_until(governor, context, deadline, || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(PRIVATE_FILE_MODE)
            .open(path)
    })
    .map_err(map_governed)
}

pub(crate) fn create_new_write_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<File> {
    metadata_operation_until(governor, context, deadline, || {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(PRIVATE_FILE_MODE)
            .open(path)
    })
    .map_err(map_governed)
}

pub(crate) fn open_lock_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<File> {
    metadata_result_operation_until(governor, context, deadline, || {
        let descriptor = rustix::fs::open(
            path,
            rustix::fs::OFlags::RDWR
                | rustix::fs::OFlags::CREATE
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .map_err(|error| io_error(std::io::Error::from_raw_os_error(error.raw_os_error())))?;
        let file = File::from(descriptor);
        let metadata = file.metadata().map_err(io_error)?;
        if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || metadata.len() != 0
            || metadata.permissions().mode() & 0o777 != PRIVATE_FILE_MODE
        {
            return Err(corrupt(
                "encrypted replication lock is not an empty regular file",
            ));
        }
        Ok(file)
    })
}

pub(crate) fn open_regular_read(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<File> {
    metadata_result_operation_until(governor, context, deadline, || {
        let descriptor = rustix::fs::open(
            path,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
        )
        .map_err(|error| io_error(std::io::Error::from_raw_os_error(error.raw_os_error())))?;
        let file = File::from(descriptor);
        let metadata = file.metadata().map_err(io_error)?;
        if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_FILE_MODE
        {
            return Err(corrupt(
                "encrypted replication package member is not a regular file",
            ));
        }
        Ok(file)
    })
}

pub(crate) fn verify_regular_blake3(
    path: &Path,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    let file = open_regular_read(path, governor, context, deadline)?;
    let observed_bytes = metadata_operation_until(governor, context, deadline, || file.metadata())
        .map_err(map_governed)?
        .len();
    if observed_bytes != expected_bytes {
        return Err(corrupt(
            "encrypted replication control file length changed during reconciliation",
        ));
    }
    let mut reader = GovernedReader::with_deadline(file, governor.clone(), context, deadline);
    let mut hasher = blake3::Hasher::new();
    let mut remaining = expected_bytes;
    let mut buffer = [0_u8; 64 * 1024];
    while remaining != 0 {
        let count = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| limit("encrypted replication control read exceeds address space"))?;
        reader.read_exact(&mut buffer[..count]).map_err(io_error)?;
        hasher.update(&buffer[..count]);
        remaining -= count as u64;
    }
    if reader.read(&mut buffer[..1]).map_err(io_error)? != 0
        || *hasher.finalize().as_bytes() != expected_digest
    {
        return Err(corrupt(
            "encrypted replication control file changed during reconciliation",
        ));
    }
    Ok(())
}

pub(crate) fn private_regular_exists(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<bool> {
    metadata_result_operation_until(governor, context, deadline, || {
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.is_file()
                    && !metadata.file_type().is_symlink()
                    && metadata.permissions().mode() & 0o777 == PRIVATE_FILE_MODE =>
            {
                Ok(true)
            }
            Ok(_) => Err(corrupt(
                "encrypted replication control path is not a private regular file",
            )),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_error(error)),
        }
    })
}

pub(crate) fn private_directory_exists(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<bool> {
    metadata_result_operation_until(governor, context, deadline, || {
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && metadata.permissions().mode() & 0o777 == PRIVATE_DIRECTORY_MODE =>
            {
                Ok(true)
            }
            Ok(_) => Err(corrupt(
                "encrypted replication control path is not a private directory",
            )),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_error(error)),
        }
    })
}

pub(crate) fn remove_private_regular(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<bool> {
    if !private_regular_exists(path, governor, context, deadline)? {
        return Ok(false);
    }
    metadata_result_operation_until(governor, context, deadline, || {
        match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_error(error)),
        }
    })
}

pub(crate) fn read_bounded_regular(
    path: &Path,
    maximum: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<Vec<u8>> {
    let file = open_regular_read(path, governor, context, deadline)?;
    let length = metadata_operation_until(governor, context, deadline, || file.metadata())
        .map_err(map_governed)?
        .len();
    if length == 0 || length > maximum {
        return Err(corrupt(
            "encrypted replication package member length exceeds its limit",
        ));
    }
    let length = usize::try_from(length)
        .map_err(|_| corrupt("encrypted replication package member exceeds address space"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| crate::error::allocation("encrypted replication read allocation failed"))?;
    bytes.resize(length, 0);
    let mut reader = GovernedReader::with_deadline(file, governor.clone(), context, deadline);
    reader.read_exact(&mut bytes).map_err(io_error)?;
    if reader.read(&mut [0; 1]).map_err(io_error)? != 0 {
        return Err(corrupt(
            "encrypted replication package member grew while being read",
        ));
    }
    Ok(bytes)
}

pub(crate) fn require_exact_members(
    directory: &Path,
    expected: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = fs::symlink_metadata(directory).map_err(io_error)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_DIRECTORY_MODE
        {
            return Err(corrupt(
                "encrypted replication package is not a real directory",
            ));
        }
        let mut members = BTreeSet::new();
        for entry in fs::read_dir(directory).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("encrypted replication member name is not UTF-8"))?;
            let file_type = entry.file_type().map_err(io_error)?;
            if !file_type.is_file() || file_type.is_symlink() || !members.insert(name) {
                return Err(corrupt(
                    "encrypted replication package member type is invalid",
                ));
            }
            if members.len() > expected.len() {
                return Err(corrupt("encrypted replication package has unknown members"));
            }
        }
        let expected = expected
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        if members != expected {
            return Err(corrupt(
                "encrypted replication package member set is incomplete",
            ));
        }
        Ok(())
    })
}

/// Require one private directory to contain exactly the named regular files
/// and child directories. No member is opened, created, repaired or removed.
pub(crate) fn require_exact_tree_members(
    directory: &Path,
    expected_files: &[&str],
    expected_directories: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = fs::symlink_metadata(directory).map_err(io_error)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_DIRECTORY_MODE
        {
            return Err(corrupt(
                "encrypted replication backup root is not a private directory",
            ));
        }
        let expected_count = expected_files
            .len()
            .checked_add(expected_directories.len())
            .ok_or_else(|| limit("encrypted replication member count overflows"))?;
        let mut files = BTreeSet::new();
        let mut directories = BTreeSet::new();
        for entry in fs::read_dir(directory).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("encrypted replication member name is not UTF-8"))?;
            let metadata = fs::symlink_metadata(entry.path()).map_err(io_error)?;
            let permissions = metadata.permissions().mode() & 0o777;
            if metadata.is_file()
                && !metadata.file_type().is_symlink()
                && permissions == PRIVATE_FILE_MODE
            {
                if !files.insert(name) {
                    return Err(corrupt(
                        "encrypted replication backup root has duplicate members",
                    ));
                }
            } else if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && permissions == PRIVATE_DIRECTORY_MODE
            {
                if !directories.insert(name) {
                    return Err(corrupt(
                        "encrypted replication backup root has duplicate members",
                    ));
                }
            } else {
                return Err(corrupt(
                    "encrypted replication backup root member type is invalid",
                ));
            }
            if files.len() + directories.len() > expected_count {
                return Err(corrupt(
                    "encrypted replication backup root has unknown members",
                ));
            }
        }
        let expected_files = expected_files
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        let expected_directories = expected_directories
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        if files != expected_files || directories != expected_directories {
            return Err(corrupt(
                "encrypted replication backup root member set is incomplete",
            ));
        }
        Ok(())
    })
}

pub(crate) fn sync_file(
    file: &File,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_operation_until(governor, context, deadline, || file.sync_all()).map_err(map_governed)
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_operation_until(governor, context, deadline, || File::open(path)?.sync_all())
        .map_err(map_governed)
}

pub(crate) fn capacity(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<FilesystemCapacity> {
    metadata_result_operation_until(governor, context, deadline, || filesystem_capacity(path))
}

pub(crate) fn rename_no_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<bool> {
    metadata_result_operation_until(
        governor,
        context,
        deadline,
        || match rustix::fs::renameat_with(
            rustix::fs::CWD,
            source,
            rustix::fs::CWD,
            target,
            rustix::fs::RenameFlags::NOREPLACE,
        ) {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => Ok(false),
            Err(error) => Err(io_error(std::io::Error::from_raw_os_error(
                error.raw_os_error(),
            ))),
        },
    )
}

pub(crate) fn rename_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        rustix::fs::renameat_with(
            rustix::fs::CWD,
            source,
            rustix::fs::CWD,
            target,
            rustix::fs::RenameFlags::empty(),
        )
        .map_err(|error| io_error(std::io::Error::from_raw_os_error(error.raw_os_error())))
    })
}

pub(crate) fn cleanup_private(
    directory: &Path,
    members: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
) {
    for member in members {
        let path = directory.join(member);
        let _ = metadata_operation(governor, context, || match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        });
    }
    let _ = metadata_operation(governor, context, || match fs::remove_dir(directory) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    });
}

#[derive(Clone, Copy)]
pub(crate) struct StagingReconcileLimits {
    reference_entries: usize,
    staging_entries: usize,
}

impl StagingReconcileLimits {
    pub(crate) const fn new(reference_entries: usize, staging_entries: usize) -> Self {
        Self {
            reference_entries,
            staging_entries,
        }
    }
}

fn staging_candidate_memory_bytes(staging_entries: usize) -> Result<usize> {
    const STAGE_NAME_BYTES: usize = ".stage-".len() + 32;
    const CANDIDATE_ALLOCATION_OVERHEAD_BYTES: usize = 128;
    staging_entries
        .checked_mul(
            std::mem::size_of::<String>() + STAGE_NAME_BYTES + CANDIDATE_ALLOCATION_OVERHEAD_BYTES,
        )
        .ok_or_else(|| crate::error::limit("staging candidate memory overflows"))
}

pub(crate) fn staging_reconcile_memory_bytes(staging_entries: usize) -> Result<usize> {
    staging_candidate_memory_bytes(staging_entries)?
        .checked_add(2 * DIRECTORY_HANDLE_MEMORY_BYTES)
        .and_then(|bytes| bytes.checked_add(2 * DIRECTORY_BATCH_MEMORY_BYTES))
        .ok_or_else(|| crate::error::limit("staging reconciliation memory overflows"))
}

pub(crate) fn reconcile_private_staging(
    directory: &Path,
    members: &[&str],
    limits: StagingReconcileLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Deadline,
) -> Result<u64> {
    let candidate_charge = staging_candidate_memory_bytes(limits.staging_entries)?;
    let _candidate_memory = memory.reserve(candidate_charge)?;
    let candidates = validate_staging_pass(
        directory, members, limits, governor, context, memory, deadline,
    )?;
    let mut removed = 0_u64;
    for name in candidates {
        let staging = directory.join(name);
        validate_staging_directory(&staging, members, governor, context, memory, deadline)?;
        remove_private_staging(&staging, members, governor, context, deadline)?;
        removed = removed
            .checked_add(1)
            .ok_or_else(|| crate::error::limit("staging removal count overflows"))?;
    }
    if removed != 0 {
        sync_directory(directory, governor, context, deadline)?;
    }
    Ok(removed)
}

fn validate_staging_pass(
    directory: &Path,
    members: &[&str],
    limits: StagingReconcileLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Vec<String>> {
    let maximum_entries = limits
        .reference_entries
        .checked_add(limits.staging_entries)
        .ok_or_else(|| crate::error::limit("package root entry limit overflows"))?;
    let mut reader =
        GovernedDirectory::open_with_deadline(directory, governor, context, memory, deadline)?;
    let mut examined = 0_usize;
    let mut candidates = Vec::new();
    candidates
        .try_reserve_exact(limits.staging_entries)
        .map_err(|_| crate::error::allocation("staging candidate allocation failed"))?;
    if candidates.capacity() > limits.staging_entries {
        return Err(crate::error::allocation(
            "staging candidate allocation exceeded its admission",
        ));
    }
    while let Some(batch) = reader.next_batch()? {
        for entry in batch.entries() {
            examined = examined
                .checked_add(1)
                .ok_or_else(|| crate::error::limit("staging entry count overflows"))?;
            if examined > maximum_entries {
                return Err(crate::error::limit(
                    "encrypted replication package root exceeds its entry limit",
                ));
            }
            let Some(name) = entry.name().to_str() else {
                return Err(corrupt(
                    "encrypted replication package root name is not UTF-8",
                ));
            };
            if name.starts_with(".stage-") {
                if !valid_stage_name(name) || !entry.file_type().is_dir() {
                    return Err(corrupt("encrypted replication staging entry is invalid"));
                }
                validate_staging_directory(
                    &directory.join(name),
                    members,
                    governor,
                    context,
                    memory,
                    deadline,
                )?;
                if candidates.len() == limits.staging_entries {
                    return Err(crate::error::limit(
                        "encrypted replication staging entries exceed their limit",
                    ));
                }
                candidates.push(name.to_owned());
            }
        }
    }
    Ok(candidates)
}

fn validate_staging_directory(
    directory: &Path,
    members: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = fs::symlink_metadata(directory).map_err(io_error)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_DIRECTORY_MODE
        {
            return Err(corrupt(
                "encrypted replication staging directory is not private",
            ));
        }
        Ok(())
    })?;
    let mut reader =
        GovernedDirectory::open_with_deadline(directory, governor, context, memory, deadline)?;
    let mut observed = BTreeSet::new();
    while let Some(batch) = reader.next_batch()? {
        for entry in batch.entries() {
            let Some(name) = entry.name().to_str() else {
                return Err(corrupt("encrypted replication staging member is not UTF-8"));
            };
            if !members.contains(&name)
                || !entry.file_type().is_file()
                || !observed.insert(name.to_owned())
                || observed.len() > members.len()
            {
                return Err(corrupt("encrypted replication staging member is invalid"));
            }
            require_private_regular(&directory.join(name), governor, context, deadline)?;
        }
    }
    Ok(())
}

fn require_private_regular(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    metadata_result_operation_until(governor, context, deadline, || {
        let metadata = fs::symlink_metadata(path).map_err(io_error)?;
        if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != PRIVATE_FILE_MODE
        {
            return Err(corrupt(
                "encrypted replication staging member is not private",
            ));
        }
        Ok(())
    })
}

fn remove_private_staging(
    directory: &Path,
    members: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    for member in members {
        let path = directory.join(member);
        metadata_operation_until(governor, context, deadline, || {
            match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            }
        })
        .map_err(map_governed)?;
    }
    metadata_operation_until(governor, context, deadline, || fs::remove_dir(directory))
        .map_err(map_governed)
}

pub(crate) fn remove_private_directory_members(
    directory: &Path,
    members: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    validate_staging_directory(directory, members, governor, context, memory, deadline)?;
    remove_private_staging(directory, members, governor, context, deadline)
}

pub(crate) fn validate_private_directory_members(
    directory: &Path,
    members: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    validate_staging_directory(directory, members, governor, context, memory, deadline)
}

fn valid_stage_name(name: &str) -> bool {
    name.len() == ".stage-".len() + 32
        && name.starts_with(".stage-")
        && name[".stage-".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn map_governed(error: StableError) -> StableError {
    if error.code == "IO_ERROR" {
        StableError {
            code: "REPLICATION_ENCRYPTED_IO".into(),
            message: "encrypted replication package I/O failed".into(),
            retryable: error.retryable,
        }
    } else {
        error
    }
}
