use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{
        GovernedReader, GovernedWriter, metadata_operation, metadata_operation_until,
        metadata_result_operation, metadata_result_operation_until,
    },
};

use crate::{error, io_error, memory::ArtifactLoadReservation};

/// Borrowed original operation identity; never allocates a replacement scope.
#[derive(Clone, Copy)]
pub(crate) struct OperationIo<'a> {
    pub(crate) governor: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) deadline: Option<Deadline>,
}

pub(crate) fn read_bounded_accounted(
    path: &Path,
    maximum: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
    reservation: &ArtifactLoadReservation,
) -> Result<Vec<u8>> {
    let file = File::open(path).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    if !metadata.is_file() || metadata.len() > maximum {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact file type or length exceeds the admitted limit",
        ));
    }
    let length = usize::try_from(metadata.len())
        .map_err(|_| error("ARTIFACT_LIMIT", "artifact file exceeds address space"))?;
    debug_assert!(reservation.bytes() >= length);
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| error("ARTIFACT_LIMIT", "artifact file allocation failed"))?;
    bytes.resize(length, 0);
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    reader.read_exact(&mut bytes).map_err(io_error)?;
    let mut extra = [0; 1];
    if reader.read(&mut extra).map_err(io_error)? != 0 {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact file grew beyond admitted length",
        ));
    }
    Ok(bytes)
}

/// Reads only the admitted regular Manifest leaf, never following a symlink or
/// blocking on a FIFO replacement. Metadata admission precedes open and fstat.
pub(crate) fn read_manifest_accounted(
    path: &Path,
    observed: &std::fs::Metadata,
    governor: &DeviceIoGovernor,
    context: IoContext,
    reservation: &ArtifactLoadReservation,
    deadline: Option<Deadline>,
) -> Result<Vec<u8>> {
    let file = metadata_with_deadline(governor, context, deadline, || open_manifest(path))?;
    let opened = metadata_with_deadline(governor, context, deadline, || file.metadata())?;
    if !same_regular_file(observed, &opened) {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "manifest identity or length changed while opening",
        ));
    }
    let length = usize::try_from(opened.len())
        .map_err(|_| error("ARTIFACT_LIMIT", "manifest exceeds address space"))?;
    if length > crate::MAX_MANIFEST_BYTES || reservation.bytes() < length {
        return Err(error(
            "ARTIFACT_MEMORY",
            "manifest exceeds admitted working space",
        ));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| error("ARTIFACT_LIMIT", "manifest allocation failed"))?;
    if bytes.capacity() > reservation.bytes() {
        return Err(error(
            "ARTIFACT_MEMORY",
            "manifest allocation exceeds admission",
        ));
    }
    bytes.resize(length, 0);
    let mut reader = match deadline {
        Some(deadline) => GovernedReader::with_deadline(file, governor.clone(), context, deadline),
        None => GovernedReader::new(file, governor.clone(), context),
    };
    reader.read_exact(&mut bytes).map_err(io_error)?;
    if reader.read(&mut [0; 1]).map_err(io_error)? != 0 {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "manifest grew beyond admitted length",
        ));
    }
    Ok(bytes)
}

/// Reads one exact small control file through a no-follow handle and proves
/// that the opened inode is the regular file observed before open.
pub(crate) fn read_exact_regular(
    path: &Path,
    observed: &std::fs::Metadata,
    output: &mut [u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if observed.len() != output.len() as u64 {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact control file length differs",
        ));
    }
    let file = metadata(governor, context, || open_manifest(path))?;
    let opened = metadata(governor, context, || file.metadata())?;
    if !same_regular_file(observed, &opened) {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact control file identity changed while opening",
        ));
    }
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    reader.read_exact(output).map_err(io_error)?;
    if reader.read(&mut [0; 1]).map_err(io_error)? != 0 {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact control file grew while reading",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn open_manifest(path: &Path) -> std::io::Result<File> {
    rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )
    .map(File::from)
    .map_err(std::io::Error::from)
}

#[cfg(not(unix))]
fn open_manifest(_path: &Path) -> std::io::Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "nofollow manifest open is unsupported",
    ))
}

#[cfg(unix)]
fn same_regular_file(observed: &std::fs::Metadata, opened: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    observed.is_file()
        && !observed.file_type().is_symlink()
        && opened.is_file()
        && observed.len() == opened.len()
        && (observed.dev(), observed.ino()) == (opened.dev(), opened.ino())
}

#[cfg(not(unix))]
fn same_regular_file(_observed: &std::fs::Metadata, _opened: &std::fs::Metadata) -> bool {
    false
}

pub(crate) fn write_new_synced(
    path: &Path,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    write_new_synced_with_deadline(path, bytes, governor, context, None)
}

pub(crate) fn write_new_synced_with_deadline(
    path: &Path,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<()> {
    let mut file = metadata_with_deadline(governor, context, deadline, || {
        OpenOptions::new().write(true).create_new(true).open(path)
    })?;
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    {
        let mut writer = GovernedWriter::new(&mut file, governor.clone(), context);
        writer.write_all(bytes).map_err(io_error)?;
    }
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    metadata_with_deadline(governor, context, deadline, || file.sync_all())
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    sync_directory_with_deadline(path, governor, context, None)
}

pub(crate) fn sync_directory_with_deadline(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<()> {
    sync_directory_before(path, governor, context, deadline, || Ok(()))
}

/// Runs the callback only inside the original metadata admission. Default
/// callers use an empty callback; fault builds can exercise syscall refusal.
pub(crate) fn sync_directory_before(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    before: impl FnOnce() -> Result<()>,
) -> Result<()> {
    metadata_result_with_deadline(governor, context, deadline, || {
        before()?;
        OpenOptions::new()
            .read(true)
            .open(path)
            .and_then(|directory| directory.sync_all())
            .map_err(io_error)
    })
}

pub(crate) fn rename_no_replace_with_deadline(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<bool> {
    metadata_with_deadline(governor, context, deadline, || {
        rename_no_replace_raw(source, target)
    })
}

/// Samples destination identity only after metadata admission, never during wait.
pub(crate) fn rename_no_replace_with_target(
    source: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    target: impl FnOnce() -> Result<PathBuf>,
) -> Result<Option<PathBuf>> {
    rename_no_replace_with_target_deadline(source, governor, context, None, target)
}

pub(crate) fn rename_no_replace_with_target_deadline(
    source: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    target: impl FnOnce() -> Result<PathBuf>,
) -> Result<Option<PathBuf>> {
    rename_no_replace_with_target_deadline_observed(
        source,
        governor,
        context,
        deadline,
        target,
        || {},
    )
}

pub(crate) fn rename_no_replace_with_target_deadline_observed(
    source: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    target: impl FnOnce() -> Result<PathBuf>,
    completed: impl FnOnce(),
) -> Result<Option<PathBuf>> {
    metadata_result_with_deadline(governor, context, deadline, || {
        let target = target()?;
        if rename_no_replace_raw(source, &target).map_err(io_error)? {
            // Record the syscall before the governor's post-operation deadline check.
            completed();
            Ok(Some(target))
        } else {
            Ok(None)
        }
    })
}

#[cfg(test)]
#[test]
fn observed_rename_records_syscall_before_original_operation_exit_expiry() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let target = directory.path().join("target");
    std::fs::write(&source, b"original rename bytes").unwrap();
    let governor =
        DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default()).unwrap();
    let deadline = cognivium_common::Deadline::after(std::time::Duration::from_secs(5));
    let mut moved = false;
    let result = rename_no_replace_with_target_deadline_observed(
        &source,
        &governor,
        IoContext::maintenance(),
        Some(deadline),
        || Ok(target.clone()),
        || {
            moved = true;
            std::thread::sleep(deadline.remaining());
        },
    );
    assert!(result.is_err());
    assert!(moved);
    assert!(deadline.check().is_err());
    assert!(!source.exists());
    assert_eq!(std::fs::read(target).unwrap(), b"original rename bytes");
}

fn rename_no_replace_raw(source: &Path, target: &Path) -> std::io::Result<bool> {
    match rustix::fs::renameat_with(
        rustix::fs::CWD,
        source,
        rustix::fs::CWD,
        target,
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => Ok(true),
        Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => Ok(false),
        Err(value) => Err(std::io::Error::from_raw_os_error(value.raw_os_error())),
    }
}

pub(crate) fn metadata<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    operation: impl FnOnce() -> std::io::Result<T>,
) -> Result<T> {
    metadata_operation(governor, context, operation).map_err(component_io_error)
}

pub(crate) fn component_io_error(mut value: StableError) -> StableError {
    if value.code == "IO_ERROR" {
        value.code = "ARTIFACT_IO".into();
    }
    value
}

pub(crate) fn metadata_result<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    metadata_result_operation(governor, context, operation).map_err(component_io_error)
}

pub(crate) fn metadata_with_deadline<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    operation: impl FnOnce() -> std::io::Result<T>,
) -> Result<T> {
    match deadline {
        Some(deadline) => metadata_operation_until(governor, context, deadline, operation)
            .map_err(component_io_error),
        None => metadata(governor, context, operation),
    }
}

pub(crate) fn metadata_result_with_deadline<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    match deadline {
        Some(deadline) => metadata_result_operation_until(governor, context, deadline, operation)
            .map_err(component_io_error),
        None => metadata_result(governor, context, operation),
    }
}
