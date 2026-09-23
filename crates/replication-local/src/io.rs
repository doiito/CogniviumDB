use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use cognivium_common::stream_io::{FileIntegrity, blake3_copy_exact, blake3_read_exact};
use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{
        GovernedReader, GovernedWriter, metadata_operation, metadata_result_operation, read_exact,
        write_all,
    },
};

use crate::{corrupt, io_error};

pub(crate) fn create_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::create_dir(path)).map_err(map_governed)
}

pub(crate) fn create_directories(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::create_dir_all(path)).map_err(map_governed)
}

pub(crate) fn create_new_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_operation(governor, context, || {
        OpenOptions::new().write(true).create_new(true).open(path)
    })
    .map_err(map_governed)
}

pub(crate) fn create_new_read_write_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_operation(governor, context, || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
    })
    .map_err(map_governed)
}

pub(crate) fn open_read_write_regular(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_result_operation(governor, context, || {
        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDWR | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )
        .map_err(|value| io_error(std::io::Error::from_raw_os_error(value.raw_os_error())))?;
        let file = File::from(descriptor);
        if !file.metadata().map_err(io_error)?.is_file() {
            return Err(corrupt("replication package member is not a regular file"));
        }
        Ok(file)
    })
}

pub(crate) fn open_regular(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_result_operation(governor, context, || {
        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )
        .map_err(|value| io_error(std::io::Error::from_raw_os_error(value.raw_os_error())))?;
        let file = File::from(descriptor);
        if !file.metadata().map_err(io_error)?.is_file() {
            return Err(corrupt("replication package member is not a regular file"));
        }
        Ok(file)
    })
}

pub(crate) fn open_lock_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_result_operation(governor, context, || {
        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDWR
                | rustix::fs::OFlags::CREATE
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .map_err(|value| io_error(std::io::Error::from_raw_os_error(value.raw_os_error())))?;
        let file = File::from(descriptor);
        if !file.metadata().map_err(io_error)?.is_file() {
            return Err(corrupt("replication lock is not a regular file"));
        }
        Ok(file)
    })
}

pub(crate) fn truncate_file(
    file: &File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || file.set_len(0)).map_err(map_governed)
}

pub(crate) fn truncate_to(
    file: &File,
    length: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || file.set_len(length)).map_err(map_governed)
}

pub(crate) fn file_integrity(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FileIntegrity> {
    let file = open_regular(path, governor, context)?;
    let bytes = metadata_operation(governor, context, || file.metadata())
        .map_err(map_governed)?
        .len();
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let digest = blake3_read_exact(&mut reader, bytes).map_err(io_error)?;
    Ok(FileIntegrity { bytes, digest })
}

pub(crate) fn copy_file_exact(
    source: &Path,
    target: &Path,
    expected: &FileIntegrity,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let target_path = target.to_path_buf();
    let source = open_regular(source, governor, context)?;
    let length = metadata_operation(governor, context, || source.metadata())
        .map_err(map_governed)?
        .len();
    if length != expected.bytes {
        return Err(corrupt("replica clone source length differs from manifest"));
    }
    let target = create_new_file(&target_path, governor, context)?;
    let mut reader = GovernedReader::new(source, governor.clone(), context);
    let mut writer = GovernedWriter::new(target, governor.clone(), context);
    let copied = blake3_copy_exact(&mut reader, &mut writer, expected.bytes).map_err(io_error)?;
    let target = writer.into_inner();
    if copied != *expected {
        return Err(corrupt("replica clone source digest differs from manifest"));
    }
    sync_file(&target, governor, context)?;
    drop(target);
    let readback = file_integrity(&target_path, governor, context)?;
    if readback != *expected {
        return Err(corrupt(
            "replica clone target readback differs from manifest",
        ));
    }
    Ok(())
}

pub(crate) fn write_bytes(
    file: &mut File,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    write_all(file, bytes, governor, context).map_err(map_governed)
}

pub(crate) fn read_bytes_at(
    file: &mut File,
    offset: u64,
    bytes: &mut [u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || {
        file.seek(SeekFrom::Start(offset)).map(|_| ())
    })
    .map_err(map_governed)?;
    read_exact(file, bytes, governor, context).map_err(map_governed)
}

pub(crate) fn read_bounded(
    path: &Path,
    maximum: u64,
    kind: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Vec<u8>> {
    let mut file = open_regular(path, governor, context)?;
    let length = metadata_operation(governor, context, || file.metadata())
        .map_err(map_governed)?
        .len();
    if length > maximum {
        return Err(corrupt(format!(
            "replication {kind} exceeds the configured limit"
        )));
    }
    let length = usize::try_from(length)
        .map_err(|_| corrupt(format!("replication {kind} exceeds the address space")))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| corrupt(format!("replication {kind} allocation failed")))?;
    bytes.resize(length, 0);
    read_exact(&mut file, &mut bytes, governor, context).map_err(map_governed)?;
    let mut extra = [0u8; 1];
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let read = reader.read(&mut extra).map_err(io_error)?;
    if read != 0 {
        return Err(corrupt(format!("replication {kind} grew while being read")));
    }
    Ok(bytes)
}

pub(crate) fn read_exact_file<const N: usize>(
    path: &Path,
    kind: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<[u8; N]> {
    let mut file = open_regular(path, governor, context)?;
    let length = metadata_operation(governor, context, || file.metadata())
        .map_err(map_governed)?
        .len();
    if length != N as u64 {
        return Err(corrupt(format!(
            "replication {kind} has a noncanonical length"
        )));
    }
    let mut bytes = [0_u8; N];
    read_exact(&mut file, &mut bytes, governor, context).map_err(map_governed)?;
    let mut extra = [0_u8; 1];
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    if reader.read(&mut extra).map_err(io_error)? != 0 {
        return Err(corrupt(format!("replication {kind} grew while being read")));
    }
    Ok(bytes)
}

pub(crate) fn regular_file_length(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<u64> {
    let file = open_regular(path, governor, context)?;
    metadata_operation(governor, context, || file.metadata())
        .map_err(map_governed)
        .map(|metadata| metadata.len())
}

pub(crate) fn sync_file(
    file: &File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || file.sync_all()).map_err(map_governed)
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || File::open(path)?.sync_all()).map_err(map_governed)
}

pub(crate) fn rename_no_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<bool> {
    metadata_result_operation(governor, context, || {
        match rustix::fs::renameat_with(
            rustix::fs::CWD,
            source,
            rustix::fs::CWD,
            target,
            rustix::fs::RenameFlags::NOREPLACE,
        ) {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => Ok(false),
            Err(value) => Err(io_error(std::io::Error::from_raw_os_error(
                value.raw_os_error(),
            ))),
        }
    })
}

pub(crate) fn rename_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::rename(source, target)).map_err(map_governed)
}

pub(crate) fn remove_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::remove_file(path)).map_err(map_governed)
}

pub(crate) fn remove_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::remove_dir(path)).map_err(map_governed)
}

pub(crate) fn remove_directory_all(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::remove_dir_all(path)).map_err(map_governed)
}

pub(crate) fn path_exists(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<bool> {
    metadata_result_operation(governor, context, || match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(value) => Err(io_error(value)),
    })
}

pub(crate) fn require_real_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_result_operation(governor, context, || {
        let metadata = fs::symlink_metadata(path).map_err(io_error)?;
        if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
            Ok(())
        } else {
            Err(corrupt("replication path is not a real directory"))
        }
    })
}

pub(crate) fn remove_private(path: &Path) {
    let _ = fs::remove_dir_all(path);
}

fn map_governed(value: StableError) -> StableError {
    if value.code == "IO_ERROR" {
        io_error(std::io::Error::other(value.message))
    } else {
        value
    }
}
