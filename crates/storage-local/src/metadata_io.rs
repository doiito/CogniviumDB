//! Device-governed filesystem metadata operations shared by storage-local.
#[cfg(test)]
mod bench;

use std::ffi::OsString;
use std::fs::{self, File, FileType, Metadata, ReadDir};
use std::path::{Path, PathBuf};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::stream_io::{metadata_operation, metadata_result_operation};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

pub(crate) const DIRECTORY_ENTRY_QUANTUM: usize = 64;

#[derive(Debug)]
pub(crate) struct MetadataEntry {
    pub(crate) name: OsString,
    pub(crate) path: PathBuf,
    pub(crate) file_type: FileType,
}

pub(crate) fn symlink_metadata(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Metadata> {
    metadata_operation(governor, context, || fs::symlink_metadata(path))
}

pub(crate) fn optional_symlink_metadata(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Option<Metadata>> {
    metadata_result_operation(governor, context, || match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error(error)),
    })
}

pub(crate) fn metadata(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Metadata> {
    metadata_operation(governor, context, || fs::metadata(path))
}

pub(crate) fn file_metadata(
    file: &File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Metadata> {
    metadata_operation(governor, context, || file.metadata())
}

pub(crate) fn open_read(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_operation(governor, context, || File::open(path))
}

pub(crate) fn create_dir_all(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::create_dir_all(path))
}

pub(crate) fn create_dir(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::create_dir(path))
}

pub(crate) fn rename(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::rename(source, target))
}

pub(crate) fn remove_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::remove_file(path))
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || File::open(path)?.sync_all())
}

pub(crate) fn read_directory_bounded(
    path: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Vec<MetadataEntry>> {
    let mut iterator = metadata_operation(governor, context, || fs::read_dir(path))?;
    let mut entries = Vec::new();
    loop {
        let quantum = maximum
            .saturating_sub(entries.len())
            .saturating_add(1)
            .min(DIRECTORY_ENTRY_QUANTUM);
        let (chunk, finished) = read_directory_quantum(&mut iterator, quantum, governor, context)?;
        if entries
            .len()
            .checked_add(chunk.len())
            .is_none_or(|total| total > maximum)
        {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "storage directory entry limit exceeded",
            ));
        }
        entries.extend(chunk);
        if finished {
            return Ok(entries);
        }
    }
}

fn read_directory_quantum(
    iterator: &mut ReadDir,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(Vec<MetadataEntry>, bool)> {
    metadata_operation(governor, context, || {
        let mut entries = Vec::with_capacity(maximum);
        while entries.len() < maximum {
            let Some(entry) = iterator.next().transpose()? else {
                return Ok((entries, true));
            };
            entries.push(MetadataEntry {
                name: entry.file_name(),
                path: entry.path(),
                file_type: entry.file_type()?,
            });
        }
        Ok((entries, false))
    })
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use cognivium_resource_governor::{IoClass, IoGovernorConfig, IoRequest, WorkloadId};

    use super::*;

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 1,
            max_request_bytes: 1,
            max_queued_operations: 1,
            default_wait_millis: 1,
            ..IoGovernorConfig::default()
        })
        .unwrap()
    }

    #[test]
    fn directory_scan_is_bounded_and_yields_between_fixed_quanta() {
        for entries in [0usize, 1, 64, 65, 128, 129] {
            let directory = tempfile::tempdir().unwrap();
            for ordinal in 0..entries {
                fs::write(directory.path().join(format!("{ordinal:04}")), b"x").unwrap();
            }
            let governor = governor();
            let context = IoContext::maintenance();
            let observed =
                read_directory_bounded(directory.path(), entries, &governor, context).unwrap();
            assert_eq!(observed.len(), entries);
            assert!(observed.iter().all(|entry| entry.file_type.is_file()));
            let snapshot = governor.snapshot().unwrap();
            let expected_quanta = entries / DIRECTORY_ENTRY_QUANTUM + 1;
            let maintenance = &snapshot.classes[&IoClass::Maintenance];
            assert_eq!(
                maintenance.metadata_admitted_total,
                (1 + expected_quanta) as u64
            );
            assert_eq!(maintenance.completed_total, (1 + expected_quanta) as u64);
            assert_eq!(snapshot.inflight_operations, 0);
        }
    }

    #[test]
    fn directory_limit_and_admission_reject_without_namespace_mutation() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("first"), b"authority").unwrap();
        let governor = governor();
        let context = IoContext::maintenance();
        assert_eq!(
            read_directory_bounded(directory.path(), 0, &governor, context)
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );

        let held = governor
            .acquire_default(IoRequest::metadata(context.class, WorkloadId(99)))
            .unwrap();
        let error =
            create_dir(&directory.path().join("not-created"), &governor, context).unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert!(!directory.path().join("not-created").exists());
        drop(held);
        create_dir(
            &directory.path().join("created-after-retry"),
            &governor,
            context,
        )
        .unwrap();
        assert!(directory.path().join("created-after-retry").is_dir());
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
