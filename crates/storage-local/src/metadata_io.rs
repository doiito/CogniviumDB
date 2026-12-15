//! Device-governed filesystem metadata operations shared by storage-local.
#[cfg(test)]
mod bench;

use std::ffi::OsString;
use std::fs::{self, File, FileType, Metadata, ReadDir};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};
use cognivium_resource_governor::stream_io::{metadata_operation, metadata_result_operation};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

pub(crate) const DIRECTORY_ENTRY_QUANTUM: usize = 64;
pub(crate) const MAX_DIRECTORY_ENTRY_NAME_BYTES: usize = 255;
const ALLOCATION_OVERHEAD_BYTES: usize = 4 * std::mem::size_of::<usize>();

#[derive(Debug)]
pub(crate) struct MetadataEntry {
    pub(crate) name: OsString,
    pub(crate) file_type: FileType,
}

#[derive(Debug)]
pub(crate) struct MetadataEntries {
    entries: Vec<MetadataEntry>,
    _reservation: MemoryReservation,
}

impl MetadataEntries {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &MetadataEntry> {
        self.entries.iter()
    }

    pub(crate) fn sort_by_name(&mut self) {
        self.entries
            .sort_by(|left, right| left.name.cmp(&right.name));
    }
}

pub(crate) struct MetadataEntriesIntoIter {
    entries: std::vec::IntoIter<MetadataEntry>,
    _reservation: MemoryReservation,
}

impl Iterator for MetadataEntriesIntoIter {
    type Item = MetadataEntry;

    fn next(&mut self) -> Option<Self::Item> {
        self.entries.next()
    }
}

impl IntoIterator for MetadataEntries {
    type Item = MetadataEntry;
    type IntoIter = MetadataEntriesIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        MetadataEntriesIntoIter {
            entries: self.entries.into_iter(),
            _reservation: self._reservation,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct MetadataMemoryPool {
    budget: SharedMemoryBudget,
    rejections: Arc<AtomicU64>,
}

impl MetadataMemoryPool {
    pub(crate) fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn usage(&self) -> MemoryUsage {
        self.budget.usage()
    }

    pub(crate) fn limit(&self) -> usize {
        self.budget.usage().limit
    }

    pub(crate) fn rejections(&self) -> u64 {
        self.rejections.load(Ordering::Relaxed)
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        self.budget.reserve(bytes).map_err(|_| {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            StableError {
                code: "STORAGE_METADATA_MEMORY".into(),
                message: "storage metadata scan memory budget exhausted".into(),
                retryable: true,
            }
        })
    }

    fn allocation_error(&self) -> StableError {
        self.rejections.fetch_add(1, Ordering::Relaxed);
        StableError {
            code: "STORAGE_METADATA_MEMORY".into(),
            message: "storage metadata entry allocation failed".into(),
            retryable: true,
        }
    }
}

pub(crate) fn required_collection_memory_bytes(maximum: usize) -> Option<usize> {
    let collection = retained_collection_memory_bytes(maximum)?;
    let quantum = chunk_memory_bytes(DIRECTORY_ENTRY_QUANTUM)?;
    collection.checked_add(quantum)
}

fn retained_collection_memory_bytes(maximum: usize) -> Option<usize> {
    maximum
        .checked_mul(retained_per_entry_bytes()?)
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<MetadataEntries>()))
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

/// Query the borrowed original backing under this operation's metadata budget.
pub(crate) fn physical_metadata(
    input: &dyn cognivium_common::positioned_io::PositionedRead,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Metadata> {
    metadata_operation(governor, context, || input.physical_metadata())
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

/// Atomic no-overwrite move; unsupported platforms never emulate with rename.
pub(crate) fn rename_no_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_result_operation(governor, context, || {
        #[cfg(target_os = "linux")]
        {
            rustix::fs::renameat_with(
                rustix::fs::CWD,
                source,
                rustix::fs::CWD,
                target,
                rustix::fs::RenameFlags::NOREPLACE,
            )
            .map_err(|error| io_error(std::io::Error::from_raw_os_error(error.raw_os_error())))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (source, target);
            Err(StableError::new(
                "STORAGE_RECLAIM_UNSUPPORTED",
                "atomic no-overwrite move is unavailable",
            ))
        }
    })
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

pub(crate) fn collect_directory_bounded(
    path: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &MetadataMemoryPool,
) -> Result<MetadataEntries> {
    let retained = retained_collection_memory_bytes(maximum)
        .ok_or_else(|| limit("storage metadata memory estimate overflow"))?;
    let reservation = memory.reserve(retained)?;
    let mut iterator = metadata_operation(governor, context, || fs::read_dir(path))?;
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(maximum)
        .map_err(|_| memory.allocation_error())?;
    loop {
        let quantum = maximum
            .saturating_sub(entries.len())
            .saturating_add(1)
            .min(DIRECTORY_ENTRY_QUANTUM);
        let chunk_reservation = memory.reserve(
            chunk_memory_bytes(quantum)
                .ok_or_else(|| limit("storage metadata chunk memory estimate overflow"))?,
        )?;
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
        drop(chunk_reservation);
        if finished {
            return Ok(MetadataEntries {
                entries,
                _reservation: reservation,
            });
        }
    }
}

pub(crate) fn try_fold_directory_bounded(
    path: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &MetadataMemoryPool,
    mut visitor: impl FnMut(MetadataEntry) -> Result<()>,
) -> Result<()> {
    let mut iterator = metadata_operation(governor, context, || fs::read_dir(path))?;
    let mut observed = 0usize;
    loop {
        let quantum = maximum
            .saturating_sub(observed)
            .saturating_add(1)
            .min(DIRECTORY_ENTRY_QUANTUM);
        let reservation = memory.reserve(
            chunk_memory_bytes(quantum)
                .ok_or_else(|| limit("storage metadata chunk memory estimate overflow"))?,
        )?;
        let (chunk, finished) = read_directory_quantum(&mut iterator, quantum, governor, context)?;
        if observed
            .checked_add(chunk.len())
            .is_none_or(|total| total > maximum)
        {
            return Err(limit("storage directory entry limit exceeded"));
        }
        observed += chunk.len();
        for entry in chunk {
            visitor(entry)?;
        }
        drop(reservation);
        if finished {
            return Ok(());
        }
    }
}

pub(crate) struct DirectoryScanWork {
    _memory: MemoryReservation,
}

impl DirectoryScanWork {
    pub(crate) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        let bytes = chunk_memory_bytes(DIRECTORY_ENTRY_QUANTUM)
            .ok_or_else(|| limit("storage metadata chunk memory estimate overflow"))?;
        Ok(Self {
            _memory: memory.reserve(bytes)?,
        })
    }
}

/// The caller's original fee remains held across every sequential quantum.
pub(crate) fn try_fold_directory_prepaid(
    path: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    _work: &DirectoryScanWork,
    mut visitor: impl FnMut(MetadataEntry) -> Result<()>,
) -> Result<()> {
    let mut iterator = metadata_operation(governor, context, || fs::read_dir(path))?;
    let mut observed = 0usize;
    loop {
        let quantum = maximum
            .saturating_sub(observed)
            .saturating_add(1)
            .min(DIRECTORY_ENTRY_QUANTUM);
        let (chunk, finished) = read_directory_quantum(&mut iterator, quantum, governor, context)?;
        observed = observed
            .checked_add(chunk.len())
            .ok_or_else(|| limit("storage directory count overflow"))?;
        if observed > maximum {
            return Err(limit("storage directory entry limit exceeded"));
        }
        for entry in chunk {
            visitor(entry)?;
        }
        if finished {
            return Ok(());
        }
    }
}

fn read_directory_quantum(
    iterator: &mut ReadDir,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(Vec<MetadataEntry>, bool)> {
    let result = metadata_operation(governor, context, || {
        let mut entries = Vec::with_capacity(maximum);
        while entries.len() < maximum {
            let Some(entry) = iterator.next().transpose()? else {
                return Ok((entries, true));
            };
            let name = entry.file_name();
            entries.push(MetadataEntry {
                name,
                file_type: entry.file_type()?,
            });
        }
        Ok((entries, false))
    })?;
    for entry in &result.0 {
        validate_entry_name(&entry.name)?;
    }
    Ok(result)
}

fn validate_entry_name(name: &std::ffi::OsStr) -> Result<()> {
    if name.as_encoded_bytes().len() > MAX_DIRECTORY_ENTRY_NAME_BYTES {
        return Err(limit(
            "storage directory entry name exceeds the supported limit",
        ));
    }
    Ok(())
}

fn chunk_memory_bytes(entries: usize) -> Option<usize> {
    entries.checked_mul(retained_per_entry_bytes()?)
}

fn retained_per_entry_bytes() -> Option<usize> {
    std::mem::size_of::<MetadataEntry>()
        .checked_add(MAX_DIRECTORY_ENTRY_NAME_BYTES)
        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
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

    fn memory(maximum: usize) -> MetadataMemoryPool {
        MetadataMemoryPool::new(SharedMemoryBudget::new(
            required_collection_memory_bytes(maximum).unwrap(),
        ))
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
            let memory = memory(entries);
            let observed =
                collect_directory_bounded(directory.path(), entries, &governor, context, &memory)
                    .unwrap();
            assert_eq!(observed.len(), entries);
            assert!(observed.iter().all(|entry| entry.file_type.is_file()));
            assert_eq!(
                memory.usage().used,
                retained_collection_memory_bytes(entries).unwrap()
            );
            assert!(memory.usage().peak > retained_collection_memory_bytes(entries).unwrap());
            assert!(memory.usage().peak <= required_collection_memory_bytes(entries).unwrap());
            drop(observed);
            assert_eq!(memory.usage().used, 0);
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
        let memory = memory(0);
        assert_eq!(
            collect_directory_bounded(directory.path(), 0, &governor, context, &memory,)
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

    #[test]
    fn streaming_scan_memory_is_constant_and_released_on_success_and_error() {
        let directory = tempfile::tempdir().unwrap();
        for ordinal in 0..4_096 {
            fs::write(directory.path().join(format!("{ordinal:04}")), b"x").unwrap();
        }
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let context = IoContext::maintenance();
        let stream_limit = chunk_memory_bytes(DIRECTORY_ENTRY_QUANTUM).unwrap();
        let memory = MetadataMemoryPool::new(SharedMemoryBudget::new(stream_limit));
        let mut observed = 0usize;
        try_fold_directory_bounded(directory.path(), 4_096, &governor, context, &memory, |_| {
            observed += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(observed, 4_096);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(memory.usage().peak, stream_limit);
        assert!(memory.usage().peak < required_collection_memory_bytes(4_096).unwrap());

        let visitor_error = try_fold_directory_bounded(
            directory.path(),
            4_096,
            &governor,
            context,
            &memory,
            |_| Err(StableError::new("VISITOR_STOP", "stop")),
        )
        .unwrap_err();
        assert_eq!(visitor_error.code, "VISITOR_STOP");
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn metadata_memory_rejection_is_retryable_and_does_not_leak() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("entry"), b"x").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let context = IoContext::maintenance();
        let stream_limit = chunk_memory_bytes(DIRECTORY_ENTRY_QUANTUM).unwrap();
        let memory = MetadataMemoryPool::new(SharedMemoryBudget::new(stream_limit));
        let held = memory.budget.reserve(stream_limit).unwrap();
        let error = try_fold_directory_bounded(
            directory.path(),
            1,
            &governor,
            context,
            &memory,
            |_| Ok(()),
        )
        .unwrap_err();
        assert_eq!(error.code, "STORAGE_METADATA_MEMORY");
        assert!(error.retryable);
        assert_eq!(memory.rejections(), 1);
        drop(held);

        let mut observed = 0;
        try_fold_directory_bounded(directory.path(), 1, &governor, context, &memory, |_| {
            observed += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(observed, 1);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn directory_entry_name_limit_is_architecture_independent() {
        let accepted = OsString::from("x".repeat(MAX_DIRECTORY_ENTRY_NAME_BYTES));
        let rejected = OsString::from("x".repeat(MAX_DIRECTORY_ENTRY_NAME_BYTES + 1));
        validate_entry_name(&accepted).unwrap();
        assert_eq!(
            validate_entry_name(&rejected).unwrap_err().code,
            "STORAGE_LIMIT"
        );
    }

    #[test]
    fn streaming_and_collection_match_at_every_quantum_boundary() {
        for entries in [0usize, 1, 64, 65, 128, 129] {
            let directory = tempfile::tempdir().unwrap();
            for ordinal in 0..entries {
                fs::write(directory.path().join(format!("{ordinal:04}")), b"x").unwrap();
            }
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let context = IoContext::maintenance();
            let memory = memory(entries);
            let collected =
                collect_directory_bounded(directory.path(), entries, &governor, context, &memory)
                    .unwrap();
            let mut expected = collected
                .into_iter()
                .map(|entry| entry.name)
                .collect::<Vec<_>>();
            expected.sort();
            let mut streamed = Vec::new();
            try_fold_directory_bounded(
                directory.path(),
                entries,
                &governor,
                context,
                &memory,
                |entry| {
                    streamed.push(entry.name);
                    Ok(())
                },
            )
            .unwrap();
            streamed.sort();
            assert_eq!(streamed, expected);
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn visitor_panic_releases_the_stream_quantum() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("entry"), b"x").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let context = IoContext::maintenance();
        let stream_limit = chunk_memory_bytes(DIRECTORY_ENTRY_QUANTUM).unwrap();
        let memory = MetadataMemoryPool::new(SharedMemoryBudget::new(stream_limit));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = try_fold_directory_bounded(
                directory.path(),
                1,
                &governor,
                context,
                &memory,
                |_| -> Result<()> { panic!("visitor panic") },
            );
        }));
        assert!(result.is_err());
        assert_eq!(memory.usage().used, 0);
    }
}
