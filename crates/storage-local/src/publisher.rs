#[cfg(test)]
mod bench;
mod io;

use std::fs;
#[cfg(test)]
use std::fs::OpenOptions;
use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::metadata_io;
use crate::publication_faults::{FaultPoint, PublicationHooks};
use cognivium_common::publication::{PublicationAttempt, RecoveryFence};
use cognivium_common::{Result, StableError};
use cognivium_resource_governor::stream_io::{GovernedReader, GovernedWriter};
use cognivium_resource_governor::{DeviceIoGovernor, current_io_context};

#[derive(Debug)]
pub(crate) struct StagedImmutable {
    file: fs::File,
    temporary: PathBuf,
    final_path: PathBuf,
    committed: bool,
    governor: DeviceIoGovernor,
}

impl StagedImmutable {
    pub(crate) fn commit(mut self) -> Result<PathBuf> {
        let context = current_io_context();
        io::flush_and_sync(&mut self.file, &self.governor, context)?;
        io::link_no_replace(&self.temporary, &self.final_path, &self.governor, context)?;
        io::remove_file(&self.temporary, &self.governor, context)?;
        let directory = self
            .final_path
            .parent()
            .ok_or_else(|| StableError::new("IO_ERROR", "storage path has no parent"))?;
        io::sync_directory(directory, &self.governor, context)?;
        self.committed = true;
        Ok(self.final_path.clone())
    }
}

impl Read for StagedImmutable {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        GovernedReader::new(&mut self.file, self.governor.clone(), current_io_context())
            .read(buffer)
    }
}

impl Write for StagedImmutable {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        GovernedWriter::new(&mut self.file, self.governor.clone(), current_io_context())
            .write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
        GovernedWriter::new(&mut self.file, self.governor.clone(), current_io_context())
            .write_vectored(buffers)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl Seek for StagedImmutable {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

impl Drop for StagedImmutable {
    fn drop(&mut self) {
        if !self.committed {
            let _ = io::remove_file(&self.temporary, &self.governor, current_io_context());
        }
    }
}

pub(crate) fn next_generation(
    directory: &Path,
    start_generation: u64,
    maximum_entries: usize,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<u64> {
    let context = current_io_context();
    let mut maximum = start_generation;
    metadata_io::try_fold_directory_bounded(
        directory,
        maximum_entries,
        governor,
        context,
        memory,
        |entry| {
            let name = entry
                .name
                .into_string()
                .map_err(|_| StableError::new("STORAGE_CORRUPT", "non-UTF-8 storage file name"))?;
            if let Some(generation) = occupied_generation(&name) {
                maximum = maximum.max(generation);
            }
            Ok(())
        },
    )?;
    maximum
        .checked_add(1)
        .ok_or_else(|| StableError::new("STORAGE_LIMIT", "manifest generation exhausted"))
}

fn occupied_generation(name: &str) -> Option<u64> {
    let body = name
        .strip_prefix("BASE-")
        .or_else(|| name.strip_prefix("RUN-"))?;
    let (generation, suffix) = body.split_at_checked(20)?;
    if !generation.bytes().all(|byte| byte.is_ascii_digit())
        || !matches!(suffix.as_bytes().first(), Some(b'-' | b'.'))
    {
        return None;
    }
    generation.parse().ok()
}

pub(crate) fn base_name(generation: u64, ordinal: usize) -> String {
    format!("BASE-{generation:020}-{ordinal:04}.cvseg")
}

pub(crate) fn run_name(generation: u64, ordinal: usize) -> String {
    format!("RUN-{generation:020}-{ordinal:04}.cvdelta")
}

pub(crate) fn file_id(generation: u64, ordinal: usize) -> String {
    format!("{generation:020}-{ordinal:04}")
}

#[cfg(test)]
pub(crate) fn stage_immutable(directory: &Path, name: &str) -> Result<StagedImmutable> {
    stage_immutable_governed(directory, name, &DeviceIoGovernor::new(Default::default())?)
}

pub(crate) fn stage_immutable_governed(
    directory: &Path,
    name: &str,
    governor: &DeviceIoGovernor,
) -> Result<StagedImmutable> {
    let final_path = directory.join(name);
    let context = current_io_context();
    io::ensure_absent(&final_path, governor, context)?;
    let temporary = temporary_path(directory, name);
    let file = io::create_staged(&temporary, governor, context)?;
    Ok(StagedImmutable {
        file,
        temporary,
        final_path,
        committed: false,
        governor: governor.clone(),
    })
}

pub(crate) fn publish_manifest<'a>(
    directory: &Path,
    bytes: &[u8],
    fence: &'a RecoveryFence,
    hooks: &PublicationHooks,
    governor: &DeviceIoGovernor,
) -> Result<PublicationAttempt<'a>> {
    let temporary = temporary_path(directory, "MANIFEST.json");
    let final_path = directory.join("MANIFEST.json");
    let context = current_io_context();
    let result = (|| {
        let mut file = io::create_manifest(&temporary, governor, context)?;
        hooks.hit(FaultPoint::ManifestCreated)?;
        io::write_complete(&mut file, bytes, governor, context)?;
        hooks.hit(FaultPoint::ManifestWritten)?;
        hooks.hit(FaultPoint::BeforeFileSync)?;
        io::flush_and_sync(&mut file, governor, context)?;
        hooks.hit(FaultPoint::FileSynced)?;
        let mut attempt = fence.begin()?;
        hooks.hit(FaultPoint::BeforeReplace)?;
        io::rename(&temporary, &final_path, governor, context)?;
        attempt.directory_sync();
        hooks.hit(FaultPoint::ManifestReplaced)?;
        io::sync_directory(directory, governor, context)?;
        attempt.memory_install();
        hooks.hit(FaultPoint::DirectorySynced)?;
        Ok(attempt)
    })();
    if result.is_err() && fence.is_healthy() {
        let _ = io::remove_file(&temporary, governor, context);
    }
    result
}

fn temporary_path(directory: &Path, name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    directory.join(format!(".{name}.tmp-{}-{nonce}", std::process::id()))
}

pub(crate) fn sync_existing_file_governed(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
) -> Result<()> {
    io::sync_existing(path, governor, context)
}

pub(crate) fn sync_directory_governed(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
) -> Result<()> {
    io::sync_directory(directory, governor, context)
}

#[cfg(test)]
pub(crate) fn sync_directory(directory: &Path) -> Result<()> {
    OpenOptions::new()
        .read(true)
        .open(directory)
        .map_err(io_error)?
        .sync_all()
        .map_err(io_error)
}

#[cfg(test)]
fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

#[cfg(test)]
mod tests {
    use cognivium_resource_governor::{
        IoClass, IoContext, IoGovernorConfig, IoRequest, WorkloadId,
    };

    use super::*;

    fn tiny_governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 3,
            max_request_bytes: 3,
            max_queued_operations: 1,
            default_wait_millis: 1,
            ..IoGovernorConfig::default()
        })
        .unwrap()
    }

    fn directory_names(directory: &Path) -> Vec<String> {
        let mut names = fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    #[test]
    fn abandoned_staging_is_removed_without_publishing() {
        let directory = tempfile::tempdir().unwrap();
        let mut staged = stage_immutable(directory.path(), "BASE-test.cvseg").unwrap();
        staged.write_all(b"partial").unwrap();
        assert_eq!(directory_names(directory.path()).len(), 1);
        drop(staged);
        assert!(directory_names(directory.path()).is_empty());
    }

    #[test]
    fn publish_race_preserves_existing_file_and_cleans_staging() {
        let directory = tempfile::tempdir().unwrap();
        let name = "BASE-test.cvseg";
        let mut staged = stage_immutable(directory.path(), name).unwrap();
        staged.write_all(b"candidate").unwrap();
        fs::write(directory.path().join(name), b"authority").unwrap();
        assert_eq!(staged.commit().unwrap_err().code, "STORAGE_CONFLICT");
        assert_eq!(fs::read(directory.path().join(name)).unwrap(), b"authority");
        assert_eq!(directory_names(directory.path()), vec![name]);
    }

    #[test]
    fn governed_staging_accounts_chunked_data_and_every_durability_operation() {
        let directory = tempfile::tempdir().unwrap();
        let governor = tiny_governor();
        let _context = IoContext::maintenance().enter().unwrap();
        let name = "BASE-governed.cvseg";
        let mut staged = stage_immutable_governed(directory.path(), name, &governor).unwrap();
        staged.write_all(b"123456789").unwrap();
        staged.seek(SeekFrom::Start(0)).unwrap();
        let mut observed = [0; 9];
        staged.read_exact(&mut observed).unwrap();
        assert_eq!(&observed, b"123456789");
        let path = staged.commit().unwrap();
        assert_eq!(fs::read(path).unwrap(), observed);

        let snapshot = governor.snapshot().unwrap();
        let maintenance = &snapshot.classes[&IoClass::Maintenance];
        assert_eq!(maintenance.data_admitted_total, 6);
        assert_eq!(maintenance.metadata_admitted_total, 6);
        assert_eq!(maintenance.completed_bytes_total, 18);
        assert_eq!(maintenance.completed_total, 12);
        assert_eq!(maintenance.failed_total, 0);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn staging_admission_rejects_before_namespace_mutation_and_then_retries() {
        let directory = tempfile::tempdir().unwrap();
        let governor = tiny_governor();
        let context = IoContext::maintenance();
        let _scope = context.enter().unwrap();
        let held = governor
            .acquire_default(IoRequest::metadata(context.class, WorkloadId(99)))
            .unwrap();
        let error =
            stage_immutable_governed(directory.path(), "BASE-retry.cvseg", &governor).unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert!(directory_names(directory.path()).is_empty());
        drop(held);

        let staged =
            stage_immutable_governed(directory.path(), "BASE-retry.cvseg", &governor).unwrap();
        assert_eq!(directory_names(directory.path()).len(), 1);
        drop(staged);
        assert!(directory_names(directory.path()).is_empty());
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert!(snapshot.classes[&IoClass::Maintenance].timed_out_total >= 1);
    }

    #[test]
    fn governed_manifest_preserves_bytes_fence_and_workload_accounting() {
        let directory = tempfile::tempdir().unwrap();
        let governor = tiny_governor();
        let fence = RecoveryFence::default();
        let hooks = PublicationHooks::default();
        let _context = IoContext::maintenance().enter().unwrap();
        let bytes = b"governed manifest";
        let attempt = publish_manifest(directory.path(), bytes, &fence, &hooks, &governor).unwrap();
        attempt.complete();
        assert_eq!(
            fs::read(directory.path().join("MANIFEST.json")).unwrap(),
            bytes
        );
        assert!(fence.is_healthy());

        let snapshot = governor.snapshot().unwrap();
        let maintenance = &snapshot.classes[&IoClass::Maintenance];
        assert_eq!(maintenance.data_admitted_total, 6);
        assert_eq!(maintenance.metadata_admitted_total, 4);
        assert_eq!(maintenance.completed_bytes_total, bytes.len() as u64);
        assert_eq!(maintenance.failed_total, 0);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn next_generation_scans_once_and_jumps_over_all_observed_orphans() {
        let directory = tempfile::tempdir().unwrap();
        let start = 7u64;
        for offset in 1..=130u64 {
            fs::write(
                directory
                    .path()
                    .join(format!("BASE-{:020}-0000.cvseg", start + offset)),
                b"orphan",
            )
            .unwrap();
        }
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory =
            metadata_io::MetadataMemoryPool::new(cognivium_common::SharedMemoryBudget::new(
                metadata_io::required_collection_memory_bytes(131).unwrap(),
            ));
        let _context = IoContext::maintenance().enter().unwrap();
        assert_eq!(
            next_generation(directory.path(), start, 131, &governor, &memory).unwrap(),
            138
        );
        assert_eq!(memory.usage().used, 0);
        assert!(memory.usage().peak > 0);
        assert!(memory.usage().peak < metadata_io::required_collection_memory_bytes(131).unwrap());
        let snapshot = governor.snapshot().unwrap();
        let maintenance = &snapshot.classes[&IoClass::Maintenance];
        assert_eq!(maintenance.metadata_admitted_total, 4);
        assert_eq!(maintenance.completed_total, 4);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
