use std::fs::{self, OpenOptions};
use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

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
    governor: Option<DeviceIoGovernor>,
}

impl StagedImmutable {
    pub(crate) fn commit(mut self) -> Result<PathBuf> {
        self.file.flush().map_err(io_error)?;
        self.file.sync_all().map_err(io_error)?;
        link_no_replace(&self.temporary, &self.final_path)?;
        fs::remove_file(&self.temporary).map_err(io_error)?;
        let directory = self
            .final_path
            .parent()
            .ok_or_else(|| StableError::new("IO_ERROR", "storage path has no parent"))?;
        sync_directory(directory)?;
        self.committed = true;
        Ok(self.final_path.clone())
    }
}

impl Read for StagedImmutable {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match &self.governor {
            Some(governor) => {
                GovernedReader::new(&mut self.file, governor.clone(), current_io_context())
                    .read(buffer)
            }
            None => self.file.read(buffer),
        }
    }
}

impl Write for StagedImmutable {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match &self.governor {
            Some(governor) => {
                GovernedWriter::new(&mut self.file, governor.clone(), current_io_context())
                    .write(buffer)
            }
            None => self.file.write(buffer),
        }
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
        match &self.governor {
            Some(governor) => {
                GovernedWriter::new(&mut self.file, governor.clone(), current_io_context())
                    .write_vectored(buffers)
            }
            None => self.file.write_vectored(buffers),
        }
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
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

pub(crate) fn next_generation(directory: &Path, start_generation: u64) -> Result<u64> {
    let mut generation = start_generation;
    loop {
        generation = generation
            .checked_add(1)
            .ok_or_else(|| StableError::new("STORAGE_LIMIT", "manifest generation exhausted"))?;
        let token = format!("{generation:020}");
        let mut occupied = false;
        for entry in fs::read_dir(directory).map_err(io_error)? {
            let name = entry
                .map_err(io_error)?
                .file_name()
                .into_string()
                .map_err(|_| StableError::new("STORAGE_CORRUPT", "non-UTF-8 storage file name"))?;
            if name == format!("BASE-{token}.cvseg")
                || name.starts_with(&format!("BASE-{token}-"))
                || name.starts_with(&format!("RUN-{token}-"))
            {
                occupied = true;
                break;
            }
        }
        if !occupied {
            return Ok(generation);
        }
    }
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
    stage_immutable_with_governor(directory, name, None)
}

pub(crate) fn stage_immutable_governed(
    directory: &Path,
    name: &str,
    governor: &DeviceIoGovernor,
) -> Result<StagedImmutable> {
    stage_immutable_with_governor(directory, name, Some(governor.clone()))
}

fn stage_immutable_with_governor(
    directory: &Path,
    name: &str,
    governor: Option<DeviceIoGovernor>,
) -> Result<StagedImmutable> {
    let final_path = directory.join(name);
    if final_path.exists() {
        return Err(StableError::new(
            "STORAGE_CONFLICT",
            "immutable storage segment already exists",
        ));
    }
    let temporary = temporary_path(directory, name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(io_error)?;
    Ok(StagedImmutable {
        file,
        temporary,
        final_path,
        committed: false,
        governor,
    })
}

pub(crate) fn publish_manifest<'a>(
    directory: &Path,
    bytes: &[u8],
    fence: &'a RecoveryFence,
    hooks: &PublicationHooks,
) -> Result<PublicationAttempt<'a>> {
    let temporary = temporary_path(directory, "MANIFEST.json");
    let final_path = directory.join("MANIFEST.json");
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(io_error)?;
        hooks.hit(FaultPoint::ManifestCreated)?;
        file.write_all(bytes).map_err(io_error)?;
        hooks.hit(FaultPoint::ManifestWritten)?;
        hooks.hit(FaultPoint::BeforeFileSync)?;
        file.sync_all().map_err(io_error)?;
        hooks.hit(FaultPoint::FileSynced)?;
        let mut attempt = fence.begin()?;
        hooks.hit(FaultPoint::BeforeReplace)?;
        fs::rename(&temporary, final_path).map_err(io_error)?;
        attempt.directory_sync();
        hooks.hit(FaultPoint::ManifestReplaced)?;
        sync_directory(directory)?;
        attempt.memory_install();
        hooks.hit(FaultPoint::DirectorySynced)?;
        Ok(attempt)
    })();
    if result.is_err() && fence.is_healthy() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn temporary_path(directory: &Path, name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    directory.join(format!(".{name}.tmp-{}-{nonce}", std::process::id()))
}

fn link_no_replace(source: &Path, target: &Path) -> Result<()> {
    fs::hard_link(source, target).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            StableError::new(
                "STORAGE_CONFLICT",
                "immutable storage segment already exists",
            )
        } else {
            io_error(error)
        }
    })
}

pub(crate) fn sync_directory(directory: &Path) -> Result<()> {
    OpenOptions::new()
        .read(true)
        .open(directory)
        .map_err(io_error)?
        .sync_all()
        .map_err(io_error)
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
