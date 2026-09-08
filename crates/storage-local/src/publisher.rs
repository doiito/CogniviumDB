use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cognivium_common::{Result, StableError};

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

pub(crate) fn publish_immutable(directory: &Path, name: &str, bytes: &[u8]) -> Result<PathBuf> {
    let final_path = directory.join(name);
    if final_path.exists() {
        return Err(StableError::new(
            "STORAGE_CONFLICT",
            "immutable storage segment already exists",
        ));
    }
    let temporary = temporary_path(directory, name);
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(io_error)?;
        file.write_all(bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        fs::hard_link(&temporary, &final_path).map_err(io_error)?;
        fs::remove_file(&temporary).map_err(io_error)?;
        sync_directory(directory)?;
        Ok(final_path.clone())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

pub(crate) fn publish_manifest(directory: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = temporary_path(directory, "MANIFEST.json");
    let final_path = directory.join("MANIFEST.json");
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(io_error)?;
        file.write_all(bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        fs::rename(&temporary, final_path).map_err(io_error)?;
        sync_directory(directory)
    })();
    if result.is_err() {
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
