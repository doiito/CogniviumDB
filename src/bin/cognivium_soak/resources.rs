use std::fs;
use std::path::Path;

use cognivium_soak_certification::ResourceObservation;

use crate::error::{AppError, Result};

const MAX_INVENTORY_ENTRIES: u64 = 10_000_000;
const MAX_INVENTORY_DEPTH: usize = 64;

#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessIo {
    logical_read: u64,
    logical_write: u64,
    backend_read: u64,
    backend_write: u64,
}

impl ProcessIo {
    pub fn capture() -> Result<Self> {
        let text = fs::read_to_string("/proc/self/io")
            .map_err(|error| AppError::new("SOAK_RESOURCE_IO", error.to_string()))?;
        Ok(Self {
            logical_read: field(&text, "rchar:")?,
            logical_write: field(&text, "wchar:")?,
            backend_read: field(&text, "read_bytes:")?,
            backend_write: field(&text, "write_bytes:")?,
        })
    }
}

pub fn observe(
    before: ProcessIo,
    control_root: &Path,
    database_root: &Path,
) -> Result<ResourceObservation> {
    let after = ProcessIo::capture()?;
    Ok(ResourceObservation {
        peak_rss_bytes: peak_rss_bytes()?,
        database_bytes: directory_bytes(database_root)?,
        control_bytes: directory_bytes(control_root)?,
        wal_bytes: optional_directory_bytes(&database_root.join("wal"))?,
        artifact_bytes: optional_directory_bytes(&database_root.join("index-artifacts"))?,
        maintenance_debt_bytes: 0,
        logical_read_bytes: checked_delta(after.logical_read, before.logical_read, "logical read")?,
        logical_write_bytes: checked_delta(
            after.logical_write,
            before.logical_write,
            "logical write",
        )?,
        backend_read_bytes: checked_delta(after.backend_read, before.backend_read, "backend read")?,
        backend_write_bytes: checked_delta(
            after.backend_write,
            before.backend_write,
            "backend write",
        )?,
        // /proc/self/io reports process storage I/O, not trustworthy leaf-device
        // physical bytes. A later environment provider must populate these.
        physical_read_bytes: 0,
        physical_write_bytes: 0,
    })
}

pub fn directory_bytes(root: &Path) -> Result<u64> {
    let metadata = fs::symlink_metadata(root).map_err(|error| {
        AppError::new(
            "SOAK_RESOURCE_IO",
            format!("inspect {}: {error}", root.display()),
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(AppError::corrupt(format!(
            "resource root {} is not a real directory",
            root.display()
        )));
    }
    let mut pending = vec![(root.to_path_buf(), 0_usize)];
    let mut entries = 0_u64;
    let mut bytes = 0_u64;
    while let Some((directory, depth)) = pending.pop() {
        if depth > MAX_INVENTORY_DEPTH {
            return Err(AppError::limit("resource inventory depth exceeds 64"));
        }
        for entry in fs::read_dir(&directory).map_err(|error| {
            AppError::new(
                "SOAK_RESOURCE_IO",
                format!("read {}: {error}", directory.display()),
            )
        })? {
            let entry =
                entry.map_err(|error| AppError::new("SOAK_RESOURCE_IO", error.to_string()))?;
            entries = entries
                .checked_add(1)
                .ok_or_else(|| AppError::limit("resource inventory count overflows"))?;
            if entries > MAX_INVENTORY_ENTRIES {
                return Err(AppError::limit(
                    "resource inventory exceeds 10,000,000 entries",
                ));
            }
            let metadata = entry.metadata().map_err(|error| {
                AppError::new(
                    "SOAK_RESOURCE_IO",
                    format!("inspect {}: {error}", entry.path().display()),
                )
            })?;
            let file_type = entry.file_type().map_err(|error| {
                AppError::new(
                    "SOAK_RESOURCE_IO",
                    format!("inspect {}: {error}", entry.path().display()),
                )
            })?;
            if file_type.is_symlink() {
                return Err(AppError::corrupt(format!(
                    "resource inventory contains symbolic link {}",
                    entry.path().display()
                )));
            }
            if file_type.is_dir() {
                pending.push((entry.path(), depth + 1));
            } else if file_type.is_file() {
                bytes = bytes
                    .checked_add(metadata.len())
                    .ok_or_else(|| AppError::limit("resource byte count overflows"))?;
            } else {
                return Err(AppError::corrupt(format!(
                    "resource inventory contains special file {}",
                    entry.path().display()
                )));
            }
        }
    }
    Ok(bytes)
}

fn optional_directory_bytes(path: &Path) -> Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(_) => directory_bytes(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(AppError::new("SOAK_RESOURCE_IO", error.to_string())),
    }
}

fn peak_rss_bytes() -> Result<u64> {
    let text = fs::read_to_string("/proc/self/status")
        .map_err(|error| AppError::new("SOAK_RESOURCE_IO", error.to_string()))?;
    let line = text
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .ok_or_else(|| AppError::corrupt("process status has no VmHWM"))?;
    let mut fields = line.split_ascii_whitespace();
    if fields.next() != Some("VmHWM:") {
        return Err(AppError::corrupt("process VmHWM field is invalid"));
    }
    let kib = fields
        .next()
        .ok_or_else(|| AppError::corrupt("process VmHWM value is missing"))?
        .parse::<u64>()
        .map_err(|_| AppError::corrupt("process VmHWM value is invalid"))?;
    if fields.next() != Some("kB") || fields.next().is_some() {
        return Err(AppError::corrupt("process VmHWM unit is invalid"));
    }
    kib.checked_mul(1_024)
        .ok_or_else(|| AppError::limit("process VmHWM overflows"))
}

fn field(text: &str, name: &str) -> Result<u64> {
    let value = text
        .lines()
        .find_map(|line| line.strip_prefix(name))
        .ok_or_else(|| AppError::corrupt(format!("process I/O field {name} is missing")))?;
    value
        .trim()
        .parse::<u64>()
        .map_err(|_| AppError::corrupt(format!("process I/O field {name} is invalid")))
}

fn checked_delta(after: u64, before: u64, name: &str) -> Result<u64> {
    after
        .checked_sub(before)
        .ok_or_else(|| AppError::corrupt(format!("process {name} counter regressed")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_counters_and_peak_rss_are_available_on_linux() {
        let before = ProcessIo::capture().unwrap();
        let after = ProcessIo::capture().unwrap();
        assert!(after.logical_read >= before.logical_read);
        assert!(peak_rss_bytes().unwrap() > 0);
    }
}
