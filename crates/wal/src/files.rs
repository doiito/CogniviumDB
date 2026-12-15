use crate::model::{corrupt, io_error, limit};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::GovernedReader};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

pub(crate) const MANIFEST_NAME: &str = "MANIFEST.json";

pub(crate) fn parse_segment(name: &str) -> Result<Option<u64>> {
    if !name.starts_with("WAL-") {
        return Ok(None);
    }
    let id = name
        .strip_prefix("WAL-")
        .and_then(|value| value.strip_suffix(".log"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|id| *id > 0);
    match id {
        Some(id) if name == format!("WAL-{id:06}.log") => Ok(Some(id)),
        _ => Err(corrupt("invalid reserved WAL segment filename")),
    }
}

/// V4 encrypted segment names never overlap the plaintext `.log` namespace.
pub(crate) fn parse_encrypted_segment(name: &str) -> Result<Option<u64>> {
    if !name.starts_with("WAL-") {
        return Ok(None);
    }
    let id = name
        .strip_prefix("WAL-")
        .and_then(|value| value.strip_suffix(".enc"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|id| *id > 0);
    match id {
        Some(id) if name == format!("WAL-{id:06}.enc") => Ok(Some(id)),
        _ => Err(corrupt("invalid reserved encrypted WAL segment filename")),
    }
}

pub(crate) fn encrypted_segment_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("WAL-{id:06}.enc"))
}

pub(crate) fn parse_encrypted_witness(name: &str) -> Result<Option<u64>> {
    if !name.starts_with("WITNESS-") {
        return Ok(None);
    }
    let id = name
        .strip_prefix("WITNESS-")
        .and_then(|value| value.strip_suffix(".enc"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|id| *id > 0);
    match id {
        Some(id) if name == format!("WITNESS-{id:06}.enc") => Ok(Some(id)),
        _ => Err(corrupt("invalid reserved encrypted WAL witness filename")),
    }
}

pub(crate) fn encrypted_witness_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("WITNESS-{id:06}.enc"))
}

pub(crate) fn is_manifest_temporary(name: &str) -> bool {
    name == "MANIFEST.json.tmp"
        || name
            .strip_prefix(".MANIFEST.json.tmp-")
            .is_some_and(|tail| {
                !tail.is_empty()
                    && tail
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte == b'-')
            })
}

pub(crate) fn segment_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("WAL-{id:06}.log"))
}

pub(crate) fn read_bounded(
    file: &mut File,
    file_bytes: u64,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Vec<u8>> {
    if file_bytes > maximum as u64 {
        return Err(limit("WAL Manifest exceeds byte budget"));
    }
    let mut bytes = Vec::new();
    GovernedReader::new(file, governor.clone(), context)
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() > maximum {
        return Err(limit("WAL Manifest grew beyond byte budget"));
    }
    Ok(bytes)
}

pub(crate) fn temporary_path(directory: &Path) -> PathBuf {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    directory.join(format!(".MANIFEST.json.tmp-{}-{nanos}", std::process::id()))
}
