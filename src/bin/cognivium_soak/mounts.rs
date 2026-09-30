use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};

use crate::error::{AppError, Result};

const MAX_MOUNTINFO_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountEvidence {
    pub mount_point: PathBuf,
    pub major_minor: String,
    pub filesystem: String,
    pub source: String,
    pub read_only: bool,
}

pub fn for_path(path: &Path) -> Result<MountEvidence> {
    let text = read_bounded("/proc/self/mountinfo", MAX_MOUNTINFO_BYTES)?;
    let mut selected = None;
    for line in text.lines() {
        let parsed = parse_line(line)?;
        if path.starts_with(&parsed.mount_point)
            && selected.as_ref().is_none_or(|current: &MountEvidence| {
                parsed.mount_point.as_os_str().len() > current.mount_point.as_os_str().len()
            })
        {
            selected = Some(parsed);
        }
    }
    selected.ok_or_else(|| AppError::corrupt("path has no mountinfo entry"))
}

pub fn is_volatile(path: &Path) -> Result<bool> {
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return Ok(true);
    }
    Ok(matches!(
        for_path(path)?.filesystem.as_str(),
        "tmpfs" | "ramfs"
    ))
}

fn parse_line(line: &str) -> Result<MountEvidence> {
    let (left, right) = line
        .split_once(" - ")
        .ok_or_else(|| AppError::corrupt("mountinfo line has no separator"))?;
    let mut left_fields = left.split_ascii_whitespace();
    let _mount_id = required_field(left_fields.next(), "mount ID")?;
    let _parent_id = required_field(left_fields.next(), "parent mount ID")?;
    let major_minor = required_field(left_fields.next(), "device identity")?;
    let _root = required_field(left_fields.next(), "mount root")?;
    let mount_path = required_field(left_fields.next(), "mount point")?;
    let options = required_field(left_fields.next(), "mount options")?;
    let mut right_fields = right.split_ascii_whitespace();
    let filesystem = required_field(right_fields.next(), "filesystem")?;
    let source = required_field(right_fields.next(), "mount source")?;
    validate_major_minor(major_minor)?;
    let mount_point = decode_path(mount_path)?;
    let read_only = options
        .split(',')
        .find(|value| matches!(*value, "ro" | "rw"))
        .is_some_and(|value| value == "ro");
    Ok(MountEvidence {
        mount_point,
        major_minor: major_minor.to_owned(),
        filesystem: filesystem.to_owned(),
        source: decode_text(source)?,
        read_only,
    })
}

fn required_field<'a>(value: Option<&'a str>, name: &str) -> Result<&'a str> {
    value.ok_or_else(|| AppError::corrupt(format!("mountinfo {name} is missing")))
}

fn decode_text(value: &str) -> Result<String> {
    let path = decode_path(value)?;
    path.into_os_string()
        .into_string()
        .map_err(|_| AppError::corrupt("mountinfo text is not UTF-8"))
}

fn decode_path(value: &str) -> Result<PathBuf> {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' {
            if index + 3 >= bytes.len()
                || !bytes[index + 1..=index + 3]
                    .iter()
                    .all(|value| matches!(value, b'0'..=b'7'))
            {
                return Err(AppError::corrupt("mountinfo path escape is invalid"));
            }
            output.push(
                (bytes[index + 1] - b'0') * 64 + (bytes[index + 2] - b'0') * 8 + bytes[index + 3]
                    - b'0',
            );
            index += 4;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }
    Ok(PathBuf::from(std::ffi::OsString::from_vec(output)))
}

fn validate_major_minor(value: &str) -> Result<()> {
    let Some((major, minor)) = value.split_once(':') else {
        return Err(AppError::corrupt("mountinfo device identity is invalid"));
    };
    if major.is_empty()
        || minor.is_empty()
        || !major.bytes().all(|value| value.is_ascii_digit())
        || !minor.bytes().all(|value| value.is_ascii_digit())
    {
        return Err(AppError::corrupt("mountinfo device identity is invalid"));
    }
    Ok(())
}

fn read_bounded(path: &str, maximum: u64) -> Result<String> {
    let metadata = fs::metadata(path)
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("inspect {path}: {error}")))?;
    if metadata.len() > maximum {
        return Err(AppError::limit(format!("{path} exceeds its byte limit")));
    }
    let text = fs::read_to_string(path)
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("read {path}: {error}")))?;
    if text.len() as u64 > maximum {
        return Err(AppError::limit(format!("{path} exceeds its byte limit")));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_handles_kernel_escapes_and_selects_fields() {
        let parsed =
            parse_line("40 30 8:1 / /data\\040disk rw,nosuid - ext4 /dev/sda1 rw").unwrap();
        assert_eq!(parsed.mount_point, Path::new("/data disk"));
        assert_eq!(parsed.major_minor, "8:1");
        assert_eq!(parsed.filesystem, "ext4");
        assert_eq!(parsed.source, "/dev/sda1");
        assert!(!parsed.read_only);
        assert!(parse_line("invalid").is_err());
    }
}
