use std::fs::{self, File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheDigest {
    pub digest: String,
    pub files: u64,
    pub bytes: u64,
}

pub fn admit_empty_persistent_root(root: &Path, report: &Path) -> Result<String, String> {
    if !root.is_absolute() || !report.is_absolute() {
        return Err("soak root and report must be absolute".to_owned());
    }
    if root.exists() {
        let metadata =
            fs::symlink_metadata(root).map_err(|error| format!("inspect soak root: {error}"))?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err("soak root must be a real directory".to_owned());
        }
    } else {
        fs::create_dir(root).map_err(|error| format!("create exclusive soak root: {error}"))?;
    }
    let canonical = root
        .canonicalize()
        .map_err(|error| format!("canonicalize soak root: {error}"))?;
    if canonical != root || root.starts_with("/tmp") || root.starts_with("/dev/shm") {
        return Err("soak root must be canonical persistent storage".to_owned());
    }
    if report != root.join("report/FINAL.json") {
        return Err("report must be the soak root report/FINAL.json".to_owned());
    }
    let filesystem = command("stat", &["-f", "--format=%T", path_text(root)?])?;
    if matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err("soak root must not use a memory filesystem".to_owned());
    }
    if fs::read_dir(root)
        .map_err(|error| format!("read soak root: {error}"))?
        .next()
        .is_some()
    {
        return Err("soak root must be empty".to_owned());
    }
    Ok(filesystem)
}

pub fn cache_digest(root: &Path) -> Result<CacheDigest, String> {
    let mut members = Vec::new();
    collect_files(root, root, &mut members)?;
    members.sort();
    if members.len() > 64 {
        return Err("OIDC cache member limit exceeded".to_owned());
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-oidc-soak-cache-v1\0");
    let mut bytes = 0_u64;
    for relative in &members {
        let path = root.join(relative);
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("inspect cache member: {error}"))?;
        if !metadata.file_type().is_file() || metadata.len() > 2 * 1024 * 1024 {
            return Err("OIDC cache member type or size is invalid".to_owned());
        }
        bytes = bytes
            .checked_add(metadata.len())
            .ok_or_else(|| "OIDC cache bytes overflow".to_owned())?;
        if bytes > 8 * 1024 * 1024 {
            return Err("OIDC cache tree exceeds byte limit".to_owned());
        }
        let name = relative
            .to_str()
            .ok_or_else(|| "OIDC cache member is not UTF-8".to_owned())?;
        let content = bounded_bytes(&path, 2 * 1024 * 1024)?;
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(content.len() as u64).to_le_bytes());
        hasher.update(&content);
    }
    Ok(CacheDigest {
        digest: hex(hasher.finalize().as_bytes()),
        files: u64::try_from(members.len()).map_err(|error| error.to_string())?,
        bytes,
    })
}

pub fn publish_new(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "published file has no parent".to_owned())?;
    let staging = parent.join(format!(
        ".{}.{}.pending",
        path.file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| "published filename is invalid".to_owned())?,
        std::process::id()
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staging)
        .map_err(|error| format!("create staging evidence: {error}"))?;
    file.write_all(bytes)
        .map_err(|error| format!("write staging evidence: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("sync staging evidence: {error}"))?;
    drop(file);
    let reread = bounded_bytes(&staging, 1024 * 1024)?;
    if reread != bytes {
        return Err("staging evidence readback differs".to_owned());
    }
    fs::hard_link(&staging, path).map_err(|error| format!("install evidence: {error}"))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| format!("sync evidence directory: {error}"))?;
    fs::remove_file(&staging).map_err(|error| format!("remove evidence staging: {error}"))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| format!("sync evidence cleanup: {error}"))
}

pub fn bounded_bytes(path: &Path, maximum: u64) -> Result<Vec<u8>, String> {
    let mut output = Vec::new();
    File::open(path)
        .map_err(|error| format!("open bounded file: {error}"))?
        .take(maximum.saturating_add(1))
        .read_to_end(&mut output)
        .map_err(|error| format!("read bounded file: {error}"))?;
    if u64::try_from(output.len()).map_err(|error| error.to_string())? > maximum {
        return Err("bounded file exceeds limit".to_owned());
    }
    Ok(output)
}

pub fn unix_millis() -> Result<u64, String> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "wall clock precedes Unix epoch".to_owned())?
        .as_millis();
    u64::try_from(millis).map_err(|_| "wall clock milliseconds overflow".to_owned())
}

pub fn uptime_millis() -> Result<u64, String> {
    let text = fs::read_to_string("/proc/uptime").map_err(|error| error.to_string())?;
    let value = text
        .split_whitespace()
        .next()
        .ok_or_else(|| "uptime field is missing".to_owned())?;
    decimal_seconds_millis(value)
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(output, "{byte:02x}").expect("write hexadecimal string");
    }
    output
}

pub fn command(program: &str, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .map_err(|error| format!("run {program}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{program} failed"));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_owned())
        .map_err(|_| format!("{program} output is not UTF-8"))
}

pub fn ensure_private_tree(root: &Path) -> Result<(), String> {
    let root_metadata = fs::symlink_metadata(root).map_err(|error| error.to_string())?;
    if !root_metadata.is_dir()
        || root_metadata.file_type().is_symlink()
        || root_metadata.permissions().mode() & 0o077 != 0
    {
        return Err("soak root is not a private real directory".to_owned());
    }
    reject_links(root)
}

fn reject_links(root: &Path) -> Result<(), String> {
    for entry in fs::read_dir(root).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let metadata = fs::symlink_metadata(entry.path()).map_err(|error| error.to_string())?;
        if metadata.file_type().is_symlink() {
            return Err("soak evidence contains a symbolic link".to_owned());
        }
        if metadata.is_dir() {
            reject_links(&entry.path())?;
        } else if !metadata.is_file() {
            return Err("soak evidence contains a special file".to_owned());
        }
    }
    Ok(())
}

fn collect_files(root: &Path, current: &Path, output: &mut Vec<PathBuf>) -> Result<(), String> {
    if !current.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(current).map_err(|error| format!("read cache tree: {error}"))? {
        let entry = entry.map_err(|error| format!("read cache entry: {error}"))?;
        let metadata = fs::symlink_metadata(entry.path())
            .map_err(|error| format!("inspect cache entry: {error}"))?;
        if metadata.file_type().is_symlink() {
            return Err("OIDC cache contains a symbolic link".to_owned());
        }
        if metadata.is_dir() {
            collect_files(root, &entry.path(), output)?;
        } else if metadata.is_file() {
            output.push(
                entry
                    .path()
                    .strip_prefix(root)
                    .map_err(|_| "cache member escaped root".to_owned())?
                    .to_owned(),
            );
        } else {
            return Err("OIDC cache contains a special file".to_owned());
        }
    }
    Ok(())
}

fn path_text(path: &Path) -> Result<&str, String> {
    path.to_str().ok_or_else(|| "path is not UTF-8".to_owned())
}

fn decimal_seconds_millis(value: &str) -> Result<u64, String> {
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    let seconds = seconds
        .parse::<u64>()
        .map_err(|_| "uptime seconds are invalid".to_owned())?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("uptime fraction is invalid".to_owned());
    }
    let mut padded = fraction.bytes().take(3).collect::<Vec<_>>();
    while padded.len() < 3 {
        padded.push(b'0');
    }
    let fraction = std::str::from_utf8(&padded)
        .map_err(|_| "uptime fraction is invalid".to_owned())?
        .parse::<u64>()
        .map_err(|_| "uptime fraction is invalid".to_owned())?;
    seconds
        .checked_mul(1_000)
        .and_then(|value| value.checked_add(fraction))
        .ok_or_else(|| "uptime milliseconds overflow".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uptime_parser_is_exact_and_closed() {
        assert_eq!(decimal_seconds_millis("7"), Ok(7_000));
        assert_eq!(decimal_seconds_millis("7.1"), Ok(7_100));
        assert_eq!(decimal_seconds_millis("7.12345"), Ok(7_123));
        assert!(decimal_seconds_millis("7.invalid").is_err());
    }

    #[test]
    fn cache_digest_binds_names_and_bytes() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("a"), b"one").unwrap();
        let first = cache_digest(root.path()).unwrap();
        fs::write(root.path().join("a"), b"two").unwrap();
        let second = cache_digest(root.path()).unwrap();
        assert_ne!(first.digest, second.digest);
        assert_eq!(second.files, 1);
        assert_eq!(second.bytes, 3);
    }

    #[test]
    fn private_root_protects_descendants_but_links_are_rejected() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let data = root.path().join("data");
        fs::create_dir(&data).unwrap();
        fs::set_permissions(&data, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(data.join("public-mode-under-private-root"), b"safe").unwrap();
        assert!(ensure_private_tree(root.path()).is_ok());

        symlink(&data, root.path().join("link")).unwrap();
        assert!(ensure_private_tree(root.path()).is_err());
        fs::remove_file(root.path().join("link")).unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755)).unwrap();
        assert!(ensure_private_tree(root.path()).is_err());
    }
}
