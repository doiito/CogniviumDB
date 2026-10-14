use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};

#[allow(dead_code)] // token-only consumers include this shared module without configuration use
const MAX_TOKEN_BYTES: u64 = 16 * 1024;
#[allow(dead_code)] // token-only consumers include this shared module without configuration use
const MAX_TOKEN_FILE_BYTES: u64 = MAX_TOKEN_BYTES + 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PrivateFileIdentity {
    length: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    modified_seconds: i64,
    #[cfg(unix)]
    modified_nanoseconds: i64,
    #[cfg(unix)]
    changed_seconds: i64,
    #[cfg(unix)]
    changed_nanoseconds: i64,
}

pub(crate) struct PrivateTextSnapshot {
    pub(crate) text: String,
    #[allow(dead_code)] // configuration consumers use identity; token-only binaries do not
    pub(crate) identity: PrivateFileIdentity,
}

impl std::fmt::Debug for PrivateTextSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PrivateTextSnapshot")
            .field("text", &"redacted")
            .field("identity", &self.identity)
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)] // each binary uses one or both policies from this shared source module
enum ModePolicy {
    Private,
    Configuration,
}

/// Reads a bounded bearer token from a stable, private regular-file identity.
/// One trailing LF or CRLF is accepted but never included in the token.
#[allow(dead_code)] // used by replica binaries; cogniviumd only uses configuration snapshots
pub(crate) fn read_private_token(
    path: &Path,
    label: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let snapshot = read_snapshot(path, label, MAX_TOKEN_FILE_BYTES, ModePolicy::Private)?;
    let token = snapshot.text;
    if !(8..=MAX_TOKEN_BYTES as usize).contains(&token.len())
        || token.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(format!("{label} has an invalid token").into());
    }
    Ok(token)
}

#[allow(dead_code)] // configuration-only API in a source module shared with token binaries
pub(crate) fn inspect_private_configuration(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
) -> Result<PrivateFileIdentity, Box<dyn std::error::Error>> {
    validate_path(path, label)?;
    let metadata = fs::symlink_metadata(path)?;
    validate_metadata(&metadata, label, maximum_bytes, ModePolicy::Configuration)?;
    Ok(identity(&metadata))
}

#[allow(dead_code)] // configuration-only API in a source module shared with token binaries
pub(crate) fn read_private_configuration(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>> {
    let snapshot = read_snapshot(path, label, maximum_bytes, ModePolicy::Configuration)?;
    validate_configuration_text(&snapshot.text, label)?;
    Ok(snapshot)
}

/// Reads JSON text under the same private-file identity contract. The caller's
/// strict JSON codec is responsible for the syntax and schema; only JSON's
/// permitted whitespace controls are accepted by this text boundary.
#[allow(dead_code)] // shared by binaries that do not load JSON configuration
pub(crate) fn read_private_json_configuration(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>> {
    read_private_json_configuration_with_open_hook(path, label, maximum_bytes, || {})
}

#[allow(dead_code)] // JSON configuration is only used by cogniviumd
pub(crate) fn read_private_json_configuration_with_open_hook<F>(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
    after_open: F,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>>
where
    F: FnOnce(),
{
    let snapshot = read_snapshot_with_open_hook(
        path,
        label,
        maximum_bytes,
        ModePolicy::Configuration,
        after_open,
    )?;
    if snapshot.text.is_empty()
        || snapshot
            .text
            .chars()
            .any(|character| character.is_control() && !matches!(character, '\t' | '\r' | '\n'))
    {
        return Err(format!("{label} contains invalid JSON text").into());
    }
    Ok(snapshot)
}

#[cfg(test)]
#[allow(dead_code)] // exercised by cogniviumd; also compiled into token-binary test crates
pub(crate) fn read_private_configuration_with_open_hook<F>(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
    after_open: F,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>>
where
    F: FnOnce(),
{
    let snapshot = read_snapshot_with_open_hook(
        path,
        label,
        maximum_bytes,
        ModePolicy::Configuration,
        after_open,
    )?;
    validate_configuration_text(&snapshot.text, label)?;
    Ok(snapshot)
}

#[allow(dead_code)] // reachable only through configuration APIs in token-only binaries
fn validate_configuration_text(text: &str, label: &str) -> Result<(), Box<dyn std::error::Error>> {
    if text.is_empty() || text.chars().any(char::is_control) {
        return Err(format!("{label} contains invalid text").into());
    }
    Ok(())
}

fn read_snapshot(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>> {
    read_snapshot_with_open_hook(path, label, maximum_bytes, mode_policy, || {})
}

fn read_snapshot_with_open_hook<F>(
    path: &Path,
    label: &str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
    after_open: F,
) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>>
where
    F: FnOnce(),
{
    validate_path(path, label)?;
    let named = fs::symlink_metadata(path)?;
    validate_metadata(&named, label, maximum_bytes, mode_policy)?;
    let before = identity(&named);
    #[cfg(unix)]
    let file = {
        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?;
        File::from(descriptor)
    };
    #[cfg(not(unix))]
    let file = File::open(path)?;
    let opened = file.metadata()?;
    validate_metadata(&opened, label, maximum_bytes, mode_policy)?;
    if identity(&opened) != before {
        return Err(format!("{label} identity changed while opening").into());
    }
    after_open();
    let capacity = usize::try_from(opened.len())
        .map_err(|_| format!("{label} length exceeds this architecture"))?;
    let mut bytes = Vec::with_capacity(capacity);
    let read_limit = maximum_bytes
        .checked_add(1)
        .ok_or_else(|| format!("{label} size limit overflow"))?;
    (&file).take(read_limit).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > maximum_bytes {
        return Err(format!("{label} exceeds its size limit").into());
    }
    let after = file.metadata()?;
    let named_after = fs::symlink_metadata(path)?;
    validate_metadata(&after, label, maximum_bytes, mode_policy)?;
    validate_metadata(&named_after, label, maximum_bytes, mode_policy)?;
    if identity(&after) != before || identity(&named_after) != before {
        return Err(format!("{label} changed while reading").into());
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    let text = String::from_utf8(bytes).map_err(|_| format!("{label} is not UTF-8"))?;
    Ok(PrivateTextSnapshot {
        text,
        identity: before,
    })
}

fn validate_path(path: &Path, label: &str) -> Result<(), Box<dyn std::error::Error>> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(format!("{label} must be an absolute UTF-8 path").into());
    }
    Ok(())
}

fn validate_metadata(
    metadata: &fs::Metadata,
    label: &str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
) -> Result<(), Box<dyn std::error::Error>> {
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(format!("{label} must be an existing non-symlink regular file").into());
    }
    if metadata.len() > maximum_bytes {
        return Err(format!("{label} exceeds its size limit").into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mode = metadata.mode() & 0o777;
        match mode_policy {
            ModePolicy::Private if mode & 0o077 != 0 => {
                return Err(format!("{label} must not grant group or other permissions").into());
            }
            ModePolicy::Configuration if !matches!(mode, 0o400 | 0o600) => {
                return Err(format!("{label} mode must be 0400 or 0600").into());
            }
            _ => {}
        }
    }
    Ok(())
}

fn identity(metadata: &fs::Metadata) -> PrivateFileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        PrivateFileIdentity {
            length: metadata.len(),
            device: metadata.dev(),
            inode: metadata.ino(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        }
    }
    #[cfg(not(unix))]
    {
        PrivateFileIdentity {
            length: metadata.len(),
        }
    }
}
