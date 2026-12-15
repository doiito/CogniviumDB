#![forbid(unsafe_code)]

//! Bounded reads from a stable, private regular-file identity.

use std::{
    error::Error,
    fmt,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

mod replacement;
pub use replacement::{
    PrivateFileReplacePoint, PrivateJsonReplacement, PrivateJsonReplacementReceipt,
    replace_private_json_configuration, replace_private_json_configuration_with_hook,
};

const MAX_TOKEN_BYTES: u64 = cognivium_credentials::MAX_BEARER_BYTES as u64;
const MAX_TOKEN_FILE_BYTES: u64 = MAX_TOKEN_BYTES + 2;

/// Optional host I/O accounting. Implementations must execute the supplied
/// metadata call once and read the file completely up to the unchanged limit.
/// No scheduler, budget, or private-file identity policy is imposed by this SPI.
pub trait PrivateFileIo {
    fn metadata<T>(&mut self, operation: impl FnOnce() -> io::Result<T>) -> io::Result<T>;
    fn read_file(&mut self, file: &File, capacity: usize, limit: u64) -> io::Result<Vec<u8>>;
}

struct DirectFileIo;
impl PrivateFileIo for DirectFileIo {
    fn metadata<T>(&mut self, operation: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        operation()
    }
    fn read_file(&mut self, file: &File, capacity: usize, limit: u64) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(capacity);
        file.take(limit).read_to_end(&mut bytes)?;
        Ok(bytes)
    }
}

/// Private host configuration, additionally requiring the effective owner and
/// one link on Unix. Caller accounts every metadata operation and bounded read.
pub fn read_private_bytes_with_io(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    io: &mut impl PrivateFileIo,
) -> Result<PrivateByteSnapshot, PrivateFileError> {
    read_byte_snapshot_with_io(
        path,
        label,
        maximum_bytes,
        ModePolicy::HostConfiguration,
        || {},
        io,
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateFileIdentity {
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

pub struct PrivateTextSnapshot {
    pub text: String,
    pub identity: PrivateFileIdentity,
}

pub struct PrivateByteSnapshot {
    pub bytes: Vec<u8>,
    pub identity: PrivateFileIdentity,
}

impl fmt::Debug for PrivateTextSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateTextSnapshot")
            .field("text", &"redacted")
            .field("identity", &self.identity)
            .finish()
    }
}

impl fmt::Debug for PrivateByteSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateByteSnapshot")
            .field(
                "bytes",
                &format_args!("[REDACTED; {} bytes]", self.bytes.len()),
            )
            .field("identity", &self.identity)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateFileErrorKind {
    InvalidPath,
    Metadata,
    NotRegular,
    Permission,
    TooLarge,
    Open,
    IdentityChanged,
    Read,
    InvalidUtf8,
    InvalidText,
    Write,
    Synchronize,
    ArchiveConflict,
    Replace,
    Validation,
    Fault,
}

pub struct PrivateFileError {
    kind: PrivateFileErrorKind,
    label: &'static str,
    source: Option<io::Error>,
}

impl PrivateFileError {
    fn new(kind: PrivateFileErrorKind, label: &'static str) -> Self {
        Self {
            kind,
            label,
            source: None,
        }
    }

    fn with_source(kind: PrivateFileErrorKind, label: &'static str, source: io::Error) -> Self {
        Self {
            kind,
            label,
            source: Some(source),
        }
    }

    pub const fn kind(&self) -> PrivateFileErrorKind {
        self.kind
    }
}

impl fmt::Debug for PrivateFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateFileError")
            .field("kind", &self.kind)
            .field("label", &self.label)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for PrivateFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.label, self.kind.message())
    }
}

impl Error for PrivateFileError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_ref().map(|source| source as &dyn Error)
    }
}

impl PrivateFileErrorKind {
    const fn message(self) -> &'static str {
        match self {
            Self::InvalidPath => "path must be absolute UTF-8",
            Self::Metadata => "metadata is unavailable",
            Self::NotRegular => "source must be a non-symlink regular file",
            Self::Permission => "source permissions are not private",
            Self::TooLarge => "source exceeds its byte boundary",
            Self::Open => "source could not be opened safely",
            Self::IdentityChanged => "source identity changed during the read",
            Self::Read => "source could not be read",
            Self::InvalidUtf8 => "source is not UTF-8",
            Self::InvalidText => "source contains invalid text",
            Self::Write => "replacement could not be written",
            Self::Synchronize => "replacement could not be synchronized",
            Self::ArchiveConflict => "private archive conflicts with the current source",
            Self::Replace => "source could not be atomically replaced",
            Self::Validation => "replacement failed strict validation",
            Self::Fault => "replacement was interrupted",
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum ModePolicy {
    Private,
    Configuration,
    HostConfiguration,
}

/// Reads one bounded bearer token. One trailing LF or CRLF is accepted.
pub fn read_private_token(path: &Path, label: &'static str) -> Result<String, PrivateFileError> {
    let snapshot = read_snapshot(path, label, MAX_TOKEN_FILE_BYTES, ModePolicy::Private)?;
    let token = snapshot.text;
    if cognivium_credentials::validate_bearer(token.as_bytes()).is_err() {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::InvalidText,
            label,
        ));
    }
    Ok(token)
}

pub fn inspect_private_configuration(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
) -> Result<PrivateFileIdentity, PrivateFileError> {
    validate_path(path, label)?;
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_metadata(&metadata, label, maximum_bytes, ModePolicy::Configuration)?;
    Ok(identity(&metadata))
}

pub fn read_private_configuration(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
) -> Result<PrivateTextSnapshot, PrivateFileError> {
    let snapshot = read_snapshot(path, label, maximum_bytes, ModePolicy::Configuration)?;
    validate_configuration_text(&snapshot.text, label)?;
    Ok(snapshot)
}

/// Reads arbitrary private configuration bytes without newline or UTF-8
/// normalization. Intended for bounded binary/PEM configuration material.
pub fn read_private_bytes(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
) -> Result<PrivateByteSnapshot, PrivateFileError> {
    read_private_bytes_with_open_hook(path, label, maximum_bytes, || {})
}

/// Deterministic race-injection seam for workspace integration tests.
#[doc(hidden)]
pub fn read_private_bytes_with_open_hook<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    after_open: F,
) -> Result<PrivateByteSnapshot, PrivateFileError>
where
    F: FnOnce(),
{
    read_byte_snapshot_with_open_hook(
        path,
        label,
        maximum_bytes,
        ModePolicy::Configuration,
        after_open,
    )
}

/// Reads JSON text under the same file identity contract. Syntax and schema
/// remain the responsibility of the caller.
pub fn read_private_json_configuration(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
) -> Result<PrivateTextSnapshot, PrivateFileError> {
    read_private_json_configuration_with_open_hook(path, label, maximum_bytes, || {})
}

/// Deterministic race-injection seam for workspace integration tests.
#[doc(hidden)]
pub fn read_private_json_configuration_with_open_hook<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    after_open: F,
) -> Result<PrivateTextSnapshot, PrivateFileError>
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
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::InvalidText,
            label,
        ));
    }
    Ok(snapshot)
}

/// Deterministic race-injection seam for workspace integration tests.
#[doc(hidden)]
pub fn read_private_configuration_with_open_hook<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    after_open: F,
) -> Result<PrivateTextSnapshot, PrivateFileError>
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

fn validate_configuration_text(text: &str, label: &'static str) -> Result<(), PrivateFileError> {
    if text.is_empty() || text.chars().any(char::is_control) {
        Err(PrivateFileError::new(
            PrivateFileErrorKind::InvalidText,
            label,
        ))
    } else {
        Ok(())
    }
}

fn read_snapshot(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
) -> Result<PrivateTextSnapshot, PrivateFileError> {
    read_snapshot_with_open_hook(path, label, maximum_bytes, mode_policy, || {})
}

fn read_snapshot_with_open_hook<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
    after_open: F,
) -> Result<PrivateTextSnapshot, PrivateFileError>
where
    F: FnOnce(),
{
    let snapshot =
        read_byte_snapshot_with_open_hook(path, label, maximum_bytes, mode_policy, after_open)?;
    let mut bytes = snapshot.bytes;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::InvalidUtf8, label))?;
    Ok(PrivateTextSnapshot {
        text,
        identity: snapshot.identity,
    })
}

fn read_byte_snapshot_with_open_hook<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
    after_open: F,
) -> Result<PrivateByteSnapshot, PrivateFileError>
where
    F: FnOnce(),
{
    read_byte_snapshot_with_io(
        path,
        label,
        maximum_bytes,
        mode_policy,
        after_open,
        &mut DirectFileIo,
    )
}

fn read_byte_snapshot_with_io<F>(
    path: &Path,
    label: &'static str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
    after_open: F,
    io: &mut impl PrivateFileIo,
) -> Result<PrivateByteSnapshot, PrivateFileError>
where
    F: FnOnce(),
{
    validate_path(path, label)?;
    let named = io
        .metadata(|| fs::symlink_metadata(path))
        .map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
        })?;
    validate_metadata(&named, label, maximum_bytes, mode_policy)?;
    let before = identity(&named);
    #[cfg(unix)]
    let file = {
        let descriptor = io
            .metadata(|| {
                rustix::fs::openat(
                    rustix::fs::CWD,
                    path,
                    rustix::fs::OFlags::RDONLY
                        | rustix::fs::OFlags::NONBLOCK
                        | rustix::fs::OFlags::CLOEXEC
                        | rustix::fs::OFlags::NOFOLLOW,
                    rustix::fs::Mode::empty(),
                )
                .map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))
            })
            .map_err(|error| {
                PrivateFileError::with_source(PrivateFileErrorKind::Open, label, error)
            })?;
        File::from(descriptor)
    };
    #[cfg(not(unix))]
    let file = io
        .metadata(|| File::open(path))
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Open, label, error))?;
    let opened = io.metadata(|| file.metadata()).map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_metadata(&opened, label, maximum_bytes, mode_policy)?;
    if identity(&opened) != before {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            label,
        ));
    }
    after_open();
    let capacity = usize::try_from(opened.len())
        .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::TooLarge, label))?;
    let read_limit = maximum_bytes
        .checked_add(1)
        .ok_or_else(|| PrivateFileError::new(PrivateFileErrorKind::TooLarge, label))?;
    let bytes = io
        .read_file(&file, capacity, read_limit)
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Read, label, error))?;
    if bytes.len() as u64 > maximum_bytes {
        return Err(PrivateFileError::new(PrivateFileErrorKind::TooLarge, label));
    }
    let after = io.metadata(|| file.metadata()).map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    let named_after = io
        .metadata(|| fs::symlink_metadata(path))
        .map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
        })?;
    validate_metadata(&after, label, maximum_bytes, mode_policy)?;
    validate_metadata(&named_after, label, maximum_bytes, mode_policy)?;
    if bytes.len() as u64 != before.length
        || identity(&after) != before
        || identity(&named_after) != before
    {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            label,
        ));
    }
    Ok(PrivateByteSnapshot {
        bytes,
        identity: before,
    })
}

fn validate_path(path: &Path, label: &'static str) -> Result<(), PrivateFileError> {
    if !path.is_absolute() || path.to_str().is_none() {
        Err(PrivateFileError::new(
            PrivateFileErrorKind::InvalidPath,
            label,
        ))
    } else {
        Ok(())
    }
}

fn validate_metadata(
    metadata: &fs::Metadata,
    label: &'static str,
    maximum_bytes: u64,
    mode_policy: ModePolicy,
) -> Result<(), PrivateFileError> {
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::NotRegular,
            label,
        ));
    }
    if metadata.len() > maximum_bytes {
        return Err(PrivateFileError::new(PrivateFileErrorKind::TooLarge, label));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mode = metadata.mode() & 0o777;
        let denied = match mode_policy {
            ModePolicy::Private => mode & 0o077 != 0,
            ModePolicy::Configuration | ModePolicy::HostConfiguration => {
                !matches!(mode, 0o400 | 0o600)
            }
        };
        if denied {
            return Err(PrivateFileError::new(
                PrivateFileErrorKind::Permission,
                label,
            ));
        }
        if matches!(mode_policy, ModePolicy::HostConfiguration)
            && (metadata.uid() != rustix::process::geteuid().as_raw() || metadata.nlink() != 1)
        {
            return Err(PrivateFileError::new(
                PrivateFileErrorKind::Permission,
                label,
            ));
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

#[cfg(test)]
mod tests;
