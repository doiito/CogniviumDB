//! Bounded identity-CAS replacement for operator-owned private JSON files.

use super::*;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use std::{
    ffi::OsStr,
    fs,
    io::{Read, Seek, SeekFrom, Write},
};

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateFileReplacePoint {
    StagingCreated,
    StagingWritten,
    StagingSynchronized,
    StagingVerified,
    ArchivePublished,
    ArchiveSynchronized,
    ArchiveDirectorySynchronized,
    TargetRevalidated,
    TargetReplaced,
    ParentSynchronized,
    TargetVerified,
}

pub struct PrivateJsonReplacement<'a> {
    pub target: &'a Path,
    pub expected_identity: &'a PrivateFileIdentity,
    pub current_semantic_digest: &'a str,
    pub candidate: &'a [u8],
    pub candidate_semantic_digest: &'a str,
    pub archive_namespace: &'a str,
    pub label: &'static str,
    pub maximum_bytes: u64,
}

impl fmt::Debug for PrivateJsonReplacement<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateJsonReplacement")
            .field("target", &"[REDACTED]")
            .field("expected_identity", self.expected_identity)
            .field("current_semantic_digest", &self.current_semantic_digest)
            .field("candidate_bytes", &self.candidate.len())
            .field("candidate_semantic_digest", &self.candidate_semantic_digest)
            .field("archive_namespace", &self.archive_namespace)
            .field("maximum_bytes", &self.maximum_bytes)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateJsonReplacementReceipt {
    pub archived_semantic_digest: String,
    pub installed_semantic_digest: String,
    pub installed_bytes: u64,
}

pub fn replace_private_json_configuration<F, E>(
    request: PrivateJsonReplacement<'_>,
    validate: F,
) -> Result<PrivateJsonReplacementReceipt, PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
{
    replace_private_json_configuration_with_hook(request, validate, |_| Ok(()))
}

#[doc(hidden)]
pub fn replace_private_json_configuration_with_hook<F, E, H>(
    request: PrivateJsonReplacement<'_>,
    validate: F,
    mut hook: H,
) -> Result<PrivateJsonReplacementReceipt, PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
    H: FnMut(PrivateFileReplacePoint) -> io::Result<()>,
{
    #[cfg(unix)]
    {
        replace_unix(request, validate, &mut hook)
    }
    #[cfg(not(unix))]
    {
        let _ = (request, validate, hook);
        Err(PrivateFileError::new(
            PrivateFileErrorKind::Replace,
            "private JSON replacement",
        ))
    }
}

#[cfg(unix)]
fn replace_unix<F, E, H>(
    request: PrivateJsonReplacement<'_>,
    validate: F,
    hook: &mut H,
) -> Result<PrivateJsonReplacementReceipt, PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
    H: FnMut(PrivateFileReplacePoint) -> io::Result<()>,
{
    validate_request(&request)?;
    require_digest(
        request.current_semantic_digest,
        request.label,
        PrivateFileErrorKind::Validation,
    )?;
    require_digest(
        request.candidate_semantic_digest,
        request.label,
        PrivateFileErrorKind::Validation,
    )?;
    let (directory, target_name) = open_parent(request.target, request.label)?;
    let _replacement_lock =
        acquire_replacement_lock(&directory, request.archive_namespace, request.label)?;
    let current = read_named(
        &directory,
        &target_name,
        request.maximum_bytes,
        request.label,
    )?;
    if &current.identity != request.expected_identity
        || validate_digest(&validate, &current.bytes, request.label)?
            != request.current_semantic_digest
    {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            request.label,
        ));
    }
    if validate_digest(&validate, request.candidate, request.label)?
        != request.candidate_semantic_digest
    {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::Validation,
            request.label,
        ));
    }

    let archive_name = format!(
        ".cognivium-{}-{}.archive",
        request.archive_namespace, request.current_semantic_digest
    );
    let mut owned = Vec::with_capacity(2);
    let result = (|| {
        let (candidate_name, mut candidate_file, candidate_identity) =
            create_staging(&directory, request.archive_namespace, request.label)?;
        owned.push((candidate_name.clone(), candidate_identity.clone()));
        call_hook(hook, PrivateFileReplacePoint::StagingCreated, request.label)?;
        let candidate_identity = write_and_verify(
            &mut candidate_file,
            request.candidate,
            request.maximum_bytes,
            request.candidate_semantic_digest,
            &validate,
            hook,
            request.label,
            true,
        )?;
        if let Some((_, identity)) = owned.last_mut() {
            *identity = candidate_identity.clone();
        }

        publish_archive(
            &directory,
            request.archive_namespace,
            &archive_name,
            &current,
            request.maximum_bytes,
            request.current_semantic_digest,
            &validate,
            hook,
            request.label,
            &mut owned,
        )?;

        let revalidated = read_named(
            &directory,
            &target_name,
            request.maximum_bytes,
            request.label,
        )?;
        if revalidated.identity != current.identity
            || revalidated.bytes != current.bytes
            || validate_digest(&validate, &revalidated.bytes, request.label)?
                != request.current_semantic_digest
        {
            return Err(PrivateFileError::new(
                PrivateFileErrorKind::IdentityChanged,
                request.label,
            ));
        }
        call_hook(
            hook,
            PrivateFileReplacePoint::TargetRevalidated,
            request.label,
        )?;

        exchange(&directory, &candidate_name, &target_name, request.label)?;
        let exchanged_old = read_named(
            &directory,
            &candidate_name,
            request.maximum_bytes,
            request.label,
        )?;
        if !same_identity_after_rename(&exchanged_old.identity, &current.identity)
            || exchanged_old.bytes != current.bytes
        {
            exchange(&directory, &candidate_name, &target_name, request.label)?;
            directory.sync_all().map_err(|error| {
                PrivateFileError::with_source(
                    PrivateFileErrorKind::Synchronize,
                    request.label,
                    error,
                )
            })?;
            return Err(PrivateFileError::new(
                PrivateFileErrorKind::IdentityChanged,
                request.label,
            ));
        }
        owned.retain(|(name, _)| name != &candidate_name);
        call_hook(hook, PrivateFileReplacePoint::TargetReplaced, request.label)?;
        directory.sync_all().map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, request.label, error)
        })?;
        call_hook(
            hook,
            PrivateFileReplacePoint::ParentSynchronized,
            request.label,
        )?;

        let installed = read_named(
            &directory,
            &target_name,
            request.maximum_bytes,
            request.label,
        )?;
        if !same_identity_after_rename(&installed.identity, &candidate_identity)
            || installed.bytes != request.candidate
            || validate_digest(&validate, &installed.bytes, request.label)?
                != request.candidate_semantic_digest
        {
            return Err(PrivateFileError::new(
                PrivateFileErrorKind::IdentityChanged,
                request.label,
            ));
        }
        call_hook(hook, PrivateFileReplacePoint::TargetVerified, request.label)?;
        cleanup_owned(&directory, &candidate_name, &current.identity);
        directory.sync_all().map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, request.label, error)
        })?;
        Ok(PrivateJsonReplacementReceipt {
            archived_semantic_digest: request.current_semantic_digest.to_owned(),
            installed_semantic_digest: request.candidate_semantic_digest.to_owned(),
            installed_bytes: installed.bytes.len() as u64,
        })
    })();
    if result.is_err() {
        for (name, identity) in &owned {
            cleanup_owned(&directory, name, identity);
        }
    }
    result
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn publish_archive<F, E, H>(
    directory: &File,
    namespace: &str,
    archive_name: &str,
    current: &PrivateByteSnapshot,
    maximum_bytes: u64,
    expected_digest: &str,
    validate: &F,
    hook: &mut H,
    label: &'static str,
    owned: &mut Vec<(String, PrivateFileIdentity)>,
) -> Result<(), PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
    H: FnMut(PrivateFileReplacePoint) -> io::Result<()>,
{
    let (staging_name, mut staging, staging_identity) =
        create_staging(directory, namespace, label)?;
    owned.push((staging_name.clone(), staging_identity.clone()));
    let staging_identity = write_and_verify(
        &mut staging,
        &current.bytes,
        maximum_bytes,
        expected_digest,
        validate,
        hook,
        label,
        false,
    )?;
    if let Some((_, identity)) = owned.last_mut() {
        *identity = staging_identity.clone();
    }
    match rustix::fs::renameat_with(
        directory,
        &staging_name,
        directory,
        archive_name,
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => {
            owned.retain(|(name, _)| name != &staging_name);
        }
        Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => {
            let existing = read_named(directory, archive_name, maximum_bytes, label)?;
            if existing.bytes != current.bytes
                || validate_digest(validate, &existing.bytes, label)? != expected_digest
            {
                return Err(PrivateFileError::new(
                    PrivateFileErrorKind::ArchiveConflict,
                    label,
                ));
            }
            cleanup_owned(directory, &staging_name, &staging_identity);
            owned.retain(|(name, _)| name != &staging_name);
        }
        Err(error) => {
            return Err(PrivateFileError::with_source(
                PrivateFileErrorKind::ArchiveConflict,
                label,
                io::Error::from_raw_os_error(error.raw_os_error()),
            ));
        }
    }
    call_hook(hook, PrivateFileReplacePoint::ArchivePublished, label)?;
    let archive = read_named(directory, archive_name, maximum_bytes, label)?;
    if archive.bytes != current.bytes {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::ArchiveConflict,
            label,
        ));
    }
    let archive_file = open_named(directory, archive_name, label)?;
    archive_file.sync_all().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, label, error)
    })?;
    call_hook(hook, PrivateFileReplacePoint::ArchiveSynchronized, label)?;
    directory.sync_all().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, label, error)
    })?;
    call_hook(
        hook,
        PrivateFileReplacePoint::ArchiveDirectorySynchronized,
        label,
    )
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn write_and_verify<F, E, H>(
    file: &mut File,
    bytes: &[u8],
    maximum_bytes: u64,
    expected_digest: &str,
    validate: &F,
    hook: &mut H,
    label: &'static str,
    candidate: bool,
) -> Result<PrivateFileIdentity, PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
    H: FnMut(PrivateFileReplacePoint) -> io::Result<()>,
{
    if bytes.is_empty() || bytes.len() as u64 > maximum_bytes {
        return Err(PrivateFileError::new(PrivateFileErrorKind::TooLarge, label));
    }
    file.write_all(bytes).map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Write, label, error)
    })?;
    if candidate {
        call_hook(hook, PrivateFileReplacePoint::StagingWritten, label)?;
    }
    file.sync_all().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, label, error)
    })?;
    if candidate {
        call_hook(hook, PrivateFileReplacePoint::StagingSynchronized, label)?;
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Read, label, error))?;
    let mut readback = Vec::with_capacity(bytes.len());
    file.take(maximum_bytes.saturating_add(1))
        .read_to_end(&mut readback)
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Read, label, error))?;
    if readback != bytes || validate_digest(validate, &readback, label)? != expected_digest {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::Validation,
            label,
        ));
    }
    if candidate {
        call_hook(hook, PrivateFileReplacePoint::StagingVerified, label)?;
    }
    let metadata = file.metadata().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_metadata(
        &metadata,
        label,
        maximum_bytes,
        ModePolicy::HostConfiguration,
    )?;
    Ok(identity(&metadata))
}

#[cfg(unix)]
fn open_parent(target: &Path, label: &'static str) -> Result<(File, String), PrivateFileError> {
    validate_path(target, label)?;
    let parent = target
        .parent()
        .ok_or_else(|| PrivateFileError::new(PrivateFileErrorKind::InvalidPath, label))?;
    let target_name = target
        .file_name()
        .and_then(OsStr::to_str)
        .filter(|name| !name.is_empty() && *name != "." && *name != "..")
        .ok_or_else(|| PrivateFileError::new(PrivateFileErrorKind::InvalidPath, label))?
        .to_owned();
    let named = fs::symlink_metadata(parent).map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_parent_metadata(&named, label)?;
    let descriptor = rustix::fs::openat(
        rustix::fs::CWD,
        parent,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )
    .map_err(|error| {
        PrivateFileError::with_source(
            PrivateFileErrorKind::Open,
            label,
            io::Error::from_raw_os_error(error.raw_os_error()),
        )
    })?;
    let directory = File::from(descriptor);
    let opened = directory.metadata().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_parent_metadata(&opened, label)?;
    if named.dev() != opened.dev() || named.ino() != opened.ino() {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            label,
        ));
    }
    Ok((directory, target_name))
}

#[cfg(unix)]
fn validate_parent_metadata(
    metadata: &fs::Metadata,
    label: &'static str,
) -> Result<(), PrivateFileError> {
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::NotRegular,
            label,
        ));
    }
    if metadata.uid() != rustix::process::geteuid().as_raw() || metadata.mode() & 0o022 != 0 {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::Permission,
            label,
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn read_named(
    directory: &File,
    name: &str,
    maximum_bytes: u64,
    label: &'static str,
) -> Result<PrivateByteSnapshot, PrivateFileError> {
    let named = rustix::fs::statat(directory, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| {
            PrivateFileError::with_source(
                PrivateFileErrorKind::Metadata,
                label,
                io::Error::from_raw_os_error(error.raw_os_error()),
            )
        })?;
    let before = validate_stat(&named, maximum_bytes, label)?;
    let mut file = open_named(directory, name, label)?;
    let opened = file.metadata().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_metadata(&opened, label, maximum_bytes, ModePolicy::HostConfiguration)?;
    if identity(&opened) != before {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            label,
        ));
    }
    let capacity = usize::try_from(opened.len())
        .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::TooLarge, label))?;
    let mut bytes = Vec::with_capacity(capacity);
    (&mut file)
        .take(maximum_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Read, label, error))?;
    let after = file.metadata().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    let named_after = rustix::fs::statat(directory, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| {
            PrivateFileError::with_source(
                PrivateFileErrorKind::Metadata,
                label,
                io::Error::from_raw_os_error(error.raw_os_error()),
            )
        })?;
    let named_after = validate_stat(&named_after, maximum_bytes, label)?;
    validate_metadata(&after, label, maximum_bytes, ModePolicy::HostConfiguration)?;
    if bytes.len() as u64 != before.length || identity(&after) != before || named_after != before {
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

#[cfg(unix)]
fn open_named(directory: &File, name: &str, label: &'static str) -> Result<File, PrivateFileError> {
    let descriptor = rustix::fs::openat(
        directory,
        name,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NONBLOCK
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )
    .map_err(|error| {
        PrivateFileError::with_source(
            PrivateFileErrorKind::Open,
            label,
            io::Error::from_raw_os_error(error.raw_os_error()),
        )
    })?;
    Ok(File::from(descriptor))
}

#[cfg(unix)]
fn create_staging(
    directory: &File,
    namespace: &str,
    label: &'static str,
) -> Result<(String, File, PrivateFileIdentity), PrivateFileError> {
    for _ in 0..8 {
        let mut random = [0_u8; 16];
        getrandom::fill(&mut random)
            .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::Write, label))?;
        let name = format!(".cognivium-{namespace}-{}.staging", encode_hex(&random));
        match rustix::fs::openat(
            directory,
            &name,
            rustix::fs::OFlags::RDWR
                | rustix::fs::OFlags::CREATE
                | rustix::fs::OFlags::EXCL
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        ) {
            Ok(descriptor) => {
                let file = File::from(descriptor);
                let metadata = file.metadata().map_err(|error| {
                    PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
                })?;
                validate_metadata(&metadata, label, u64::MAX, ModePolicy::HostConfiguration)?;
                let identity = identity(&metadata);
                return Ok((name, file, identity));
            }
            Err(rustix::io::Errno::EXIST) => {}
            Err(error) => {
                return Err(PrivateFileError::with_source(
                    PrivateFileErrorKind::Write,
                    label,
                    io::Error::from_raw_os_error(error.raw_os_error()),
                ));
            }
        }
    }
    Err(PrivateFileError::new(PrivateFileErrorKind::Write, label))
}

#[cfg(unix)]
fn acquire_replacement_lock(
    directory: &File,
    namespace: &str,
    label: &'static str,
) -> Result<OwnedFileLock, PrivateFileError> {
    let name = format!(".cognivium-{namespace}.lock");
    let (file, created) = match rustix::fs::openat(
        directory,
        &name,
        rustix::fs::OFlags::RDWR
            | rustix::fs::OFlags::CREATE
            | rustix::fs::OFlags::EXCL
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
    ) {
        Ok(descriptor) => (File::from(descriptor), true),
        Err(rustix::io::Errno::EXIST) => {
            let descriptor = rustix::fs::openat(
                directory,
                &name,
                rustix::fs::OFlags::RDWR
                    | rustix::fs::OFlags::CLOEXEC
                    | rustix::fs::OFlags::NOFOLLOW
                    | rustix::fs::OFlags::NONBLOCK,
                rustix::fs::Mode::empty(),
            )
            .map_err(|error| {
                PrivateFileError::with_source(
                    PrivateFileErrorKind::Open,
                    label,
                    io::Error::from_raw_os_error(error.raw_os_error()),
                )
            })?;
            (File::from(descriptor), false)
        }
        Err(error) => {
            return Err(PrivateFileError::with_source(
                PrivateFileErrorKind::Open,
                label,
                io::Error::from_raw_os_error(error.raw_os_error()),
            ));
        }
    };
    if created {
        file.sync_all().map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, label, error)
        })?;
        directory.sync_all().map_err(|error| {
            PrivateFileError::with_source(PrivateFileErrorKind::Synchronize, label, error)
        })?;
    }
    let lock = OwnedFileLock::acquire(file, FileLockMode::Exclusive)
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Open, label, error))?;
    let named = rustix::fs::statat(directory, &name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| {
            PrivateFileError::with_source(
                PrivateFileErrorKind::Metadata,
                label,
                io::Error::from_raw_os_error(error.raw_os_error()),
            )
        })?;
    let named_identity = validate_stat(&named, 0, label)?;
    let opened = lock.as_file().metadata().map_err(|error| {
        PrivateFileError::with_source(PrivateFileErrorKind::Metadata, label, error)
    })?;
    validate_metadata(&opened, label, 0, ModePolicy::HostConfiguration)?;
    if identity(&opened) != named_identity {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::IdentityChanged,
            label,
        ));
    }
    Ok(lock)
}

#[cfg(unix)]
fn validate_stat(
    stat: &rustix::fs::Stat,
    maximum_bytes: u64,
    label: &'static str,
) -> Result<PrivateFileIdentity, PrivateFileError> {
    if !rustix::fs::FileType::from_raw_mode(stat.st_mode).is_file() {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::NotRegular,
            label,
        ));
    }
    let length = u64::try_from(stat.st_size)
        .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::TooLarge, label))?;
    if length > maximum_bytes {
        return Err(PrivateFileError::new(PrivateFileErrorKind::TooLarge, label));
    }
    if stat.st_uid != rustix::process::geteuid().as_raw()
        || stat.st_nlink != 1
        || !matches!(stat.st_mode & 0o777, 0o400 | 0o600)
    {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::Permission,
            label,
        ));
    }
    Ok(PrivateFileIdentity {
        length,
        device: stat.st_dev,
        inode: stat.st_ino,
        modified_seconds: stat.st_mtime,
        modified_nanoseconds: stat.st_mtime_nsec as i64,
        changed_seconds: stat.st_ctime,
        changed_nanoseconds: stat.st_ctime_nsec as i64,
    })
}

#[cfg(unix)]
fn exchange(
    directory: &File,
    staging: &str,
    target: &str,
    label: &'static str,
) -> Result<(), PrivateFileError> {
    rustix::fs::renameat_with(
        directory,
        staging,
        directory,
        target,
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .map_err(|error| {
        PrivateFileError::with_source(
            PrivateFileErrorKind::Replace,
            label,
            io::Error::from_raw_os_error(error.raw_os_error()),
        )
    })
}

#[cfg(unix)]
fn cleanup_owned(directory: &File, name: &str, expected: &PrivateFileIdentity) {
    let Ok(stat) = rustix::fs::statat(directory, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
    else {
        return;
    };
    let Ok(identity) = validate_stat(&stat, u64::MAX, "private staging") else {
        return;
    };
    if same_identity_after_rename(&identity, expected) {
        let _ = rustix::fs::unlinkat(directory, name, rustix::fs::AtFlags::empty());
    }
}

#[cfg(unix)]
fn same_identity_after_rename(
    observed: &PrivateFileIdentity,
    expected: &PrivateFileIdentity,
) -> bool {
    observed.length == expected.length
        && observed.device == expected.device
        && observed.inode == expected.inode
        && observed.modified_seconds == expected.modified_seconds
        && observed.modified_nanoseconds == expected.modified_nanoseconds
}

fn validate_request(request: &PrivateJsonReplacement<'_>) -> Result<(), PrivateFileError> {
    if request.maximum_bytes == 0
        || request.candidate.is_empty()
        || request.candidate.len() as u64 > request.maximum_bytes
        || request.archive_namespace.is_empty()
        || request.archive_namespace.len() > 32
        || !request
            .archive_namespace
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(PrivateFileError::new(
            PrivateFileErrorKind::Validation,
            request.label,
        ));
    }
    Ok(())
}

fn validate_digest<F, E>(
    validate: &F,
    bytes: &[u8],
    label: &'static str,
) -> Result<String, PrivateFileError>
where
    F: Fn(&[u8]) -> Result<String, E>,
{
    let digest = validate(bytes)
        .map_err(|_| PrivateFileError::new(PrivateFileErrorKind::Validation, label))?;
    require_digest(&digest, label, PrivateFileErrorKind::Validation)?;
    Ok(digest)
}

fn require_digest(
    digest: &str,
    label: &'static str,
    kind: PrivateFileErrorKind,
) -> Result<(), PrivateFileError> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(PrivateFileError::new(kind, label));
    }
    Ok(())
}

fn call_hook<H>(
    hook: &mut H,
    point: PrivateFileReplacePoint,
    label: &'static str,
) -> Result<(), PrivateFileError>
where
    H: FnMut(PrivateFileReplacePoint) -> io::Result<()>,
{
    hook(point)
        .map_err(|error| PrivateFileError::with_source(PrivateFileErrorKind::Fault, label, error))
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}
