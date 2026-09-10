//! Kernel-owned exclusion and root metadata publication after proven-empty WAL init.
use super::*;

#[derive(Debug)]
pub(super) struct DatabaseLock {
    // Never unlink LOCK: contenders must always lock the same stable inode.
    _file: fs::File,
}

impl DatabaseLock {
    pub(super) fn acquire(data_dir: &Path) -> Result<Self> {
        if !fs::symlink_metadata(data_dir)?.file_type().is_dir() {
            return Err(Error::InvalidInput(
                "database path must be a real directory".into(),
            ));
        }
        let path = data_dir.join("LOCK");
        match fs::symlink_metadata(&path) {
            Ok(metadata) if !metadata.file_type().is_file() => {
                return Err(Error::InvalidInput(
                    "database lock must be a regular file".into(),
                ));
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::AlreadyOpen(path.display().to_string()));
            }
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let handle = file.metadata()?;
            let named = fs::symlink_metadata(&path)?;
            if !named.file_type().is_file()
                || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
            {
                return Err(Error::Conflict("database lock identity changed".into()));
            }
        }
        file.set_len(0)?;
        writeln!(file, "{}", std::process::id())?;
        file.sync_all()?;
        Ok(Self { _file: file })
    }
}

pub(super) fn initialize_directory(path: &Path) -> Result<()> {
    // The caller holds DatabaseLock and has already initialized a proven-empty WAL.
    if format_present(path)? {
        return validate_format(path);
    }
    publish_root_file(path, "CURRENT", b"wal/MANIFEST.json\n")?;
    publish_root_file(path, "FORMAT", FORMAT_CONTENT.as_bytes())?;
    Ok(())
}

pub(super) fn format_present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path.join("FORMAT")) {
        Ok(_) => Ok(true), // Including dangling links: validate_format must reject them.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn publish_root_file(path: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let temporary = path.join(format!(".{name}.tmp-{}", Uuid::now_v7()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(temporary, path.join(name))?;
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

pub(super) fn validate_format(path: &Path) -> Result<()> {
    for (name, expected) in [
        ("FORMAT", FORMAT_CONTENT),
        ("CURRENT", "wal/MANIFEST.json\n"),
    ] {
        let metadata = fs::symlink_metadata(path.join(name))?;
        if !metadata.file_type().is_file() || metadata.len() != expected.len() as u64 {
            return Err(Error::IncompatibleFormat(format!(
                "invalid {name} root metadata"
            )));
        }
        if fs::read(path.join(name))? != expected.as_bytes() {
            return Err(Error::IncompatibleFormat(format!(
                "unsupported {name} root metadata"
            )));
        }
    }
    Ok(())
}
