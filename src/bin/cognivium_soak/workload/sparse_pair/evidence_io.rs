//! Small acceptance metadata only; never reads model payloads or backup members.
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::process::{Command, Stdio};

pub(super) type Result<T> = std::result::Result<T, &'static str>;

pub(super) fn read(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    use rustix::fs::{Mode, OFlags, open};
    if !path.is_absolute()
        || maximum == 0
        || maximum > 16 * 1024 * 1024
        || std::fs::canonicalize(path).map_err(|_| "SPARSE_PAIR_FILE")? != path
    {
        return Err("SPARSE_PAIR_FILE");
    }
    let mut file = File::from(
        open(
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(|_| "SPARSE_PAIR_FILE")?,
    );
    let before = file.metadata().map_err(|_| "SPARSE_PAIR_FILE")?;
    if !before.is_file() || before.len() == 0 || before.len() > maximum as u64 {
        return Err("SPARSE_PAIR_FILE_BOUND");
    }
    let mut bytes = Vec::with_capacity(before.len() as usize);
    (&mut file)
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "SPARSE_PAIR_FILE")?;
    let after = file.metadata().map_err(|_| "SPARSE_PAIR_FILE")?;
    let stamp = |m: &std::fs::Metadata| {
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    if stamp(&before) != stamp(&after)
        || bytes.len() as u64 != before.len()
        || bytes.len() > maximum
    {
        return Err("SPARSE_PAIR_FILE_CHANGED");
    }
    Ok(bytes)
}

pub(super) fn write_new(path: &Path, value: &impl serde::Serialize) -> Result<()> {
    let bytes = super::journal::encode(value).map_err(|_| "SPARSE_PAIR_REPORT_BOUND")?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| "SPARSE_PAIR_REPORT_IO")?;
    file.write_all(&bytes)
        .and_then(|()| file.flush())
        .and_then(|()| file.sync_all())
        .map_err(|_| "SPARSE_PAIR_REPORT_IO")?;
    File::open(path.parent().ok_or("SPARSE_PAIR_REPORT_IO")?)
        .and_then(|parent| parent.sync_all())
        .map_err(|_| "SPARSE_PAIR_REPORT_IO")
}

pub(super) fn self_sha256() -> Result<String> {
    // stdin pins the running executable inode, not a possibly replaced pathname.
    let executable = File::open("/proc/self/exe").map_err(|_| "SPARSE_PAIR_EXECUTABLE")?;
    let mut child = Command::new("sha256sum")
        .stdin(Stdio::from(executable))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "SPARSE_PAIR_EXECUTABLE")?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .ok_or("SPARSE_PAIR_EXECUTABLE")?
        .take(129)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > 128 {
        let _ = child.kill();
    }
    let status = child.wait().map_err(|_| "SPARSE_PAIR_EXECUTABLE")?;
    if read.is_err() || bytes.len() > 128 || !status.success() {
        return Err("SPARSE_PAIR_EXECUTABLE");
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| "SPARSE_PAIR_EXECUTABLE")?;
    let hash = text
        .strip_suffix("  -\n")
        .filter(|value| hex(value, 64))
        .ok_or("SPARSE_PAIR_EXECUTABLE")?;
    Ok(hash.to_owned())
}

pub(super) fn hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_reads_are_bounded_regular_and_no_aliases() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("metadata");
        std::fs::write(&file, b"test").unwrap();
        assert_eq!(read(&file, 4).unwrap(), b"test");
        assert!(read(&file, 3).is_err());
        assert!(read(root.path(), 4096).is_err());
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&file, &alias).unwrap();
        assert!(read(&alias, 4096).is_err());
        assert!(read(&file, 0).is_err());
    }

    #[test]
    fn private_control_evidence_cannot_overwrite_an_existing_result() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("setup.json");
        write_new(&path, &serde_json::json!({"state":"failed"})).unwrap();
        assert!(write_new(&path, &serde_json::json!({"state":"passed"})).is_err());
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(hex(&self_sha256().unwrap(), 64));
    }
}
