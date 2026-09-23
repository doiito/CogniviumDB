use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};

const MAX_TOKEN_BYTES: u64 = 16 * 1024;
const MAX_TOKEN_FILE_BYTES: u64 = MAX_TOKEN_BYTES + 2;

/// Reads a bounded bearer token from a stable, private regular-file identity.
/// One trailing LF or CRLF is accepted but never included in the token.
pub(crate) fn read_private_token(
    path: &Path,
    label: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(format!("{label} must be an absolute UTF-8 path").into());
    }
    let named = fs::symlink_metadata(path)?;
    if named.file_type().is_symlink() || !named.is_file() {
        return Err(format!("{label} must be an existing non-symlink regular file").into());
    }
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::MetadataExt;

        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?;
        let file = File::from(descriptor);
        let opened = file.metadata()?;
        if !opened.is_file() || (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
            return Err(format!("{label} identity changed while opening").into());
        }
        file
    };
    #[cfg(not(unix))]
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if metadata.len() > MAX_TOKEN_FILE_BYTES {
        return Err(format!("{label} exceeds 16386 bytes").into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o077 != 0 {
            return Err(format!("{label} must not grant group or other permissions").into());
        }
    }
    let capacity = usize::try_from(metadata.len())
        .map_err(|_| format!("{label} length exceeds this architecture"))?;
    let mut bytes = Vec::with_capacity(capacity);
    file.take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err(format!("{label} exceeds 16386 bytes").into());
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    let token = String::from_utf8(bytes).map_err(|_| format!("{label} is not UTF-8"))?;
    if !(8..=MAX_TOKEN_BYTES as usize).contains(&token.len())
        || token.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(format!("{label} has an invalid token").into());
    }
    Ok(token)
}
