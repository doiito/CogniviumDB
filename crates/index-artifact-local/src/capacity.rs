use std::io;
use std::path::Path;

pub(crate) fn available_bytes(path: &Path) -> io::Result<u64> {
    let stats = rustix::fs::statvfs(path).map_err(io::Error::from)?;
    stats.f_bavail.checked_mul(stats.f_frsize).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "filesystem available byte count overflow",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_filesystem_reports_nonzero_available_bytes() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        assert!(available_bytes(root.path()).unwrap() > 0);
    }
}
