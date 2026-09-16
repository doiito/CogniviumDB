use std::path::{Path, PathBuf};

use cognivium_common::stream_io::FileIntegrity;

/// One fully verified member of a replication recovery anchor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationBackupFile {
    pub relative_path: PathBuf,
    pub source: PathBuf,
    pub integrity: FileIntegrity,
}

impl ReplicationBackupFile {
    pub(crate) fn new(
        relative_path: impl AsRef<Path>,
        source: PathBuf,
        integrity: FileIntegrity,
    ) -> Self {
        Self {
            relative_path: relative_path.as_ref().to_path_buf(),
            source,
            integrity,
        }
    }
}
