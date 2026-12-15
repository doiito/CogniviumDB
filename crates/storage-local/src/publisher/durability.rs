//! File-content facts and a stronger receipt issued after a full path commit.
use std::fs::Metadata;

#[derive(Debug)]
pub(crate) struct FileSyncReceipt {
    metadata: Metadata,
}

impl FileSyncReceipt {
    pub(super) fn from_synced(metadata: Metadata) -> Self {
        Self { metadata }
    }

    pub(crate) fn matches(&self, current: &Metadata) -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let old = &self.metadata;
            old.is_file()
                && current.is_file()
                && old.dev() == current.dev()
                && old.ino() == current.ino()
                && old.mode() == current.mode()
                && old.nlink() == current.nlink()
                && old.uid() == current.uid()
                && old.gid() == current.gid()
                && old.rdev() == current.rdev()
                && old.len() == current.len()
                && old.mtime() == current.mtime()
                && old.mtime_nsec() == current.mtime_nsec()
                && old.ctime() == current.ctime()
                && old.ctime_nsec() == current.ctime_nsec()
        }
        #[cfg(not(unix))]
        {
            let _ = (&self.metadata, current);
            false
        }
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct ImmutableSyncReceipt(FileSyncReceipt);

#[cfg(test)]
impl ImmutableSyncReceipt {
    pub(super) fn from_synced(metadata: Metadata) -> Self {
        Self(FileSyncReceipt::from_synced(metadata))
    }

    pub(crate) fn matches(&self, current: &Metadata) -> bool {
        self.0.matches(current)
    }

    pub(crate) fn into_file_sync(self) -> FileSyncReceipt {
        self.0
    }
}

#[cfg(test)]
mod tests;
