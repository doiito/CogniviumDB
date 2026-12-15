//! Only the actual slot directory barrier can authorize selected-head replacement.
use std::path::Path;

use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::metadata_io;

pub(super) struct SlotDirectoryObligation {
    directory: [u8; 32],
}

pub(super) struct SyncedNamespace {
    directory: [u8; 32],
}

impl SlotDirectoryObligation {
    pub(super) fn new(directory: &Path) -> Self {
        Self {
            directory: digest(directory),
        }
    }

    pub(super) fn synchronize(
        self,
        directory: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<SyncedNamespace> {
        if self.directory != digest(directory) {
            return Err(super::corrupt());
        }
        metadata_io::sync_directory(directory, governor, context)?;
        Ok(SyncedNamespace {
            directory: self.directory,
        })
    }
}

impl SyncedNamespace {
    pub(super) fn replace_head(
        self,
        staged: &Path,
        destination: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        if staged.parent().map(digest) != Some(self.directory)
            || destination.parent().map(digest) != Some(self.directory)
            || destination.file_name() != Some(std::ffi::OsStr::new(super::HEAD_NAME))
        {
            return Err(super::corrupt());
        }
        metadata_io::rename(staged, destination, governor, context)
    }
}

fn digest(path: &Path) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    for component in path.components() {
        let bytes = component.as_os_str().as_encoded_bytes();
        hash.update(&(bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    *hash.finalize().as_bytes()
}

#[cfg(test)]
mod tests;
