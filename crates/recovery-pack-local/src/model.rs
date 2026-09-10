use crate::PackCompression;
use cognivium_common::Digest;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackDescriptor {
    pub format_version: u16,
    pub file_name: String,
    pub bytes: u64,
    pub digest: Digest,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub page_decoded_bytes: usize,
    pub page_count: u64,
    pub raw_pages: u64,
    pub compressed_pages: u64,
    pub compression: PackCompression,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedPack {
    pub path: PathBuf,
    pub descriptor: PackDescriptor,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackInspection {
    pub descriptor: PackDescriptor,
    pub decoded_bytes: u64,
    pub maximum_decoded_page_bytes: usize,
    pub maximum_encoded_page_bytes: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReclaimReport {
    pub deleted_files: u64,
    pub deleted_bytes: u64,
    pub pending_files: u64,
    pub directory_sync_pending: bool,
    pub last_error_code: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    DirectoryCreated,
    TemporaryCreated,
    FileHeaderWritten,
    PageHeaderWritten,
    PagePayloadWritten,
    BeforeFlush,
    Flushed,
    BeforeFileSync,
    FileSynced,
    BeforeLink,
    Linked,
    TemporaryRemoved,
    BeforeDirectorySync,
    DirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl FaultPoint {
    pub const ALL: [Self; 14] = [
        Self::DirectoryCreated,
        Self::TemporaryCreated,
        Self::FileHeaderWritten,
        Self::PageHeaderWritten,
        Self::PagePayloadWritten,
        Self::BeforeFlush,
        Self::Flushed,
        Self::BeforeFileSync,
        Self::FileSynced,
        Self::BeforeLink,
        Self::Linked,
        Self::TemporaryRemoved,
        Self::BeforeDirectorySync,
        Self::DirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;

#[derive(Debug, Default)]
pub(crate) struct Hooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}

impl Hooks {
    pub fn hit(&self, _point: FaultPoint) -> cognivium_common::Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(_point).map_err(|error| {
            cognivium_common::StableError::new("RECOVERY_PACK_INJECTED_IO", error.to_string())
        })?;
        Ok(())
    }
}
