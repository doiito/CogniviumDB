use crate::PackCompression;
use cognivium_common::Digest;
use cognivium_page_codec::PageCodecUsage;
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
    pub codec_usage: RecoveryPackCodecUsage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackInspection {
    pub descriptor: PackDescriptor,
    pub decoded_bytes: u64,
    pub maximum_decoded_page_bytes: usize,
    pub maximum_encoded_page_bytes: usize,
    pub codec_usage: RecoveryPackCodecUsage,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RecoveryPackCodecUsage {
    pub raw_pages: u64,
    pub compressed_pages: u64,
    pub compression_attempts: u64,
    pub compression_probe_calls: u64,
    pub compression_probe_input_bytes: u64,
    pub compression_prescreen_rejected_pages: u64,
    pub compression_accepted_pages: u64,
    pub compression_fallback_pages: u64,
    pub encoded_crc_calls: u64,
    pub encoded_crc_bytes: u64,
    pub decoded_crc_calls: u64,
    pub decoded_crc_bytes: u64,
    pub record_crc_calls: u64,
    pub record_crc_bytes: u64,
    pub codec: PageCodecUsage,
}

impl RecoveryPackCodecUsage {
    pub fn saturating_merge(&mut self, other: Self) {
        self.raw_pages = self.raw_pages.saturating_add(other.raw_pages);
        self.compressed_pages = self.compressed_pages.saturating_add(other.compressed_pages);
        self.compression_attempts = self
            .compression_attempts
            .saturating_add(other.compression_attempts);
        self.compression_probe_calls = self
            .compression_probe_calls
            .saturating_add(other.compression_probe_calls);
        self.compression_probe_input_bytes = self
            .compression_probe_input_bytes
            .saturating_add(other.compression_probe_input_bytes);
        self.compression_prescreen_rejected_pages = self
            .compression_prescreen_rejected_pages
            .saturating_add(other.compression_prescreen_rejected_pages);
        self.compression_accepted_pages = self
            .compression_accepted_pages
            .saturating_add(other.compression_accepted_pages);
        self.compression_fallback_pages = self
            .compression_fallback_pages
            .saturating_add(other.compression_fallback_pages);
        self.encoded_crc_calls = self
            .encoded_crc_calls
            .saturating_add(other.encoded_crc_calls);
        self.encoded_crc_bytes = self
            .encoded_crc_bytes
            .saturating_add(other.encoded_crc_bytes);
        self.decoded_crc_calls = self
            .decoded_crc_calls
            .saturating_add(other.decoded_crc_calls);
        self.decoded_crc_bytes = self
            .decoded_crc_bytes
            .saturating_add(other.decoded_crc_bytes);
        self.record_crc_calls = self.record_crc_calls.saturating_add(other.record_crc_calls);
        self.record_crc_bytes = self.record_crc_bytes.saturating_add(other.record_crc_bytes);
        self.codec.saturating_merge(other.codec);
    }

    pub fn invariants_hold(self) -> bool {
        self.compression_probe_calls
            == self
                .compression_prescreen_rejected_pages
                .saturating_add(self.compression_attempts)
            && self.compression_attempts
                == self
                    .compression_accepted_pages
                    .saturating_add(self.compression_fallback_pages)
                    .saturating_add(self.codec.failures)
            && self.compression_accepted_pages <= self.compressed_pages
            && self.encoded_crc_calls == self.raw_pages.saturating_add(self.compressed_pages)
            && self.decoded_crc_calls == self.compressed_pages
    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReclaimFaultPoint {
    BeforeDelete,
    Deleted,
    BeforeDirectorySync,
    DirectorySynced,
}

impl ReclaimFaultPoint {
    #[cfg(any(test, feature = "fault-injection"))]
    pub const ALL: [Self; 4] = [
        Self::BeforeDelete,
        Self::Deleted,
        Self::BeforeDirectorySync,
        Self::DirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type ReclaimFaultController = cognivium_testkit::fault::FaultController<ReclaimFaultPoint>;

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

#[derive(Debug, Default)]
pub(crate) struct ReclaimHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: ReclaimFaultController,
}

impl ReclaimHooks {
    pub fn hit(&self, _point: ReclaimFaultPoint) -> cognivium_common::Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(_point).map_err(|error| {
            cognivium_common::StableError::new(
                "RECOVERY_PACK_RECLAIM_INJECTED_IO",
                error.to_string(),
            )
        })?;
        Ok(())
    }
}
