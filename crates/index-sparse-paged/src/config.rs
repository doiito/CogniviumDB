use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::sparse::SparseModelIdentity;
use serde::{Deserialize, Serialize};

use crate::{BufferedSparseArtifactLimits, PagedSparseQueryLimits, SparseDeltaLimits};

const MAX_OPEN_DEADLINE_MILLIS: u64 = 300_000;
const MAX_SCRUB_BUFFER_BYTES: u32 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SparseExternalBuildConfig {
    pub run_memory_bytes: u64,
    pub read_window_bytes: u32,
    pub fan_in: u16,
    pub maximum_runs: u32,
    pub maximum_merge_passes: u16,
    pub maximum_scratch_bytes: u64,
    pub maximum_final_bytes: u64,
}

impl Default for SparseExternalBuildConfig {
    fn default() -> Self {
        Self {
            run_memory_bytes: 16 * 1024 * 1024,
            read_window_bytes: 256 * 1024,
            fan_in: 16,
            maximum_runs: 4_096,
            maximum_merge_passes: 16,
            maximum_scratch_bytes: 2 * 1024 * 1024 * 1024 * 1024,
            maximum_final_bytes: 2 * 1024 * 1024 * 1024 * 1024,
        }
    }
}

impl SparseExternalBuildConfig {
    fn validate(self) -> Result<Self> {
        if !(64 * 1024..=1024 * 1024 * 1024).contains(&self.run_memory_bytes)
            || !(4 * 1024..=4 * 1024 * 1024).contains(&self.read_window_bytes)
            || !(2..=256).contains(&self.fan_in)
            || self.maximum_runs == 0
            || self.maximum_merge_passes == 0
            || u64::from(self.read_window_bytes) > self.run_memory_bytes
            || self.maximum_scratch_bytes < self.run_memory_bytes
            || self.maximum_final_bytes == 0
        {
            return Err(invalid("sparse external build limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PagedSparseConfig {
    pub model: SparseModelIdentity,
    pub build: BufferedSparseArtifactLimits,
    pub query: PagedSparseQueryLimits,
    pub delta: SparseDeltaLimits,
    #[serde(default)]
    pub external: SparseExternalBuildConfig,
    pub maximum_open_io_bytes: u64,
    pub open_deadline_millis: u64,
    pub scrub_buffer_bytes: u32,
    /// Local limit for live and reader-pinned retired overlay generations.
    pub overlay_pool_bytes: u64,
}

impl PagedSparseConfig {
    /// Lower bound for a nonempty query under the configured posting read envelope.
    /// Concurrent requests, more candidates and full semantic scrub need additional memory.
    pub fn minimum_query_memory_bytes(&self) -> Result<usize> {
        self.validate()?;
        crate::query::query_memory_bytes(self.query, 1, 1)
    }

    pub fn validate(&self) -> Result<()> {
        self.model.validate()?;
        self.build.validate()?;
        self.query.validate(self.model.vocabulary_size)?;
        self.delta.validate(self.model.vocabulary_size)?;
        self.external.validate()?;
        let required_overlay_pool = self
            .delta
            .maximum_resident_bytes
            .checked_mul(2)
            .ok_or_else(|| invalid("paged sparse overlay pool requirement overflows"))?;
        let required_open_io = u64::from(self.build.meta.maximum_meta_bytes)
            .checked_add(72)
            .and_then(|value| {
                value.checked_add(u64::from(self.build.postings.directory.maximum_root_bytes))
            })
            .and_then(|value| value.checked_add(80))
            .and_then(|value| value.checked_add(u64::from(self.build.documents.maximum_root_bytes)))
            .ok_or_else(|| invalid("paged sparse open I/O requirement overflows"))?;
        if self.build.postings.directory != self.query.terms
            || self.build.documents != self.query.documents
            || self.build.postings.page != self.query.postings.page
            || self.build.meta != self.query.meta
            || self.build.maximum_entries_per_document != self.delta.maximum_entries_per_document
            || self.build.documents.maximum_entries != self.delta.maximum_documents
            || self.build.documents.maximum_total_sparse_entries != self.delta.maximum_total_entries
            || self.build.postings.maximum_postings_bytes
                > self.build.meta.maximum_binary_file_bytes
            || self.build.postings.directory.maximum_directory_bytes
                > self.build.meta.maximum_binary_file_bytes
            || self.build.documents.maximum_directory_bytes
                > self.build.meta.maximum_binary_file_bytes
            || self.maximum_open_io_bytes < required_open_io
            || self.open_deadline_millis == 0
            || self.open_deadline_millis > MAX_OPEN_DEADLINE_MILLIS
            || self.scrub_buffer_bytes == 0
            || self.scrub_buffer_bytes > MAX_SCRUB_BUFFER_BYTES
            || self.delta.maximum_resident_bytes > usize::MAX as u64
            || self.overlay_pool_bytes < required_overlay_pool
            || self.overlay_pool_bytes > usize::MAX as u64
        {
            return Err(invalid(
                "paged sparse configuration limits are inconsistent",
            ));
        }
        Ok(())
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(PagedSparseConfig, Vec<u8>, Digest)> {
    let config: PagedSparseConfig = serde_json::from_slice(bytes)
        .map_err(|error| invalid(format!("paged sparse configuration is invalid: {error}")))?;
    config.validate()?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|error| invalid(format!("paged sparse configuration is invalid: {error}")))?;
    Ok((config, canonical.clone(), Digest::blake3(&canonical)))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_INDEX_CONFIG", message)
}
