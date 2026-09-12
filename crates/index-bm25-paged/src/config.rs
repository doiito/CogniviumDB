use cognivium_common::{Digest, Result, StableError};
use cognivium_index_bm25_core::{Bm25Config, analyzer_id};
use cognivium_page_codec::PageCodecKey;
use serde::{Deserialize, Serialize};

pub(crate) const MIN_PAGE_BYTES: usize = 16 * 1024;
pub(crate) const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_STRING_BYTES: usize = 4_096;
pub(crate) const MAX_METADATA_BYTES: usize = 64 * 1024;
pub(crate) const MAX_TOP_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_COLLISION_LEAVES: usize = 16;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PagedFullTextCompression {
    #[default]
    Raw,
    AdaptiveLz4Fast,
    AdaptiveZstdLevel1,
}

impl PagedFullTextCompression {
    pub(crate) fn codec(self) -> Option<PageCodecKey> {
        match self {
            Self::Raw => None,
            Self::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
            Self::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct PagedFullTextConfig {
    #[serde(flatten)]
    pub bm25: Bm25Config,
    pub data_page_bytes: usize,
    pub directory_leaf_bytes: usize,
    pub max_document_metadata_bytes: usize,
    pub compression: PagedFullTextCompression,
    pub max_page_expansion_ratio: usize,
    pub max_terms: u64,
    pub max_tenants: u64,
    pub max_pages: u64,
    pub max_query_io_bytes: u64,
    pub max_query_candidates: u64,
    pub max_apply_io_bytes: u64,
    pub max_buffered_build_bytes: u64,
    pub max_overlay_terms: u64,
    pub max_overlay_positions: u64,
    pub max_overlay_bytes: u64,
}

impl Default for PagedFullTextConfig {
    fn default() -> Self {
        Self {
            bm25: Bm25Config::default(),
            data_page_bytes: 256 * 1024,
            directory_leaf_bytes: 64 * 1024,
            max_document_metadata_bytes: 16 * 1024 * 1024,
            compression: PagedFullTextCompression::Raw,
            max_page_expansion_ratio: 4_096,
            max_terms: 100_000_000,
            max_tenants: 10_000_000,
            max_pages: 100_000_000,
            max_query_io_bytes: 512 * 1024 * 1024,
            max_query_candidates: 10_000_000,
            max_apply_io_bytes: 64 * 1024 * 1024,
            max_buffered_build_bytes: 256 * 1024 * 1024,
            max_overlay_terms: 10_000_000,
            max_overlay_positions: 100_000_000,
            max_overlay_bytes: 1024 * 1024 * 1024,
        }
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(PagedFullTextConfig, Vec<u8>, Digest)> {
    let config: PagedFullTextConfig = serde_json::from_slice(bytes)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

fn validate_config(config: &PagedFullTextConfig) -> Result<()> {
    let bm25 = serde_json::to_vec(&config.bm25)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    cognivium_index_bm25_core::parse_config(&bm25)?;
    analyzer_id(&config.bm25)?;
    if !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES).contains(&config.data_page_bytes)
        || !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES).contains(&config.directory_leaf_bytes)
        || config.max_document_metadata_bytes < config.data_page_bytes
        || config.max_document_metadata_bytes > 64 * 1024 * 1024
        || config.max_page_expansion_ratio == 0
        || config.max_page_expansion_ratio > 4_096
        || config.max_terms == 0
        || config.max_tenants == 0
        || config.max_pages == 0
        || config.max_query_io_bytes == 0
        || config.max_query_candidates == 0
        || config.max_apply_io_bytes == 0
        || config.max_buffered_build_bytes == 0
        || config.max_overlay_terms == 0
        || config.max_overlay_positions == 0
        || config.max_overlay_bytes == 0
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "paged full-text page shape or hard limits are invalid",
        ));
    }
    Ok(())
}
