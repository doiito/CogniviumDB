use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, VectorNormalization};
use cognivium_page_codec::PageCodecKey;
use serde::{Deserialize, Serialize};

pub(crate) const MIN_PAGE_BYTES: usize = 16 * 1024;
pub(crate) const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_STRING_BYTES: usize = 4_096;
pub(crate) const MAX_METADATA_BYTES: usize = 64 * 1024;
pub(crate) const MAX_ROOT_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const DIRECT_ROOT_TARGET_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_COLLISION_LEAVES: usize = 16;
pub(crate) const MIN_SCAN_EXTENT_BYTES: usize = 256 * 1024;
pub(crate) const MAX_SCAN_EXTENT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PagedVectorCompression {
    Raw,
    #[default]
    AdaptiveLz4Fast,
    AdaptiveZstdLevel1,
}

impl PagedVectorCompression {
    pub(crate) fn codec(self) -> Option<PageCodecKey> {
        match self {
            Self::Raw => None,
            Self::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
            Self::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        }
    }
}

impl PagedVectorConfig {
    pub(crate) fn scan_extent_bytes(&self) -> usize {
        self.data_page_bytes
            .saturating_mul(4)
            .clamp(MIN_SCAN_EXTENT_BYTES, MAX_SCAN_EXTENT_BYTES)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct PagedVectorConfig {
    pub dimension: u32,
    pub metric: VectorMetric,
    pub curvature: f64,
    pub normalization: VectorNormalization,
    pub data_page_bytes: usize,
    pub directory_leaf_bytes: usize,
    pub compression: PagedVectorCompression,
    pub max_page_expansion_ratio: usize,
    pub max_documents: u64,
    pub max_tenants: u64,
    pub max_pages: u64,
    pub max_overlay_documents: u64,
    pub max_query_k: u32,
    pub max_rerank_candidates: u32,
}

impl Default for PagedVectorConfig {
    fn default() -> Self {
        Self {
            dimension: 0,
            metric: VectorMetric::Cosine,
            curvature: 1.0,
            normalization: VectorNormalization::None,
            data_page_bytes: 256 * 1024,
            directory_leaf_bytes: 64 * 1024,
            compression: PagedVectorCompression::AdaptiveLz4Fast,
            max_page_expansion_ratio: 128,
            max_documents: 100_000_000,
            max_tenants: 10_000_000,
            max_pages: 10_000_000,
            max_overlay_documents: 100_000,
            max_query_k: 10_000,
            max_rerank_candidates: 100_000,
        }
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(PagedVectorConfig, Vec<u8>, Digest)> {
    let config: PagedVectorConfig = serde_json::from_slice(bytes)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

pub(crate) fn validate_config(config: &PagedVectorConfig) -> Result<()> {
    let minimum_record = usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(2 + 1 + 8));
    if config.dimension == 0
        || config.dimension > 65_536
        || (config.metric == VectorMetric::Lorentz && config.dimension < 2)
        || !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES).contains(&config.data_page_bytes)
        || !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES).contains(&config.directory_leaf_bytes)
        || minimum_record.is_none_or(|bytes| bytes > config.data_page_bytes)
        || config.max_page_expansion_ratio == 0
        || config.max_page_expansion_ratio > 4_096
        || config.max_documents == 0
        || config.max_tenants == 0
        || config.max_pages == 0
        || config.max_overlay_documents == 0
        || config.max_query_k == 0
        || config.max_rerank_candidates == 0
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "paged vector configuration or hard limits are invalid",
        ));
    }
    let metric = VectorMetricSpec::new(config.metric, config.curvature)
        .map_err(|error| StableError::new(error.code, error.message))?;
    cognivium_index_api::validate_normalization(metric, config.normalization)
        .map_err(|error| StableError::new(error.code, error.message))?;
    Ok(())
}

impl PagedVectorConfig {
    pub(crate) fn metric_spec(&self) -> VectorMetricSpec {
        VectorMetricSpec {
            metric: self.metric,
            curvature: self.curvature,
        }
    }

    pub(crate) fn prepare_stored_vector<'a>(
        &self,
        vector: &'a [f32],
    ) -> Result<std::borrow::Cow<'a, [f32]>> {
        validate_dimension(self, vector)?;
        cognivium_index_api::prepare_stored_vector(self.metric_spec(), self.normalization, vector)
            .map_err(|error| StableError::new(error.code, error.message))
    }

    pub(crate) fn prepare_query_vector<'a>(
        &self,
        vector: &'a [f32],
    ) -> Result<std::borrow::Cow<'a, [f32]>> {
        validate_dimension(self, vector)?;
        cognivium_index_api::prepare_query_vector(self.metric_spec(), self.normalization, vector)
            .map_err(|error| StableError::new(error.code, error.message))
    }

    pub(crate) fn validate_stored_vector(&self, vector: &[f32]) -> Result<()> {
        validate_dimension(self, vector)?;
        cognivium_index_api::validate_persisted_vector(
            self.metric_spec(),
            self.normalization,
            vector,
        )
        .map_err(|error| StableError::new(error.code, error.message))
    }
}

fn validate_dimension(config: &PagedVectorConfig, vector: &[f32]) -> Result<()> {
    if vector.len() != usize::try_from(config.dimension).unwrap_or(usize::MAX) {
        Err(StableError::new(
            "INVALID_VECTOR",
            "vector dimension does not match the configured dimension",
        ))
    } else {
        Ok(())
    }
}
