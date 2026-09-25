use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{VectorBuildSpec, VectorMetric, VectorMetricSpec, VectorNormalization};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct AnnConfig {
    pub algorithm_id: String,
    pub dimension: u32,
    pub metric: VectorMetric,
    pub curvature: f64,
    pub normalization: VectorNormalization,
    pub max_neighbors: u16,
    pub max_layers: u8,
    pub build_seed: u64,
    pub max_visits: u32,
    pub rerank_factor: u16,
    pub min_recall: f32,
    pub recall_sample_size: u32,
    pub recall_k: u32,
    pub max_documents: u64,
    pub max_overlay_documents: u64,
}

impl Default for AnnConfig {
    fn default() -> Self {
        Self {
            algorithm_id: "builtin.vector.graph".into(),
            dimension: 0,
            metric: VectorMetric::Cosine,
            curvature: 1.0,
            normalization: VectorNormalization::None,
            max_neighbors: 16,
            max_layers: 12,
            build_seed: 7,
            max_visits: 4_096,
            rerank_factor: 8,
            min_recall: 0.95,
            recall_sample_size: 128,
            recall_k: 10,
            max_documents: 10_000_000,
            max_overlay_documents: 100_000,
        }
    }
}

impl AnnConfig {
    pub(crate) fn spec(&self) -> VectorBuildSpec {
        VectorBuildSpec {
            dimension: self.dimension,
            metric: self.metric,
            curvature: self.curvature,
            normalization: self.normalization,
            max_neighbors: self.max_neighbors,
            max_layers: self.max_layers,
            build_seed: self.build_seed,
        }
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(AnnConfig, Vec<u8>, Digest)> {
    let config: AnnConfig = serde_json::from_slice(bytes)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

pub(crate) fn algorithm_id(config: &AnnConfig) -> Result<ProviderId> {
    ProviderId::parse(config.algorithm_id.clone())
        .map_err(|_| StableError::new("INVALID_INDEX_CONFIG", "algorithm_id is invalid"))
}

fn validate_config(config: &AnnConfig) -> Result<()> {
    if config.dimension == 0
        || config.dimension > 65_536
        || (config.metric == VectorMetric::Lorentz && config.dimension < 2)
        || !(2..=256).contains(&config.max_neighbors)
        || config.max_layers == 0
        || config.max_layers > 32
        || config.max_visits == 0
        || config.rerank_factor == 0
        || !config.min_recall.is_finite()
        || !(0.0..=1.0).contains(&config.min_recall)
        || config.recall_sample_size == 0
        || config.recall_k == 0
        || config.max_documents == 0
        || config.max_overlay_documents == 0
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "ANN configuration or resource limits are invalid",
        ));
    }
    let metric = VectorMetricSpec::new(config.metric, config.curvature)
        .map_err(|error| StableError::new(error.code, error.message))?;
    cognivium_index_api::validate_normalization(metric, config.normalization)
        .map_err(|error| StableError::new(error.code, error.message))?;
    algorithm_id(config)?;
    Ok(())
}
