use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::partitioning::VectorPartitioningSpec;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::{VectorMetric, VectorMetricSpec, VectorNormalization};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

pub(crate) const MIN_PAGE_BYTES: usize = 16 * 1024;
pub(crate) const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_STRING_BYTES: usize = 4_096;
pub(crate) const MIN_SCAN_EXTENT_BYTES: usize = 256 * 1024;
pub(crate) const MAX_SCAN_EXTENT_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_CANDIDATE_MODEL_FILE_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_CANDIDATE_MODEL_RESIDENT_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_PARTITION_MODEL_FILE_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_PARTITION_MODEL_RESIDENT_BYTES: u64 = 1024 * 1024 * 1024;
const ABSOLUTE_MODEL_BYTES_LIMIT: u64 = 16 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PagedVectorCompression {
    Raw,
    #[default]
    AdaptiveLz4Fast,
    AdaptiveZstdLevel1,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PagedVectorCandidateQuantization {
    pub provider_id: String,
    pub build_seed: u64,
    pub rerank_factor: u16,
    pub exact_scan_threshold: u64,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub rerank_max_gap_bytes: usize,
    #[serde(
        default = "default_candidate_model_file_bytes",
        skip_serializing_if = "is_default_candidate_model_file_bytes"
    )]
    pub maximum_model_file_bytes: u64,
    #[serde(
        default = "default_candidate_model_resident_bytes",
        skip_serializing_if = "is_default_candidate_model_resident_bytes"
    )]
    pub maximum_model_resident_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PagedVectorPartitioning {
    pub provider_id: String,
    pub build_seed: u64,
    pub partition_count: u32,
    pub max_training_vectors: u64,
    pub training_iterations: u16,
    pub nprobe: u32,
    pub max_partitions_per_tenant: u32,
    pub maximum_partition_skew_permille: u32,
    pub point_route_node_bytes: usize,
    pub partition_directory_node_bytes: usize,
    #[serde(
        default = "default_partition_model_file_bytes",
        skip_serializing_if = "is_default_partition_model_file_bytes"
    )]
    pub maximum_model_file_bytes: u64,
    #[serde(
        default = "default_partition_model_resident_bytes",
        skip_serializing_if = "is_default_partition_model_resident_bytes"
    )]
    pub maximum_model_resident_bytes: u64,
}

impl Default for PagedVectorPartitioning {
    fn default() -> Self {
        Self {
            provider_id: "builtin.vector.partition.centroid".into(),
            build_seed: 7,
            partition_count: 256,
            max_training_vectors: 100_000,
            training_iterations: 12,
            nprobe: 8,
            max_partitions_per_tenant: 256,
            maximum_partition_skew_permille: 8_000,
            point_route_node_bytes: 64 * 1024,
            partition_directory_node_bytes: 64 * 1024,
            maximum_model_file_bytes: DEFAULT_PARTITION_MODEL_FILE_BYTES,
            maximum_model_resident_bytes: DEFAULT_PARTITION_MODEL_RESIDENT_BYTES,
        }
    }
}

impl PagedVectorPartitioning {
    pub(crate) fn provider(&self) -> Result<ProviderId> {
        ProviderId::parse(self.provider_id.clone()).map_err(|_| {
            StableError::new(
                "INVALID_INDEX_CONFIG",
                "partitioning provider_id is invalid",
            )
        })
    }

    pub(crate) fn spec(&self, config: &PagedVectorConfig) -> VectorPartitioningSpec {
        VectorPartitioningSpec {
            dimension: config.dimension,
            metric: config.metric,
            curvature_bits: config.curvature.to_bits(),
            build_seed: self.build_seed,
            partition_count: self.partition_count,
            max_training_vectors: self.max_training_vectors,
            training_iterations: self.training_iterations,
        }
    }
}

impl Default for PagedVectorCandidateQuantization {
    fn default() -> Self {
        Self {
            provider_id: "builtin.vector.segmented-rabitq4".into(),
            build_seed: 7,
            rerank_factor: 8,
            exact_scan_threshold: 4_096,
            rerank_max_gap_bytes: 0,
            maximum_model_file_bytes: DEFAULT_CANDIDATE_MODEL_FILE_BYTES,
            maximum_model_resident_bytes: DEFAULT_CANDIDATE_MODEL_RESIDENT_BYTES,
        }
    }
}

impl PagedVectorCandidateQuantization {
    pub(crate) fn provider(&self) -> Result<ProviderId> {
        ProviderId::parse(self.provider_id.clone()).map_err(|_| {
            StableError::new(
                "INVALID_INDEX_CONFIG",
                "candidate quantization provider_id is invalid",
            )
        })
    }

    pub(crate) fn spec(&self, config: &PagedVectorConfig) -> VectorQuantizationSpec {
        VectorQuantizationSpec {
            dimension: config.dimension,
            metric: config.metric,
            curvature_bits: config.curvature.to_bits(),
            build_seed: self.build_seed,
        }
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_quantization: Option<PagedVectorCandidateQuantization>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioning: Option<PagedVectorPartitioning>,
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
            candidate_quantization: None,
            partitioning: None,
        }
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(PagedVectorConfig, Vec<u8>, Digest)> {
    let mut config: PagedVectorConfig = serde_json::from_slice(bytes)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    apply_format_1_3_defaults(&mut config)?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

/// Completes the only pre-release disk format with a production-safe provider
/// pair. The small/metric-neutral path is exact and single-partition; the
/// high-dimensional L2/cosine path uses the bounded approximate providers.
/// Explicit provider selections are never rewritten.
fn apply_format_1_3_defaults(config: &mut PagedVectorConfig) -> Result<()> {
    const APPROXIMATE_CANDIDATE: &str = "builtin.vector.segmented-rabitq4";
    const APPROXIMATE_PARTITIONER: &str = "builtin.vector.partition.centroid";
    let metric_supports_approximation =
        config.dimension >= 64 && matches!(config.metric, VectorMetric::L2 | VectorMetric::Cosine);
    let approximate_candidate_default = metric_supports_approximation
        && config
            .partitioning
            .as_ref()
            .is_none_or(|partitioning| partitioning.provider_id == APPROXIMATE_PARTITIONER);
    let approximate_partition_default = metric_supports_approximation
        && config
            .candidate_quantization
            .as_ref()
            .is_none_or(|candidate| candidate.provider_id == APPROXIMATE_CANDIDATE);
    if config.candidate_quantization.is_none() {
        let rerank_capacity = config.max_rerank_candidates / config.max_query_k.max(1);
        if rerank_capacity == 0 {
            return Err(StableError::new(
                "INVALID_INDEX_CONFIG",
                "max_rerank_candidates must cover at least max_query_k",
            ));
        }
        let model_file_bytes = if approximate_candidate_default {
            u64::from(config.dimension)
                .checked_mul(32)
                .and_then(|bytes| bytes.checked_add(1024 * 1024))
                .ok_or_else(|| {
                    StableError::new(
                        "INVALID_INDEX_CONFIG",
                        "default candidate model limit overflows",
                    )
                })?
        } else {
            1024 * 1024
        };
        config.candidate_quantization = Some(PagedVectorCandidateQuantization {
            provider_id: if approximate_candidate_default {
                APPROXIMATE_CANDIDATE.into()
            } else {
                "builtin.vector.segmented-exact-fp32".into()
            },
            rerank_factor: u16::try_from(rerank_capacity.min(8)).unwrap_or(8),
            exact_scan_threshold: config.max_documents.min(4_096),
            maximum_model_file_bytes: model_file_bytes,
            maximum_model_resident_bytes: model_file_bytes.checked_mul(2).ok_or_else(|| {
                StableError::new(
                    "INVALID_INDEX_CONFIG",
                    "default candidate resident limit overflows",
                )
            })?,
            ..PagedVectorCandidateQuantization::default()
        });
    }
    if config.partitioning.is_none() {
        config.partitioning = Some(if approximate_partition_default {
            let partition_count = u32::try_from(config.max_documents.min(256)).unwrap_or(256);
            let model_file_bytes = u64::from(config.dimension)
                .checked_mul(u64::from(partition_count))
                .and_then(|elements| elements.checked_mul(4))
                .and_then(|bytes| bytes.checked_add(1024 * 1024))
                .ok_or_else(|| {
                    StableError::new(
                        "INVALID_INDEX_CONFIG",
                        "default partition model limit overflows",
                    )
                })?;
            PagedVectorPartitioning {
                partition_count,
                max_training_vectors: config.max_documents.min(100_000),
                nprobe: partition_count.min(8),
                max_partitions_per_tenant: partition_count,
                maximum_model_file_bytes: model_file_bytes,
                maximum_model_resident_bytes: model_file_bytes.checked_mul(2).ok_or_else(|| {
                    StableError::new(
                        "INVALID_INDEX_CONFIG",
                        "default partition resident limit overflows",
                    )
                })?,
                ..PagedVectorPartitioning::default()
            }
        } else {
            PagedVectorPartitioning {
                provider_id: "builtin.vector.partition.single".into(),
                partition_count: 1,
                max_training_vectors: 1,
                training_iterations: 1,
                nprobe: 1,
                max_partitions_per_tenant: 1,
                maximum_partition_skew_permille: 1_000,
                maximum_model_file_bytes: 1024 * 1024,
                maximum_model_resident_bytes: 1024 * 1024,
                ..PagedVectorPartitioning::default()
            }
        });
    }
    Ok(())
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
        || config
            .candidate_quantization
            .as_ref()
            .is_some_and(|candidate| {
                candidate.rerank_factor == 0
                    || candidate.rerank_factor > 64
                    || candidate.exact_scan_threshold == 0
                    || candidate.exact_scan_threshold > config.max_documents
                    || candidate.rerank_max_gap_bytes > config.scan_extent_bytes()
                    || candidate.maximum_model_file_bytes == 0
                    || candidate.maximum_model_file_bytes > ABSOLUTE_MODEL_BYTES_LIMIT
                    || candidate.maximum_model_resident_bytes == 0
                    || candidate.maximum_model_resident_bytes > ABSOLUTE_MODEL_BYTES_LIMIT
                    || u64::from(config.max_query_k)
                        .checked_mul(u64::from(candidate.rerank_factor))
                        .is_none_or(|value| value > u64::from(config.max_rerank_candidates))
                    || candidate.provider().is_err()
            })
        || config.partitioning.as_ref().is_some_and(|partitioning| {
            config.candidate_quantization.is_none()
                || partitioning.provider().is_err()
                || partitioning.spec(config).validate().is_err()
                || u64::from(partitioning.partition_count) > config.max_documents
                || partitioning.nprobe == 0
                || partitioning.nprobe > partitioning.max_partitions_per_tenant
                || partitioning.max_partitions_per_tenant == 0
                || partitioning.max_partitions_per_tenant > partitioning.partition_count
                || !(1_000..=1_000_000).contains(&partitioning.maximum_partition_skew_permille)
                || !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES).contains(&partitioning.point_route_node_bytes)
                || !(MIN_PAGE_BYTES..=MAX_PAGE_BYTES)
                    .contains(&partitioning.partition_directory_node_bytes)
                || partitioning.maximum_model_file_bytes == 0
                || partitioning.maximum_model_file_bytes > ABSOLUTE_MODEL_BYTES_LIMIT
                || partitioning.maximum_model_resident_bytes == 0
                || partitioning.maximum_model_resident_bytes > ABSOLUTE_MODEL_BYTES_LIMIT
        })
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

const fn default_candidate_model_file_bytes() -> u64 {
    DEFAULT_CANDIDATE_MODEL_FILE_BYTES
}

const fn default_candidate_model_resident_bytes() -> u64 {
    DEFAULT_CANDIDATE_MODEL_RESIDENT_BYTES
}

const fn default_partition_model_file_bytes() -> u64 {
    DEFAULT_PARTITION_MODEL_FILE_BYTES
}

const fn default_partition_model_resident_bytes() -> u64 {
    DEFAULT_PARTITION_MODEL_RESIDENT_BYTES
}

fn is_default_candidate_model_file_bytes(value: &u64) -> bool {
    *value == DEFAULT_CANDIDATE_MODEL_FILE_BYTES
}

fn is_default_candidate_model_resident_bytes(value: &u64) -> bool {
    *value == DEFAULT_CANDIDATE_MODEL_RESIDENT_BYTES
}

fn is_default_partition_model_file_bytes(value: &u64) -> bool {
    *value == DEFAULT_PARTITION_MODEL_FILE_BYTES
}

fn is_default_partition_model_resident_bytes(value: &u64) -> bool {
    *value == DEFAULT_PARTITION_MODEL_RESIDENT_BYTES
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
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

#[cfg(test)]
mod tests {
    use super::*;

    fn partitioned_config() -> PagedVectorConfig {
        PagedVectorConfig {
            dimension: 64,
            metric: VectorMetric::Cosine,
            max_documents: 10_000,
            candidate_quantization: Some(PagedVectorCandidateQuantization {
                exact_scan_threshold: 1,
                ..PagedVectorCandidateQuantization::default()
            }),
            partitioning: Some(PagedVectorPartitioning::default()),
            ..PagedVectorConfig::default()
        }
    }

    #[test]
    fn zero_rerank_gap_preserves_the_existing_quantized_config_shape() {
        let candidate = PagedVectorCandidateQuantization::default();
        let encoded = serde_json::to_value(&candidate).unwrap();
        assert!(encoded.get("rerank_max_gap_bytes").is_none());
        assert!(encoded.get("maximum_model_file_bytes").is_none());
        assert!(encoded.get("maximum_model_resident_bytes").is_none());
        let decoded: PagedVectorCandidateQuantization = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, candidate);
    }

    #[test]
    fn model_resource_limits_are_bounded_and_custom_values_are_canonical() {
        let mut config = partitioned_config();
        let partitioning = config.partitioning.as_mut().unwrap();
        partitioning.maximum_model_file_bytes = 8 * 1024 * 1024;
        partitioning.maximum_model_resident_bytes = 16 * 1024 * 1024;
        let candidate = config.candidate_quantization.as_mut().unwrap();
        candidate.maximum_model_file_bytes = 2 * 1024 * 1024;
        candidate.maximum_model_resident_bytes = 4 * 1024 * 1024;
        validate_config(&config).unwrap();
        let encoded = serde_json::to_value(&config).unwrap();
        assert_eq!(
            encoded["partitioning"]["maximum_model_file_bytes"],
            8 * 1024 * 1024
        );
        assert_eq!(
            encoded["candidate_quantization"]["maximum_model_resident_bytes"],
            4 * 1024 * 1024
        );

        config
            .partitioning
            .as_mut()
            .unwrap()
            .maximum_model_resident_bytes = 0;
        assert_eq!(
            validate_config(&config).unwrap_err().code,
            "INVALID_INDEX_CONFIG"
        );
    }

    #[test]
    fn explicit_complete_config_round_trips_without_rewriting_providers() {
        let configured = partitioned_config();
        validate_config(&configured).unwrap();
        let encoded = serde_json::to_vec(&configured).unwrap();
        let (decoded, canonical, _) = parse_config(&encoded).unwrap();
        assert_eq!(decoded, configured);
        assert_eq!(canonical, encoded);
        let partitioning = decoded.partitioning.unwrap();
        assert_eq!(
            partitioning.provider().unwrap().as_str(),
            "builtin.vector.partition.centroid"
        );
        assert_eq!(partitioning.spec(&configured).dimension, 64);
        assert_eq!(partitioning.spec(&configured).partition_count, 256);
    }

    #[test]
    fn minimal_config_gets_metric_aware_format_1_3_defaults() {
        let (small, canonical, _) = parse_config(br#"{"dimension":2}"#).unwrap();
        assert_eq!(
            small.candidate_quantization.unwrap().provider_id,
            "builtin.vector.segmented-exact-fp32"
        );
        let small_partition = small.partitioning.unwrap();
        assert_eq!(
            small_partition.provider_id,
            "builtin.vector.partition.single"
        );
        assert_eq!(small_partition.partition_count, 1);
        let canonical: serde_json::Value = serde_json::from_slice(&canonical).unwrap();
        assert!(canonical.get("candidate_quantization").is_some());
        assert!(canonical.get("partitioning").is_some());

        let (large, _, _) = parse_config(br#"{"dimension":64,"max_documents":17}"#).unwrap();
        let candidate = large.candidate_quantization.unwrap();
        assert_eq!(candidate.provider_id, "builtin.vector.segmented-rabitq4");
        assert_eq!(candidate.exact_scan_threshold, 17);
        let partition = large.partitioning.unwrap();
        assert_eq!(partition.provider_id, "builtin.vector.partition.centroid");
        assert_eq!(partition.partition_count, 17);
        assert_eq!(partition.nprobe, 8);
        assert_eq!(partition.max_partitions_per_tenant, 17);
    }

    #[test]
    fn minimal_hyperbolic_config_selects_exact_metric_neutral_providers() {
        let (config, _, _) =
            parse_config(br#"{"dimension":2,"metric":"poincare","curvature":0.5}"#).unwrap();
        assert_eq!(
            config.candidate_quantization.unwrap().provider_id,
            "builtin.vector.segmented-exact-fp32"
        );
        assert_eq!(
            config.partitioning.unwrap().provider_id,
            "builtin.vector.partition.single"
        );
    }

    #[test]
    fn one_sided_explicit_provider_gets_a_coherent_conservative_default() {
        let exact_candidate = serde_json::to_vec(&PagedVectorCandidateQuantization {
            provider_id: "builtin.vector.segmented-exact-fp32".into(),
            ..PagedVectorCandidateQuantization::default()
        })
        .unwrap();
        let exact_candidate: serde_json::Value = serde_json::from_slice(&exact_candidate).unwrap();
        let (config, _, _) = parse_config(
            serde_json::to_string(&serde_json::json!({
                "dimension": 64,
                "candidate_quantization": exact_candidate
            }))
            .unwrap()
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            config.partitioning.unwrap().provider_id,
            "builtin.vector.partition.single"
        );

        let single_partition = serde_json::to_vec(&PagedVectorPartitioning {
            provider_id: "builtin.vector.partition.single".into(),
            partition_count: 1,
            max_training_vectors: 1,
            training_iterations: 1,
            nprobe: 1,
            max_partitions_per_tenant: 1,
            maximum_partition_skew_permille: 1_000,
            ..PagedVectorPartitioning::default()
        })
        .unwrap();
        let single_partition: serde_json::Value =
            serde_json::from_slice(&single_partition).unwrap();
        let (config, _, _) = parse_config(
            serde_json::to_string(&serde_json::json!({
                "dimension": 64,
                "partitioning": single_partition
            }))
            .unwrap()
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            config.candidate_quantization.unwrap().provider_id,
            "builtin.vector.segmented-exact-fp32"
        );
    }

    #[test]
    fn every_partitioning_boundary_fails_closed() {
        let valid = partitioned_config();
        let mut invalid = Vec::new();

        let mut value = valid.clone();
        value.candidate_quantization = None;
        invalid.push(value);
        let mut value = valid.clone();
        value.metric = VectorMetric::InnerProduct;
        value.curvature = 0.5;
        invalid.push(value);
        let mut value = valid.clone();
        value.partitioning.as_mut().unwrap().provider_id.clear();
        invalid.push(value);
        let mut value = valid.clone();
        value.partitioning.as_mut().unwrap().partition_count = 0;
        invalid.push(value);
        let mut value = valid.clone();
        value.partitioning.as_mut().unwrap().partition_count = 10_001;
        invalid.push(value);
        let mut value = valid.clone();
        value.partitioning.as_mut().unwrap().nprobe = 0;
        invalid.push(value);
        let mut value = valid.clone();
        value.partitioning.as_mut().unwrap().nprobe = 257;
        invalid.push(value);
        let mut value = valid.clone();
        value
            .partitioning
            .as_mut()
            .unwrap()
            .max_partitions_per_tenant = 0;
        invalid.push(value);
        let mut value = valid.clone();
        value
            .partitioning
            .as_mut()
            .unwrap()
            .max_partitions_per_tenant = 257;
        invalid.push(value);
        for skew in [999, 1_000_001] {
            let mut value = valid.clone();
            value
                .partitioning
                .as_mut()
                .unwrap()
                .maximum_partition_skew_permille = skew;
            invalid.push(value);
        }
        for node_bytes in [MIN_PAGE_BYTES - 1, MAX_PAGE_BYTES + 1] {
            let mut value = valid.clone();
            value.partitioning.as_mut().unwrap().point_route_node_bytes = node_bytes;
            invalid.push(value);
            let mut value = valid.clone();
            value
                .partitioning
                .as_mut()
                .unwrap()
                .partition_directory_node_bytes = node_bytes;
            invalid.push(value);
        }
        for value in invalid {
            assert_eq!(
                validate_config(&value).unwrap_err().code,
                "INVALID_INDEX_CONFIG"
            );
        }
    }

    #[test]
    fn rerank_gap_must_fit_one_bounded_scan_extent() {
        let mut config = PagedVectorConfig {
            dimension: 64,
            max_documents: 10_000,
            candidate_quantization: Some(PagedVectorCandidateQuantization {
                exact_scan_threshold: 1,
                rerank_max_gap_bytes: MAX_SCAN_EXTENT_BYTES + 1,
                ..PagedVectorCandidateQuantization::default()
            }),
            ..PagedVectorConfig::default()
        };
        assert_eq!(
            validate_config(&config).unwrap_err().code,
            "INVALID_INDEX_CONFIG"
        );
        config
            .candidate_quantization
            .as_mut()
            .unwrap()
            .rerank_max_gap_bytes = config.scan_extent_bytes();
        validate_config(&config).unwrap();
    }
}
