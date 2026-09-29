use cognivium_common::{Result, StableError};
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::{VectorMetric, VectorMetricSpec};

pub(crate) const SUBVECTOR_DIMENSIONS: u32 = 12;
pub(crate) const CENTROID_COUNT: u32 = 256;
pub(crate) const TRAINING_ITERATIONS: u16 = 8;
pub(crate) const MAX_TRAINING_VECTORS: u64 = 4_096;
pub(crate) const MAX_TRAINING_ELEMENTS: u64 = 4_194_304;
pub(crate) const OPQ_BLOCK_DIMENSIONS: u32 = 48;
pub(crate) const OPQ_ITERATIONS: u16 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Algorithm {
    Pq8 = 1,
    Opq8 = 2,
    Binary = 3,
}

impl Algorithm {
    pub(crate) fn from_tag(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Pq8),
            2 => Ok(Self::Opq8),
            3 => Ok(Self::Binary),
            _ => Err(corrupt("quantization algorithm tag is invalid")),
        }
    }
}

pub(crate) fn validate_pq_spec(spec: VectorQuantizationSpec) -> Result<()> {
    spec.validate()?;
    if !matches!(
        spec.metric,
        VectorMetric::L2
            | VectorMetric::L2Squared
            | VectorMetric::Cosine
            | VectorMetric::InnerProduct
    ) {
        return Err(contract(
            "product quantization only supports Euclidean, cosine, and inner-product metrics",
        ));
    }
    padded_dimension_for(Algorithm::Pq8, spec.dimension)?;
    Ok(())
}

pub(crate) fn padded_dimension_for(algorithm: Algorithm, dimension: u32) -> Result<u32> {
    let alignment = match algorithm {
        Algorithm::Pq8 => SUBVECTOR_DIMENSIONS,
        Algorithm::Opq8 => OPQ_BLOCK_DIMENSIONS,
        Algorithm::Binary => return Err(contract("binary layout is not a product layout")),
    };
    let remainder = dimension % alignment;
    let padding = if remainder == 0 {
        0
    } else {
        alignment - remainder
    };
    dimension
        .checked_add(padding)
        .ok_or_else(|| limit("product quantization padded dimension overflows"))
}

pub(crate) fn subspace_count_for(algorithm: Algorithm, dimension: u32) -> Result<u32> {
    Ok(padded_dimension_for(algorithm, dimension)? / SUBVECTOR_DIMENSIONS)
}

pub(crate) fn code_bytes_for(algorithm: Algorithm, spec: VectorQuantizationSpec) -> Result<u32> {
    validate_pq_spec(spec)?;
    subspace_count_for(algorithm, spec.dimension)
}

pub(crate) fn codebook_elements_for(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
) -> Result<u64> {
    validate_pq_spec(spec)?;
    u64::from(subspace_count_for(algorithm, spec.dimension)?)
        .checked_mul(u64::from(CENTROID_COUNT))
        .and_then(|value| value.checked_mul(u64::from(SUBVECTOR_DIMENSIONS)))
        .ok_or_else(|| limit("product quantization codebook shape overflows"))
}

pub(crate) fn training_sample_limit(
    spec: VectorQuantizationSpec,
    vector_count: u64,
) -> Result<u64> {
    validate_pq_spec(spec)?;
    let by_elements = MAX_TRAINING_ELEMENTS / u64::from(spec.dimension);
    Ok(vector_count
        .min(MAX_TRAINING_VECTORS)
        .min(by_elements.max(1)))
}

pub(crate) fn preprocess_vector_for(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    vector: &[f32],
) -> Result<Vec<f32>> {
    if vector.len() != spec.dimension as usize || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract("vector shape or value is invalid"));
    }
    let padded = padded_dimension_for(algorithm, spec.dimension)? as usize;
    let mut output = Vec::new();
    output
        .try_reserve_exact(padded)
        .map_err(|_| limit("prepared vector allocation failed"))?;
    output.extend_from_slice(vector);
    output.resize(padded, 0.0);
    if spec.metric == VectorMetric::Cosine {
        normalize(&mut output[..vector.len()])?;
    }
    Ok(output)
}

pub(crate) fn normalize(vector: &mut [f32]) -> Result<()> {
    let squared_norm = vector.iter().try_fold(0.0_f64, |sum, value| {
        let value = f64::from(*value);
        let next = sum + value * value;
        if next.is_finite() {
            Ok(next)
        } else {
            Err(numeric("cosine norm overflows"))
        }
    })?;
    if squared_norm == 0.0 {
        return Err(numeric("cosine vector norm is zero"));
    }
    let norm = squared_norm.sqrt();
    for value in vector {
        let normalized = f64::from(*value) / norm;
        if !normalized.is_finite() || normalized.abs() > f64::from(f32::MAX) {
            return Err(numeric("cosine normalization is not finite"));
        }
        *value = normalized as f32;
    }
    Ok(())
}

pub(crate) fn metric_tag(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::L2 => 1,
        VectorMetric::L2Squared => 2,
        VectorMetric::Cosine => 3,
        VectorMetric::InnerProduct => 4,
        VectorMetric::Poincare => 5,
        VectorMetric::Lorentz => 6,
    }
}

pub(crate) fn metric_from_tag(tag: u8) -> Result<VectorMetric> {
    match tag {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::L2Squared),
        3 => Ok(VectorMetric::Cosine),
        4 => Ok(VectorMetric::InnerProduct),
        5 => Ok(VectorMetric::Poincare),
        6 => Ok(VectorMetric::Lorentz),
        _ => Err(corrupt("vector metric tag is invalid")),
    }
}

pub(crate) fn validate_metric_identity(metric: VectorMetric, curvature_bits: u64) -> Result<()> {
    VectorMetricSpec::new(metric, f64::from_bits(curvature_bits))
        .map(|_| ())
        .map_err(|error| StableError::new(error.code, error.message))
}

pub(crate) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PRODUCT_QUANTIZATION_CONTRACT", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PRODUCT_QUANTIZATION_ARTIFACT_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PRODUCT_QUANTIZATION_MEMORY_LIMIT", message)
}

pub(crate) fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PRODUCT_QUANTIZATION_NUMERIC", message)
}
