use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetric;

pub(crate) const FACTOR_BYTES: usize = 12;
const ERROR_MULTIPLIER: f64 = 1.9;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Factors {
    pub add: f32,
    pub rescale: f32,
    pub error: f32,
}

pub(crate) fn normalize_if_cosine(metric: VectorMetric, vector: &[f32]) -> Result<Vec<f32>> {
    if vector.is_empty() || vector.iter().any(|value| !value.is_finite()) {
        return Err(invalid("vector must be non-empty and finite"));
    }
    if metric == VectorMetric::L2 {
        return Ok(vector.to_vec());
    }
    let norm_squared = dot_f64(vector, vector);
    if !norm_squared.is_finite() || norm_squared <= 0.0 {
        return Err(invalid("cosine vectors must have a finite positive norm"));
    }
    let inverse = norm_squared.sqrt().recip();
    vector
        .iter()
        .map(|value| {
            let normalized = f64::from(*value) * inverse;
            finite_f32(normalized, "normalized vector overflows")
        })
        .collect()
}

pub(crate) fn encode(
    metric: VectorMetric,
    vector: &[f32],
    centroid: &[f32],
    code: &mut [u8],
) -> Result<Factors> {
    if vector.len() != centroid.len()
        || vector.len() < 2
        || code.len() != vector.len().div_ceil(8)
        || vector
            .iter()
            .chain(centroid)
            .any(|value| !value.is_finite())
    {
        return Err(invalid("RaBitQ encoder shape or values are invalid"));
    }
    code.fill(0);
    let mut l2_squared = 0.0_f64;
    let mut residual_code_ip = 0.0_f64;
    let mut centroid_code_ip = 0.0_f64;
    let mut residual_centroid_ip = 0.0_f64;
    for index in 0..vector.len() {
        let residual = f64::from(vector[index]) - f64::from(centroid[index]);
        let centered_bit = if residual > 0.0 {
            code[index / 8] |= 1 << (index % 8);
            0.5_f64
        } else {
            -0.5_f64
        };
        l2_squared += residual * residual;
        residual_code_ip += residual * centered_bit;
        centroid_code_ip += f64::from(centroid[index]) * centered_bit;
        residual_centroid_ip += residual * f64::from(centroid[index]);
    }
    if l2_squared == 0.0 {
        return Ok(Factors {
            add: if metric == VectorMetric::L2 { 0.0 } else { 1.0 },
            rescale: 0.0,
            error: 0.0,
        });
    }
    if !l2_squared.is_finite() || !residual_code_ip.is_finite() || residual_code_ip <= 0.0 {
        return Err(invalid("RaBitQ residual statistics are invalid"));
    }
    let code_norm_squared = vector.len() as f64 * 0.25;
    let normalized_error =
        ((l2_squared * code_norm_squared / (residual_code_ip * residual_code_ip)) - 1.0)
            / (vector.len() as f64 - 1.0);
    let temporary_error = l2_squared.sqrt() * ERROR_MULTIPLIER * normalized_error.max(0.0).sqrt();
    let (add, rescale, error) = match metric {
        VectorMetric::L2 => (
            l2_squared + 2.0 * l2_squared * centroid_code_ip / residual_code_ip,
            -2.0 * l2_squared / residual_code_ip,
            2.0 * temporary_error,
        ),
        VectorMetric::Cosine => (
            1.0 - residual_centroid_ip + l2_squared * centroid_code_ip / residual_code_ip,
            -l2_squared / residual_code_ip,
            temporary_error,
        ),
        VectorMetric::L2Squared
        | VectorMetric::InnerProduct
        | VectorMetric::Poincare
        | VectorMetric::Lorentz => {
            return Err(invalid("RaBitQ does not support this metric"));
        }
    };
    Ok(Factors {
        add: finite_f32(add, "RaBitQ additive factor overflows")?,
        rescale: finite_f32(rescale, "RaBitQ scale factor overflows")?,
        error: finite_f32(error, "RaBitQ error factor overflows")?,
    })
}

pub(crate) fn query_terms(
    metric: VectorMetric,
    query: &[f32],
    centroid: &[f32],
) -> Result<(f32, f32)> {
    if query.len() != centroid.len() || query.iter().chain(centroid).any(|value| !value.is_finite())
    {
        return Err(invalid("RaBitQ query shape or values are invalid"));
    }
    let mut distance_squared = 0.0_f64;
    let mut dot = 0.0_f64;
    for (query, centroid) in query.iter().zip(centroid) {
        let difference = f64::from(*query) - f64::from(*centroid);
        distance_squared += difference * difference;
        dot += f64::from(*query) * f64::from(*centroid);
    }
    let add = match metric {
        VectorMetric::L2 => distance_squared,
        VectorMetric::Cosine => -dot,
        VectorMetric::L2Squared
        | VectorMetric::InnerProduct
        | VectorMetric::Poincare
        | VectorMetric::Lorentz => {
            return Err(invalid("RaBitQ does not support this metric"));
        }
    };
    Ok((
        finite_f32(add, "RaBitQ query additive term overflows")?,
        finite_f32(distance_squared.sqrt(), "RaBitQ query error term overflows")?,
    ))
}

pub(crate) fn estimate(
    query: &[f32],
    code: &[u8],
    factors: Factors,
    query_add: f32,
    query_error: f32,
) -> Result<(f32, f32)> {
    if code.len() != query.len().div_ceil(8)
        || query.iter().any(|value| !value.is_finite())
        || [
            factors.add,
            factors.rescale,
            factors.error,
            query_add,
            query_error,
        ]
        .iter()
        .any(|value| !value.is_finite())
        || factors.error < 0.0
        || query_error < 0.0
    {
        return Err(invalid("RaBitQ estimate inputs are invalid"));
    }
    let mut inner = 0.0_f64;
    for (index, value) in query.iter().enumerate() {
        let centered_bit = if code[index / 8] & (1 << (index % 8)) != 0 {
            0.5_f64
        } else {
            -0.5_f64
        };
        inner += f64::from(*value) * centered_bit;
    }
    let estimate =
        f64::from(factors.add) + f64::from(query_add) + f64::from(factors.rescale) * inner;
    let uncertainty = f64::from(factors.error) * f64::from(query_error);
    Ok((
        finite_f32(estimate, "RaBitQ distance estimate overflows")?,
        finite_f32(uncertainty, "RaBitQ uncertainty overflows")?,
    ))
}

fn dot_f64(left: &[f32], right: &[f32]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(left, right)| f64::from(*left) * f64::from(*right))
        .sum()
}

fn finite_f32(value: f64, message: &'static str) -> Result<f32> {
    let value = value as f32;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(invalid(message))
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_NUMERIC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_axis_residual_has_zero_uncertainty() {
        let vector = vec![1.0_f32; 64];
        let centroid = vec![0.0_f32; 64];
        let mut code = vec![0; 8];
        let factors = encode(VectorMetric::L2, &vector, &centroid, &mut code).unwrap();
        assert_eq!(code, vec![0xff; 8]);
        assert_eq!(factors.error, 0.0);
        let (query_add, query_error) = query_terms(VectorMetric::L2, &vector, &centroid).unwrap();
        let (distance, uncertainty) =
            estimate(&vector, &code, factors, query_add, query_error).unwrap();
        assert!(distance.abs() < 1.0e-5);
        assert_eq!(uncertainty, 0.0);
    }

    #[test]
    fn zero_residual_uses_canonical_factors() {
        let centroid = vec![0.25_f32; 64];
        for metric in [VectorMetric::L2, VectorMetric::Cosine] {
            let mut code = vec![0; 8];
            let factors = encode(metric, &centroid, &centroid, &mut code).unwrap();
            assert_eq!(factors.rescale, 0.0);
            assert_eq!(factors.error, 0.0);
            assert_eq!(
                factors.add,
                if metric == VectorMetric::L2 { 0.0 } else { 1.0 }
            );
        }
    }
}
