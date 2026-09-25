//! Allocation-free scalar distance evaluation over decoded quantized values.

use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetric;

pub(crate) fn encode_query(query: &[f32]) -> Result<Vec<u8>> {
    if query.is_empty() || query.iter().any(|value| !value.is_finite()) {
        return Err(contract("query must be non-empty and finite"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(query.len().checked_mul(4).ok_or_else(memory_limit)?)
        .map_err(|_| memory_limit())?;
    for value in query {
        output.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    Ok(output)
}

pub(crate) fn distance(
    metric: VectorMetric,
    query: &[u8],
    dimension: usize,
    mut decode: impl FnMut(usize) -> Result<f32>,
) -> Result<f32> {
    if query.len() != dimension.checked_mul(4).ok_or_else(memory_limit)? || dimension == 0 {
        return Err(contract("prepared query shape is invalid"));
    }
    let mut dot = 0.0_f64;
    let mut query_norm = 0.0_f64;
    let mut vector_norm = 0.0_f64;
    let mut difference_squared = 0.0_f64;
    for (index, chunk) in query.as_chunks::<4>().0.iter().enumerate() {
        let query_value = f32::from_bits(u32::from_le_bytes(*chunk));
        let vector_value = decode(index)?;
        if !query_value.is_finite() || !vector_value.is_finite() {
            return Err(numeric("quantized distance observed a non-finite value"));
        }
        let left = f64::from(query_value);
        let right = f64::from(vector_value);
        dot = finite_add(dot, left * right)?;
        query_norm = finite_add(query_norm, left * left)?;
        vector_norm = finite_add(vector_norm, right * right)?;
        let difference = left - right;
        difference_squared = finite_add(difference_squared, difference * difference)?;
    }
    let distance = match metric {
        VectorMetric::L2 => difference_squared.sqrt(),
        VectorMetric::L2Squared => difference_squared,
        VectorMetric::InnerProduct => -dot,
        VectorMetric::Cosine => {
            if query_norm <= f64::from(f32::EPSILON) || vector_norm <= f64::from(f32::EPSILON) {
                return Err(numeric("cosine quantized vector has a zero norm"));
            }
            let similarity = (dot / (query_norm.sqrt() * vector_norm.sqrt())).clamp(-1.0, 1.0);
            1.0 - similarity
        }
        VectorMetric::Poincare | VectorMetric::Lorentz => {
            return Err(contract(
                "scalar quantization does not support hyperbolic metrics",
            ));
        }
    };
    finite_f32(distance)
}

pub(crate) fn validate_decoded_vector(
    metric: VectorMetric,
    dimension: usize,
    mut decode: impl FnMut(usize) -> Result<f32>,
) -> Result<()> {
    if dimension == 0 {
        return Err(contract("quantized vector dimension is zero"));
    }
    let mut norm = 0.0_f64;
    for index in 0..dimension {
        let value = decode(index)?;
        if !value.is_finite() {
            return Err(numeric("quantized vector is not finite"));
        }
        norm = finite_add(norm, f64::from(value) * f64::from(value))?;
    }
    if metric == VectorMetric::Cosine && norm <= f64::from(f32::EPSILON) {
        return Err(numeric("cosine quantized vector has a zero norm"));
    }
    Ok(())
}

fn finite_add(left: f64, right: f64) -> Result<f64> {
    let value = left + right;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(numeric("quantized distance accumulation overflowed"))
    }
}

fn finite_f32(value: f64) -> Result<f32> {
    let output = value as f32;
    if output.is_finite() {
        Ok(output)
    } else {
        Err(numeric(
            "quantized distance is outside the finite f32 range",
        ))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_CONTRACT", message)
}
fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_NUMERIC", message)
}
fn memory_limit() -> StableError {
    StableError::new(
        "VECTOR_QUANTIZED_MEMORY_LIMIT",
        "quantized query size exceeds supported limits",
    )
}
