use std::borrow::Cow;

use crate::{
    MetricError, VectorMetricSpec, VectorNormalization, validate_vector, validate_vector_le_bytes,
};

// f64 accumulation followed by f32 storage remains well inside this bound for
// the supported dimensions, while corrupted or unprepared artifacts do not.
const UNIT_NORM_TOLERANCE: f64 = 2.0e-4;
const PREPARED_UNIT_NORM_TOLERANCE: f64 = 1.0e-6;

pub fn validate_normalization(
    spec: VectorMetricSpec,
    normalization: VectorNormalization,
) -> Result<(), MetricError> {
    spec.validate()?;
    if spec.is_hyperbolic() && normalization != VectorNormalization::None {
        return Err(MetricError::new(
            "INVALID_VECTOR_NORMALIZATION",
            "hyperbolic metrics do not support Euclidean unit normalization",
        ));
    }
    Ok(())
}

pub fn prepare_stored_vector<'a>(
    spec: VectorMetricSpec,
    normalization: VectorNormalization,
    vector: &'a [f32],
) -> Result<Cow<'a, [f32]>, MetricError> {
    validate_normalization(spec, normalization)?;
    validate_vector(spec, vector)?;
    if normalization.normalizes_write() {
        normalize(vector)
    } else {
        Ok(Cow::Borrowed(vector))
    }
}

pub fn prepare_query_vector<'a>(
    spec: VectorMetricSpec,
    normalization: VectorNormalization,
    vector: &'a [f32],
) -> Result<Cow<'a, [f32]>, MetricError> {
    validate_normalization(spec, normalization)?;
    validate_vector(spec, vector)?;
    if normalization.normalizes_query() {
        normalize(vector)
    } else {
        Ok(Cow::Borrowed(vector))
    }
}

pub fn validate_persisted_vector(
    spec: VectorMetricSpec,
    normalization: VectorNormalization,
    vector: &[f32],
) -> Result<(), MetricError> {
    validate_normalization(spec, normalization)?;
    validate_vector(spec, vector)?;
    if normalization.normalizes_write() {
        let norm = norm_squared(vector)?;
        if (norm - 1.0).abs() > UNIT_NORM_TOLERANCE {
            return Err(MetricError::new(
                "INVALID_VECTOR_NORMALIZATION",
                "persisted vector is not unit-normalized",
            ));
        }
    }
    Ok(())
}

pub fn validate_persisted_vector_le_bytes(
    spec: VectorMetricSpec,
    normalization: VectorNormalization,
    vector: &[u8],
) -> Result<(), MetricError> {
    validate_normalization(spec, normalization)?;
    validate_vector_le_bytes(spec, vector)?;
    if normalization.normalizes_write() {
        let norm = vector
            .as_chunks::<4>()
            .0
            .iter()
            .try_fold(0.0, |total, bytes| {
                let value = f64::from(f32::from_le_bytes(*bytes));
                let next = total + value * value;
                next.is_finite().then_some(next).ok_or_else(|| {
                    MetricError::new("INVALID_VECTOR_NORMALIZATION", "vector norm overflowed")
                })
            })?;
        if (norm - 1.0).abs() > UNIT_NORM_TOLERANCE {
            return Err(MetricError::new(
                "INVALID_VECTOR_NORMALIZATION",
                "persisted vector is not unit-normalized",
            ));
        }
    }
    Ok(())
}

fn normalize(vector: &[f32]) -> Result<Cow<'_, [f32]>, MetricError> {
    let norm_squared = norm_squared(vector)?;
    if norm_squared <= f64::from(f32::EPSILON) {
        return Err(MetricError::new(
            "INVALID_VECTOR_NORMALIZATION",
            "unit normalization requires a non-zero vector",
        ));
    }
    if (norm_squared - 1.0).abs() <= PREPARED_UNIT_NORM_TOLERANCE {
        return Ok(Cow::Borrowed(vector));
    }
    let reciprocal = norm_squared.sqrt().recip();
    let normalized = vector
        .iter()
        .map(|value| (f64::from(*value) * reciprocal) as f32)
        .collect::<Vec<_>>();
    if normalized.iter().any(|value| !value.is_finite()) {
        return Err(MetricError::new(
            "INVALID_VECTOR_NORMALIZATION",
            "normalized vector exceeds the f32 value range",
        ));
    }
    Ok(Cow::Owned(normalized))
}

fn norm_squared(vector: &[f32]) -> Result<f64, MetricError> {
    vector.iter().try_fold(0.0, |total, value| {
        let next = total + f64::from(*value) * f64::from(*value);
        if next.is_finite() {
            Ok(next)
        } else {
            Err(MetricError::new(
                "INVALID_VECTOR_NORMALIZATION",
                "vector norm overflowed",
            ))
        }
    })
}
