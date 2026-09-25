use crate::{MetricError, VectorMetric, VectorMetricSpec};

const POINCARE_BOUNDARY_MARGIN: f64 = 1.0e-6;
const LORENTZ_RELATIVE_TOLERANCE_F32: f64 = 5.0e-5;
const LORENTZ_RELATIVE_TOLERANCE_F64: f64 = 1.0e-10;

pub fn validate_vector(spec: VectorMetricSpec, vector: &[f32]) -> Result<(), MetricError> {
    spec.validate()?;
    validate_shape_f32(vector)?;
    match spec.metric {
        VectorMetric::Cosine => {
            let norm = norm_squared_f32(vector)?;
            if norm <= f64::from(f32::EPSILON) {
                return Err(invalid("cosine vector must have a non-zero norm"));
            }
        }
        VectorMetric::L2 | VectorMetric::L2Squared | VectorMetric::InnerProduct => {}
        VectorMetric::Poincare => {
            validate_poincare_norm(norm_squared_f32(vector)?, spec.curvature)?
        }
        VectorMetric::Lorentz => validate_lorentz_f32(vector, spec.curvature)?,
    }
    Ok(())
}

pub fn validate_vector_f64(spec: VectorMetricSpec, vector: &[f64]) -> Result<(), MetricError> {
    spec.validate()?;
    validate_shape_f64(vector)?;
    match spec.metric {
        VectorMetric::Cosine => {
            if norm_squared_f64(vector)? <= f64::EPSILON {
                return Err(invalid("cosine vector must have a non-zero norm"));
            }
        }
        VectorMetric::L2 | VectorMetric::L2Squared | VectorMetric::InnerProduct => {}
        VectorMetric::Poincare => {
            validate_poincare_norm(norm_squared_f64(vector)?, spec.curvature)?
        }
        VectorMetric::Lorentz => validate_lorentz_f64(vector, spec.curvature)?,
    }
    Ok(())
}

/// Validates one little-endian f32 vector without allocating decoded storage.
pub fn validate_vector_le_bytes(spec: VectorMetricSpec, vector: &[u8]) -> Result<(), MetricError> {
    spec.validate()?;
    if vector.is_empty() || !vector.len().is_multiple_of(4) {
        return Err(invalid("encoded vector has an invalid byte length"));
    }
    let mut norm = 0.0;
    let mut spatial_norm = 0.0;
    let mut time = None;
    for (index, bytes) in vector.as_chunks::<4>().0.iter().enumerate() {
        let value = f32::from_le_bytes(*bytes);
        if !value.is_finite() {
            return Err(invalid("encoded vector contains a non-finite value"));
        }
        let value = f64::from(value);
        norm = finite_add(norm, value * value)?;
        if index == 0 {
            time = Some(value);
        } else {
            spatial_norm = finite_add(spatial_norm, value * value)?;
        }
    }
    match spec.metric {
        VectorMetric::Cosine if norm <= f64::from(f32::EPSILON) => {
            Err(invalid("cosine vector must have a non-zero norm"))
        }
        VectorMetric::Cosine
        | VectorMetric::L2
        | VectorMetric::L2Squared
        | VectorMetric::InnerProduct => Ok(()),
        VectorMetric::Poincare => validate_poincare_norm(norm, spec.curvature),
        VectorMetric::Lorentz => {
            let time = time.ok_or_else(|| invalid("Lorentz vector is empty"))?;
            if time <= 0.0 || vector.len() < 8 {
                return Err(invalid(
                    "Lorentz vector requires a positive time coordinate and spatial coordinates",
                ));
            }
            let time_squared = time * time;
            validate_lorentz_norm(
                spatial_norm - time_squared,
                spec.curvature,
                time_squared.max(spatial_norm),
                LORENTZ_RELATIVE_TOLERANCE_F32,
            )
        }
    }
}

pub fn exact_distance(
    spec: VectorMetricSpec,
    left: &[f32],
    right: &[f32],
) -> Result<f64, MetricError> {
    validate_pair_f32(spec, left, right)?;
    match spec.metric {
        VectorMetric::Cosine => cosine_distance_f32(left, right),
        VectorMetric::L2 => Ok(l2_squared_f32(left, right)?.sqrt()),
        VectorMetric::L2Squared => l2_squared_f32(left, right),
        VectorMetric::InnerProduct => finite_value(-dot_product_f32(left, right)?),
        VectorMetric::Poincare => poincare_distance_f32(left, right, spec.curvature),
        VectorMetric::Lorentz => lorentz_distance_f32(left, right, spec.curvature),
    }
}

/// Exact distance against a little-endian f32 record without allocating a
/// decoded vector. This is the authority kernel for paged scans.
pub fn exact_distance_le_bytes(
    spec: VectorMetricSpec,
    left: &[f32],
    right: &[u8],
) -> Result<f64, MetricError> {
    validate_vector(spec, left)?;
    if right.len() != left.len().saturating_mul(4) || right.is_empty() {
        return Err(invalid("encoded vector has an invalid byte length"));
    }
    match spec.metric {
        VectorMetric::L2Squared => return l2_squared_le_bytes(left, right),
        VectorMetric::InnerProduct => return finite_value(-dot_product_le_bytes(left, right)?),
        _ => {}
    }
    let mut dot = 0.0;
    let mut difference_squared = 0.0;
    let mut spatial_difference_squared = 0.0;
    let mut right_norm = 0.0;
    let mut right_time = None;
    let (encoded, remainder) = right.as_chunks::<4>();
    if !remainder.is_empty() {
        return Err(invalid("encoded vector has an invalid byte length"));
    }
    for (index, (left, bytes)) in left.iter().zip(encoded).enumerate() {
        let right = f32::from_le_bytes(*bytes);
        if !right.is_finite() {
            return Err(invalid("encoded vector contains a non-finite value"));
        }
        let left = f64::from(*left);
        let right = f64::from(right);
        dot = finite_add(dot, left * right)?;
        let difference = left - right;
        difference_squared = finite_add(difference_squared, difference * difference)?;
        right_norm = finite_add(right_norm, right * right)?;
        if index == 0 {
            right_time = Some(right);
        } else {
            spatial_difference_squared =
                finite_add(spatial_difference_squared, difference * difference)?;
        }
    }
    match spec.metric {
        VectorMetric::Cosine => cosine_from_parts(dot, norm_squared_f32(left)?, right_norm),
        VectorMetric::L2 => finite_distance(difference_squared.sqrt()),
        VectorMetric::L2Squared => finite_distance(difference_squared),
        VectorMetric::InnerProduct => finite_value(-dot),
        VectorMetric::Poincare => {
            validate_poincare_norm(right_norm, spec.curvature)?;
            poincare_from_parts(
                difference_squared,
                norm_squared_f32(left)?,
                right_norm,
                spec.curvature,
            )
        }
        VectorMetric::Lorentz => {
            let time = right_time.ok_or_else(|| invalid("Lorentz vector is empty"))?;
            if time <= 0.0 {
                return Err(invalid("Lorentz time coordinate must be positive"));
            }
            let time_squared = time * time;
            validate_lorentz_norm(
                right_norm - 2.0 * time_squared,
                spec.curvature,
                time_squared.max(right_norm - time_squared),
                LORENTZ_RELATIVE_TOLERANCE_F32,
            )?;
            let time_difference = f64::from(left[0]) - time;
            let time_difference_squared = time_difference * time_difference;
            lorentz_from_difference(
                spatial_difference_squared - time_difference_squared,
                spec.curvature,
                time_difference_squared.max(spatial_difference_squared),
                LORENTZ_RELATIVE_TOLERANCE_F32,
            )
        }
    }
}

fn l2_squared_le_bytes(left: &[f32], right: &[u8]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right.as_chunks::<4>().0)
        .try_fold(0.0, |total, (left, bytes)| {
            let right = f32::from_le_bytes(*bytes);
            if !right.is_finite() {
                return Err(invalid("encoded vector contains a non-finite value"));
            }
            let difference = f64::from(*left) - f64::from(right);
            finite_add(total, difference * difference)
        })
}

fn dot_product_le_bytes(left: &[f32], right: &[u8]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right.as_chunks::<4>().0)
        .try_fold(0.0, |total, (left, bytes)| {
            let right = f32::from_le_bytes(*bytes);
            if !right.is_finite() {
                return Err(invalid("encoded vector contains a non-finite value"));
            }
            finite_add(total, f64::from(*left) * f64::from(right))
        })
}

pub fn exact_distance_f64(
    spec: VectorMetricSpec,
    left: &[f64],
    right: &[f64],
) -> Result<f64, MetricError> {
    validate_pair_f64(spec, left, right)?;
    match spec.metric {
        VectorMetric::Cosine => cosine_distance_f64(left, right),
        VectorMetric::L2 => Ok(l2_squared_f64(left, right)?.sqrt()),
        VectorMetric::L2Squared => l2_squared_f64(left, right),
        VectorMetric::InnerProduct => finite_value(-dot_product_f64(left, right)?),
        VectorMetric::Poincare => poincare_distance_f64(left, right, spec.curvature),
        VectorMetric::Lorentz => lorentz_distance_f64(left, right, spec.curvature),
    }
}

/// Converts Poincaré coordinates to the future-sheet Lorentz model with the
/// same curvature. The Lorentz output has one additional leading time value.
pub fn poincare_to_lorentz(poincare: &[f64], curvature: f64) -> Result<Vec<f64>, MetricError> {
    let spec = VectorMetricSpec::new(VectorMetric::Poincare, curvature)?;
    validate_vector_f64(spec, poincare)?;
    let norm = norm_squared_f64(poincare)?;
    let scaled_norm = curvature * norm;
    let denominator = 1.0 - scaled_norm;
    let root = curvature.sqrt();
    let mut output = Vec::with_capacity(poincare.len() + 1);
    output.push((1.0 + scaled_norm) / (root * denominator));
    output.extend(poincare.iter().map(|value| 2.0 * value / denominator));
    validate_vector_f64(
        VectorMetricSpec::new(VectorMetric::Lorentz, curvature)?,
        &output,
    )?;
    Ok(output)
}

/// Converts a future-sheet Lorentz point to Poincaré-ball coordinates.
pub fn lorentz_to_poincare(lorentz: &[f64], curvature: f64) -> Result<Vec<f64>, MetricError> {
    let spec = VectorMetricSpec::new(VectorMetric::Lorentz, curvature)?;
    validate_vector_f64(spec, lorentz)?;
    let denominator = curvature.sqrt() * lorentz[0] + 1.0;
    if !denominator.is_finite() || denominator <= 0.0 {
        return Err(invalid("Lorentz conversion denominator is invalid"));
    }
    let output = lorentz[1..]
        .iter()
        .map(|value| value / denominator)
        .collect::<Vec<_>>();
    validate_vector_f64(
        VectorMetricSpec::new(VectorMetric::Poincare, curvature)?,
        &output,
    )?;
    Ok(output)
}

fn validate_pair_f32(
    spec: VectorMetricSpec,
    left: &[f32],
    right: &[f32],
) -> Result<(), MetricError> {
    if left.len() != right.len() {
        return Err(invalid("vectors must have equal dimensions"));
    }
    validate_vector(spec, left)?;
    validate_vector(spec, right)
}

fn validate_pair_f64(
    spec: VectorMetricSpec,
    left: &[f64],
    right: &[f64],
) -> Result<(), MetricError> {
    if left.len() != right.len() {
        return Err(invalid("vectors must have equal dimensions"));
    }
    validate_vector_f64(spec, left)?;
    validate_vector_f64(spec, right)
}

fn validate_shape_f32(vector: &[f32]) -> Result<(), MetricError> {
    if vector.is_empty() || vector.iter().any(|value| !value.is_finite()) {
        Err(invalid("vector must be non-empty and finite"))
    } else {
        Ok(())
    }
}

fn validate_shape_f64(vector: &[f64]) -> Result<(), MetricError> {
    if vector.is_empty() || vector.iter().any(|value| !value.is_finite()) {
        Err(invalid("vector must be non-empty and finite"))
    } else {
        Ok(())
    }
}

fn validate_poincare_norm(norm: f64, curvature: f64) -> Result<(), MetricError> {
    let scaled = curvature * norm;
    if !scaled.is_finite() || scaled >= 1.0 - POINCARE_BOUNDARY_MARGIN {
        Err(invalid(
            "Poincare vector must remain strictly inside the configured ball boundary",
        ))
    } else {
        Ok(())
    }
}

fn validate_lorentz_f32(vector: &[f32], curvature: f64) -> Result<(), MetricError> {
    if vector.len() < 2 || vector[0] <= 0.0 {
        return Err(invalid(
            "Lorentz vector requires a positive time coordinate and spatial coordinates",
        ));
    }
    let time_squared = f64::from(vector[0]) * f64::from(vector[0]);
    let spatial_squared = vector[1..].iter().try_fold(0.0, |total, value| {
        finite_add(total, f64::from(*value) * f64::from(*value))
    })?;
    validate_lorentz_norm(
        spatial_squared - time_squared,
        curvature,
        time_squared.max(spatial_squared),
        LORENTZ_RELATIVE_TOLERANCE_F32,
    )
}

fn validate_lorentz_f64(vector: &[f64], curvature: f64) -> Result<(), MetricError> {
    if vector.len() < 2 || vector[0] <= 0.0 {
        return Err(invalid(
            "Lorentz vector requires a positive time coordinate and spatial coordinates",
        ));
    }
    let time_squared = vector[0] * vector[0];
    let spatial_squared = vector[1..]
        .iter()
        .try_fold(0.0, |total, value| finite_add(total, value * value))?;
    validate_lorentz_norm(
        spatial_squared - time_squared,
        curvature,
        time_squared.max(spatial_squared),
        LORENTZ_RELATIVE_TOLERANCE_F64,
    )
}

fn validate_lorentz_norm(
    minkowski_norm: f64,
    curvature: f64,
    magnitude: f64,
    relative_tolerance: f64,
) -> Result<(), MetricError> {
    let target = -curvature.recip();
    let tolerance = relative_tolerance * magnitude.max(target.abs()).max(1.0);
    if !minkowski_norm.is_finite() || (minkowski_norm - target).abs() > tolerance {
        Err(invalid(
            "Lorentz vector does not satisfy the configured hyperboloid constraint",
        ))
    } else {
        Ok(())
    }
}

fn cosine_distance_f32(left: &[f32], right: &[f32]) -> Result<f64, MetricError> {
    let mut dot = 0.0;
    let mut left_norm = 0.0;
    let mut right_norm = 0.0;
    for (left, right) in left.iter().zip(right) {
        dot = finite_add(dot, f64::from(*left) * f64::from(*right))?;
        left_norm = finite_add(left_norm, f64::from(*left) * f64::from(*left))?;
        right_norm = finite_add(right_norm, f64::from(*right) * f64::from(*right))?;
    }
    cosine_from_parts(dot, left_norm, right_norm)
}

fn cosine_distance_f64(left: &[f64], right: &[f64]) -> Result<f64, MetricError> {
    let mut dot = 0.0;
    let mut left_norm = 0.0;
    let mut right_norm = 0.0;
    for (left, right) in left.iter().zip(right) {
        dot = finite_add(dot, left * right)?;
        left_norm = finite_add(left_norm, left * left)?;
        right_norm = finite_add(right_norm, right * right)?;
    }
    cosine_from_parts(dot, left_norm, right_norm)
}

fn cosine_from_parts(dot: f64, left_norm: f64, right_norm: f64) -> Result<f64, MetricError> {
    let divisor = left_norm.sqrt() * right_norm.sqrt();
    if !divisor.is_finite() || divisor <= f64::EPSILON {
        return Err(invalid("cosine vector norm is invalid"));
    }
    finite_distance((1.0 - dot / divisor).clamp(0.0, 2.0))
}

fn poincare_distance_f32(left: &[f32], right: &[f32], curvature: f64) -> Result<f64, MetricError> {
    poincare_from_parts(
        l2_squared_f32(left, right)?,
        norm_squared_f32(left)?,
        norm_squared_f32(right)?,
        curvature,
    )
}

fn poincare_distance_f64(left: &[f64], right: &[f64], curvature: f64) -> Result<f64, MetricError> {
    poincare_from_parts(
        l2_squared_f64(left, right)?,
        norm_squared_f64(left)?,
        norm_squared_f64(right)?,
        curvature,
    )
}

fn poincare_from_parts(
    difference_squared: f64,
    left_norm: f64,
    right_norm: f64,
    curvature: f64,
) -> Result<f64, MetricError> {
    let denominator = (1.0 - curvature * left_norm) * (1.0 - curvature * right_norm);
    if !denominator.is_finite() || denominator <= 0.0 {
        return Err(invalid("Poincare distance denominator is invalid"));
    }
    let ratio = curvature * difference_squared / denominator;
    if !ratio.is_finite() || ratio < 0.0 {
        return Err(invalid("Poincare distance ratio is invalid"));
    }
    finite_distance(2.0 * ratio.sqrt().asinh() / curvature.sqrt())
}

fn lorentz_distance_f32(left: &[f32], right: &[f32], curvature: f64) -> Result<f64, MetricError> {
    let time_difference = f64::from(left[0]) - f64::from(right[0]);
    let time_difference_squared = time_difference * time_difference;
    let mut spatial_difference_squared = 0.0;
    for (left, right) in left[1..].iter().zip(&right[1..]) {
        let difference = f64::from(*left) - f64::from(*right);
        spatial_difference_squared =
            finite_add(spatial_difference_squared, difference * difference)?;
    }
    lorentz_from_difference(
        spatial_difference_squared - time_difference_squared,
        curvature,
        time_difference_squared.max(spatial_difference_squared),
        LORENTZ_RELATIVE_TOLERANCE_F32,
    )
}

fn lorentz_distance_f64(left: &[f64], right: &[f64], curvature: f64) -> Result<f64, MetricError> {
    let time_difference = left[0] - right[0];
    let time_difference_squared = time_difference * time_difference;
    let mut spatial_difference_squared = 0.0;
    for (left, right) in left[1..].iter().zip(&right[1..]) {
        let difference = left - right;
        spatial_difference_squared =
            finite_add(spatial_difference_squared, difference * difference)?;
    }
    lorentz_from_difference(
        spatial_difference_squared - time_difference_squared,
        curvature,
        time_difference_squared.max(spatial_difference_squared),
        LORENTZ_RELATIVE_TOLERANCE_F64,
    )
}

fn lorentz_from_difference(
    minkowski_difference: f64,
    curvature: f64,
    magnitude: f64,
    relative_tolerance: f64,
) -> Result<f64, MetricError> {
    let tolerance = relative_tolerance * magnitude.max(curvature.recip()).max(1.0);
    if !minkowski_difference.is_finite() || minkowski_difference < -tolerance {
        return Err(invalid(
            "Lorentz difference is outside the future-sheet hyperboloid",
        ));
    }
    let scaled = curvature * minkowski_difference.max(0.0);
    if !scaled.is_finite() {
        return Err(invalid("Lorentz distance argument overflowed"));
    }
    finite_distance(2.0 * (0.5 * scaled.sqrt()).asinh() / curvature.sqrt())
}

fn l2_squared_f32(left: &[f32], right: &[f32]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right)
        .try_fold(0.0, |total, (left, right)| {
            let difference = f64::from(*left) - f64::from(*right);
            finite_add(total, difference * difference)
        })
}

fn l2_squared_f64(left: &[f64], right: &[f64]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right)
        .try_fold(0.0, |total, (left, right)| {
            let difference = left - right;
            finite_add(total, difference * difference)
        })
}

fn dot_product_f32(left: &[f32], right: &[f32]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right)
        .try_fold(0.0, |total, (left, right)| {
            finite_add(total, f64::from(*left) * f64::from(*right))
        })
}

fn dot_product_f64(left: &[f64], right: &[f64]) -> Result<f64, MetricError> {
    left.iter()
        .zip(right)
        .try_fold(0.0, |total, (left, right)| finite_add(total, left * right))
}

fn norm_squared_f32(vector: &[f32]) -> Result<f64, MetricError> {
    vector.iter().try_fold(0.0, |total, value| {
        finite_add(total, f64::from(*value) * f64::from(*value))
    })
}

fn norm_squared_f64(vector: &[f64]) -> Result<f64, MetricError> {
    vector
        .iter()
        .try_fold(0.0, |total, value| finite_add(total, value * value))
}

fn finite_add(total: f64, value: f64) -> Result<f64, MetricError> {
    let result = total + value;
    if result.is_finite() {
        Ok(result)
    } else {
        Err(invalid("vector arithmetic overflowed"))
    }
}

fn finite_distance(value: f64) -> Result<f64, MetricError> {
    if value.is_finite() && value >= 0.0 {
        Ok(value)
    } else {
        Err(invalid("distance is non-finite or negative"))
    }
}

fn finite_value(value: f64) -> Result<f64, MetricError> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(invalid("distance is non-finite"))
    }
}

fn invalid(message: impl Into<String>) -> MetricError {
    MetricError::new("INVALID_VECTOR", message)
}
