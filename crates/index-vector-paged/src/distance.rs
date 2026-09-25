use cognivium_common::{Result, StableError};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, exact_distance_le_bytes};

pub(crate) fn score_bytes(spec: VectorMetricSpec, query: &[f32], vector: &[u8]) -> Result<f32> {
    if query.is_empty() || vector.len() != query.len().saturating_mul(4) {
        return Err(corrupt("vector byte dimension does not match the query"));
    }
    match spec.metric {
        VectorMetric::Cosine => cosine_score(query, vector),
        VectorMetric::L2 => l2_score(query, vector),
        VectorMetric::L2Squared | VectorMetric::InnerProduct => {
            let distance = exact_distance_le_bytes(spec, query, vector)
                .map_err(|error| corrupt(error.message))? as f32;
            distance
                .is_finite()
                .then_some(-distance)
                .ok_or_else(|| corrupt("distance exceeds the f32 score range"))
        }
        VectorMetric::Poincare | VectorMetric::Lorentz => {
            let distance = exact_distance_le_bytes(spec, query, vector)
                .map_err(|error| corrupt(error.message))? as f32;
            if distance.is_finite() {
                Ok(-distance)
            } else {
                Err(corrupt("hyperbolic distance exceeds the f32 score range"))
            }
        }
    }
}

fn cosine_score(query: &[f32], vector: &[u8]) -> Result<f32> {
    let (mut dot, mut left_norm, mut right_norm) = (0.0_f32, 0.0_f32, 0.0_f32);
    for (left, bytes) in query.iter().zip(vector.as_chunks::<4>().0.iter()) {
        let right = decode(bytes)?;
        dot += left * right;
        left_norm += left * left;
        right_norm += right * right;
    }
    let divisor = left_norm.sqrt() * right_norm.sqrt();
    if !divisor.is_finite() || divisor <= f32::EPSILON {
        return Err(corrupt("cosine vector has an invalid norm"));
    }
    let distance = 1.0 - dot / divisor;
    if distance.is_finite() {
        Ok(1.0 - distance.clamp(0.0, 2.0))
    } else {
        Err(corrupt("cosine distance is non-finite"))
    }
}

fn l2_score(query: &[f32], vector: &[u8]) -> Result<f32> {
    let squared = query
        .iter()
        .zip(vector.as_chunks::<4>().0.iter())
        .try_fold(0.0_f32, |total, (left, bytes)| {
            let right = decode(bytes).ok()?;
            let difference = left - right;
            let next = total + difference * difference;
            next.is_finite().then_some(next)
        })
        .ok_or_else(|| corrupt("L2 distance is non-finite"))?;
    let distance = squared.sqrt();
    if distance.is_finite() {
        Ok(-distance)
    } else {
        Err(corrupt("L2 distance is non-finite"))
    }
}

fn decode(bytes: &[u8]) -> Result<f32> {
    let value = f32::from_bits(u32::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| corrupt("vector element bytes are invalid"))?,
    ));
    if value.is_finite() {
        Ok(value)
    } else {
        Err(corrupt("vector element is non-finite"))
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::{vector_distance, vector_score_with_spec};

    use super::*;

    fn bytes(vector: &[f32]) -> Vec<u8> {
        vector
            .iter()
            .flat_map(|value| value.to_bits().to_le_bytes())
            .collect()
    }

    #[test]
    fn byte_kernel_matches_canonical_scalar_scores_bit_for_bit() {
        for metric in [
            VectorMetric::Cosine,
            VectorMetric::L2,
            VectorMetric::L2Squared,
            VectorMetric::InnerProduct,
        ] {
            for (left, right) in [
                (vec![1.0, 2.0, 3.0], vec![3.0, 2.0, 1.0]),
                (vec![-7.5, 0.25, 91.0], vec![0.5, -3.0, 8.0]),
                (vec![f32::MIN_POSITIVE, 1.0], vec![1.0, f32::MIN_POSITIVE]),
            ] {
                let expected = match metric {
                    VectorMetric::Cosine => 1.0 - vector_distance(metric, &left, &right).unwrap(),
                    VectorMetric::L2 => -vector_distance(metric, &left, &right).unwrap(),
                    VectorMetric::L2Squared | VectorMetric::InnerProduct => {
                        -vector_distance(metric, &left, &right).unwrap()
                    }
                    VectorMetric::Poincare | VectorMetric::Lorentz => unreachable!(),
                };
                assert_eq!(
                    score_bytes(VectorMetricSpec::canonical(metric), &left, &bytes(&right))
                        .unwrap()
                        .to_bits(),
                    expected.to_bits()
                );
            }
        }
    }

    #[test]
    fn hyperbolic_byte_kernel_matches_portable_exact_authority() {
        let cases = [
            (
                VectorMetricSpec::new(VectorMetric::Poincare, 1.0).unwrap(),
                vec![0.2, 0.1],
                vec![-0.3, 0.1],
            ),
            (
                VectorMetricSpec::new(VectorMetric::Lorentz, 1.0).unwrap(),
                vec![1.0, 0.0],
                vec![0.75_f32.cosh(), 0.75_f32.sinh()],
            ),
        ];
        for (spec, query, vector) in cases {
            assert_eq!(
                score_bytes(spec, &query, &bytes(&vector))
                    .unwrap()
                    .to_bits(),
                vector_score_with_spec(spec, &query, &vector)
                    .unwrap()
                    .to_bits()
            );
        }
    }
}
