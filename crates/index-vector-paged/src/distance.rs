use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetric;

pub(crate) fn score_bytes(metric: VectorMetric, query: &[f32], vector: &[u8]) -> Result<f32> {
    if query.is_empty() || vector.len() != query.len().saturating_mul(4) {
        return Err(corrupt("vector byte dimension does not match the query"));
    }
    match metric {
        VectorMetric::Cosine => cosine_score(query, vector),
        VectorMetric::L2 => l2_score(query, vector),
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
    use cognivium_index_api::vector_distance;

    use super::*;

    fn bytes(vector: &[f32]) -> Vec<u8> {
        vector
            .iter()
            .flat_map(|value| value.to_bits().to_le_bytes())
            .collect()
    }

    #[test]
    fn byte_kernel_matches_canonical_scalar_scores_bit_for_bit() {
        for metric in [VectorMetric::Cosine, VectorMetric::L2] {
            for (left, right) in [
                (vec![1.0, 2.0, 3.0], vec![3.0, 2.0, 1.0]),
                (vec![-7.5, 0.25, 91.0], vec![0.5, -3.0, 8.0]),
                (vec![f32::MIN_POSITIVE, 1.0], vec![1.0, f32::MIN_POSITIVE]),
            ] {
                let expected = match metric {
                    VectorMetric::Cosine => 1.0 - vector_distance(metric, &left, &right).unwrap(),
                    VectorMetric::L2 => -vector_distance(metric, &left, &right).unwrap(),
                };
                assert_eq!(
                    score_bytes(metric, &left, &bytes(&right))
                        .unwrap()
                        .to_bits(),
                    expected.to_bits()
                );
            }
        }
    }
}
