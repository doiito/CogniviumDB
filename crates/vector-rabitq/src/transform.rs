use cognivium_common::{Result, StableError};

pub(crate) const MIN_DIMENSION: usize = 64;
pub(crate) const MAX_DIMENSION: usize = 65_536;

pub(crate) fn padded_dimension(dimension: usize) -> Result<usize> {
    if !(MIN_DIMENSION..=MAX_DIMENSION).contains(&dimension) {
        return Err(invalid("dimension must be between 64 and 65536"));
    }
    dimension
        .checked_add(63)
        .map(|value| value / 64 * 64)
        .filter(|value| *value <= MAX_DIMENSION)
        .ok_or_else(|| invalid("padded dimension exceeds 65536"))
}

pub(crate) fn flip_bytes(padded_dimension: usize) -> Result<usize> {
    padded_dimension
        .checked_div(8)
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(|| invalid("rotation metadata size overflows"))
}

pub(crate) fn generate_flips(seed: u64, padded_dimension: usize) -> Result<Vec<u8>> {
    let length = flip_bytes(padded_dimension)?;
    let mut output = vec![0_u8; length];
    let mut offset = 0_usize;
    let mut block = 0_u64;
    while offset < output.len() {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-rabitq1-fht-kac-flips-v1");
        hasher.update(&seed.to_le_bytes());
        hasher.update(&(padded_dimension as u64).to_le_bytes());
        hasher.update(&block.to_le_bytes());
        let hash = hasher.finalize();
        let take = (output.len() - offset).min(hash.as_bytes().len());
        output[offset..offset + take].copy_from_slice(&hash.as_bytes()[..take]);
        offset += take;
        block = block
            .checked_add(1)
            .ok_or_else(|| invalid("rotation seed stream overflows"))?;
    }
    Ok(output)
}

pub(crate) fn rotate(source: &[f32], padded_dimension: usize, flips: &[u8]) -> Result<Vec<f32>> {
    if source.len() < MIN_DIMENSION
        || source.len() > padded_dimension
        || !padded_dimension.is_multiple_of(64)
        || padded_dimension > MAX_DIMENSION
        || flips.len() != flip_bytes(padded_dimension)?
        || source.iter().any(|value| !value.is_finite())
    {
        return Err(invalid("rotation input or metadata is invalid"));
    }
    let mut values = vec![0.0_f32; padded_dimension];
    values[..source.len()].copy_from_slice(source);
    let trunc = highest_power_of_two(source.len());
    let factor = 1.0_f32 / (trunc as f32).sqrt();
    let flip_stride = padded_dimension / 8;

    if trunc == padded_dimension {
        for pass in 0..4 {
            flip_signs(&mut values, &flips[pass * flip_stride..][..flip_stride]);
            hadamard(&mut values);
            rescale(&mut values, factor);
        }
    } else {
        let start = padded_dimension - trunc;
        for pass in 0..4 {
            flip_signs(&mut values, &flips[pass * flip_stride..][..flip_stride]);
            if pass % 2 == 0 {
                hadamard(&mut values[..trunc]);
                rescale(&mut values[..trunc], factor);
            } else {
                hadamard(&mut values[start..]);
                rescale(&mut values[start..], factor);
            }
            kac_walk(&mut values);
        }
        rescale(&mut values, 0.25);
    }
    if values.iter().any(|value| !value.is_finite()) {
        return Err(invalid("rotation produced non-finite values"));
    }
    Ok(values)
}

fn highest_power_of_two(value: usize) -> usize {
    1_usize << (usize::BITS - 1 - value.leading_zeros())
}

fn flip_signs(values: &mut [f32], masks: &[u8]) {
    for (index, value) in values.iter_mut().enumerate() {
        if masks[index / 8] & (1 << (index % 8)) != 0 {
            *value = -*value;
        }
    }
}

fn hadamard(values: &mut [f32]) {
    debug_assert!(values.len().is_power_of_two());
    let mut width = 1_usize;
    while width < values.len() {
        let step = width * 2;
        for base in (0..values.len()).step_by(step) {
            for offset in 0..width {
                let left = values[base + offset];
                let right = values[base + offset + width];
                values[base + offset] = left + right;
                values[base + offset + width] = left - right;
            }
        }
        width = step;
    }
}

fn kac_walk(values: &mut [f32]) {
    let half = values.len() / 2;
    for index in 0..half {
        let left = values[index];
        let right = values[index + half];
        values[index] = left + right;
        values[index + half] = left - right;
    }
}

fn rescale(values: &mut [f32], factor: f32) {
    for value in values {
        *value *= factor;
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_ROTATION", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotation_is_deterministic_and_nearly_norm_preserving() {
        for dimension in [64, 65, 128, 768, 1024] {
            let padded = padded_dimension(dimension).unwrap();
            let flips = generate_flips(17, padded).unwrap();
            let source = (0..dimension)
                .map(|index| (index as f32 * 0.17).sin())
                .collect::<Vec<_>>();
            let first = rotate(&source, padded, &flips).unwrap();
            let second = rotate(&source, padded, &flips).unwrap();
            assert_eq!(first, second);
            let source_norm = source.iter().map(|value| value * value).sum::<f32>();
            let output_norm = first.iter().map(|value| value * value).sum::<f32>();
            assert!((source_norm - output_norm).abs() <= source_norm * 2.0e-5 + 1.0e-5);
        }
    }

    #[test]
    fn seed_changes_the_rotation() {
        let source = vec![1.0_f32; 65];
        let padded = padded_dimension(source.len()).unwrap();
        let left = rotate(&source, padded, &generate_flips(1, padded).unwrap()).unwrap();
        let right = rotate(&source, padded, &generate_flips(2, padded).unwrap()).unwrap();
        assert_ne!(left, right);
    }
}
