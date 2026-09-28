use cognivium_index_api::partitioning::LocalityKey;

/// Stable random-projection key. It improves sequential locality without
/// participating in candidate selection or ranking.
pub(crate) fn projection_key(seed: u64, vector: &[f32]) -> LocalityKey {
    let mut output = [0_u8; LocalityKey::BYTES];
    let denominator = vector.len() as f64;
    for projection in 0..4_u64 {
        let sum = vector
            .iter()
            .enumerate()
            .map(|(dimension, value)| {
                let sign = if mix(seed ^ projection, dimension as u64) & 1 == 0 {
                    1.0_f64
                } else {
                    -1.0_f64
                };
                f64::from(*value) * sign
            })
            .sum::<f64>();
        let value = (sum / denominator) as f32;
        let bits = value.to_bits();
        let ordered = if bits & 0x8000_0000 == 0 {
            bits ^ 0x8000_0000
        } else {
            !bits
        };
        let start = projection as usize * 4;
        output[start..start + 4].copy_from_slice(&ordered.to_be_bytes());
    }
    LocalityKey(output)
}

fn mix(left: u64, right: u64) -> u64 {
    let mut value = left.wrapping_add(right.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_is_deterministic_and_seeded() {
        let vector = [0.25, -0.5, 0.75, 1.0];
        assert_eq!(projection_key(7, &vector), projection_key(7, &vector));
        assert_ne!(projection_key(7, &vector), projection_key(8, &vector));
    }
}
