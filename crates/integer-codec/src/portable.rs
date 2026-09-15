use cognivium_common::{Result, StableError};

pub(crate) fn required_bytes(count: usize, width: u8) -> Result<usize> {
    if width > 64 {
        return Err(corrupt("integer block bit width exceeds 64"));
    }
    count
        .checked_mul(width as usize)
        .and_then(|bits| bits.checked_add(7))
        .map(|bits| bits / 8)
        .ok_or_else(|| corrupt("integer block bit length overflow"))
}

pub(crate) fn pack(residuals: &[u64], width: u8, output: &mut Vec<u8>) -> Result<()> {
    let bytes = required_bytes(residuals.len(), width)?;
    let start = output.len();
    output
        .try_reserve_exact(bytes)
        .map_err(|_| limit("integer block output allocation failed"))?;
    if width == 0 {
        if residuals.iter().any(|value| *value != 0) {
            return Err(corrupt("zero-width integer block has a non-zero residual"));
        }
        return Ok(());
    }
    let mask = if width == 64 {
        u64::MAX
    } else {
        (1_u64 << width) - 1
    };
    let mut accumulator = 0_u128;
    let mut accumulator_bits = 0_u32;
    for value in residuals.iter().copied() {
        if value & !mask != 0 {
            return Err(corrupt("integer residual exceeds its declared bit width"));
        }
        accumulator |= u128::from(value) << accumulator_bits;
        accumulator_bits += u32::from(width);
        while accumulator_bits >= 8 {
            output.push(accumulator as u8);
            accumulator >>= 8;
            accumulator_bits -= 8;
        }
    }
    if accumulator_bits != 0 {
        output.push(accumulator as u8);
    }
    debug_assert_eq!(output.len() - start, bytes);
    Ok(())
}

pub(crate) fn unpack(input: &[u8], count: usize, width: u8) -> Result<Vec<u64>> {
    if input.len() != required_bytes(count, width)? {
        return Err(corrupt("integer block payload length is not canonical"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(count)
        .map_err(|_| limit("integer block decoded allocation failed"))?;
    let mut cursor = 0usize;
    let mut accumulator = 0_u128;
    let mut accumulator_bits = 0_u32;
    let mask = if width == 64 {
        u128::from(u64::MAX)
    } else if width == 0 {
        0
    } else {
        (1_u128 << width) - 1
    };
    for _ in 0..count {
        while accumulator_bits < u32::from(width) {
            let byte = *input
                .get(cursor)
                .ok_or_else(|| corrupt("integer block payload is truncated"))?;
            accumulator |= u128::from(byte) << accumulator_bits;
            accumulator_bits += 8;
            cursor += 1;
        }
        output.push((accumulator & mask) as u64);
        accumulator >>= width;
        accumulator_bits -= u32::from(width);
    }
    if let Some(last) = input.last().copied() {
        let used = count.saturating_mul(width as usize) % 8;
        if used != 0 && last >> used != 0 {
            return Err(corrupt("integer block has non-zero tail padding"));
        }
    }
    Ok(output)
}

pub(crate) fn bit_width(value: u64) -> u8 {
    (u64::BITS - value.leading_zeros()) as u8
}

pub(crate) fn decoded_crc(values: &[u64]) -> u32 {
    let mut hasher = cognivium_common::checksum::Hasher::new();
    for value in values {
        hasher.update(&value.to_le_bytes());
    }
    hasher.finalize()
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("CORRUPT_INTEGER_CODEC", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INTEGER_CODEC_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_width_and_tail_length_round_trips() {
        for width in 0..=64 {
            for count in [0, 1, 7, 8, 9, 127, 128] {
                let mask = if width == 64 {
                    u64::MAX
                } else if width == 0 {
                    0
                } else {
                    (1_u64 << width) - 1
                };
                let values = (0..count)
                    .map(|index| ((index as u64).wrapping_mul(0x9e37_79b9)) & mask)
                    .collect::<Vec<_>>();
                let mut encoded = Vec::new();
                pack(&values, width, &mut encoded).unwrap();
                assert_eq!(unpack(&encoded, count, width).unwrap(), values);
            }
        }
    }
}
