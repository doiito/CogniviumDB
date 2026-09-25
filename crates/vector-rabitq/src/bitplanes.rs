use cognivium_common::{Result, StableError};

pub(crate) fn encoded_bytes(dimension: usize, bits: u8) -> Result<usize> {
    validate_bits(bits)?;
    if dimension == 0 || !dimension.is_multiple_of(8) {
        return Err(invalid(
            "bit-plane dimension must be a positive multiple of eight",
        ));
    }
    dimension
        .checked_div(8)
        .and_then(|bytes| bytes.checked_mul(usize::from(bits)))
        .ok_or_else(limit)
}

pub(crate) fn pack(codes: &[u8], bits: u8, output: &mut [u8]) -> Result<()> {
    let plane_bytes = codes.len().div_ceil(8);
    if output.len() != encoded_bytes(codes.len(), bits)? {
        return Err(invalid("bit-plane output has the wrong length"));
    }
    let maximum = (1_u16 << bits) - 1;
    output.fill(0);
    for (index, code) in codes.iter().copied().enumerate() {
        if u16::from(code) > maximum {
            return Err(invalid("quantized code exceeds its declared bit width"));
        }
        for plane in 0..bits {
            if code & (1 << plane) != 0 {
                output[usize::from(plane) * plane_bytes + index / 8] |= 1 << (index % 8);
            }
        }
    }
    Ok(())
}

pub(crate) fn centered_dot(query: &[f32], planes: &[u8], bits: u8) -> Result<f64> {
    let plane_bytes = query.len().div_ceil(8);
    if planes.len() != encoded_bytes(query.len(), bits)?
        || query.iter().any(|value| !value.is_finite())
    {
        return Err(invalid("bit-plane dot product inputs are invalid"));
    }
    let center = -((1_u16 << bits) as f64 - 1.0) * 0.5;
    let mut dot = center * query.iter().map(|value| f64::from(*value)).sum::<f64>();
    for plane_index in 0..bits {
        let plane = &planes
            [usize::from(plane_index) * plane_bytes..usize::from(plane_index + 1) * plane_bytes];
        let mut selected = 0.0_f64;
        for (index, value) in query.iter().enumerate() {
            if plane[index / 8] & (1 << (index % 8)) != 0 {
                selected += f64::from(*value);
            }
        }
        dot += selected * f64::from(1_u32 << plane_index);
    }
    Ok(dot)
}

fn validate_bits(bits: u8) -> Result<()> {
    if matches!(bits, 4 | 7) {
        Ok(())
    } else {
        Err(invalid("only 4-bit and 7-bit extended codes are supported"))
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_EXTENDED_CODE", message)
}

fn limit() -> StableError {
    StableError::new(
        "RABITQ_MEMORY_LIMIT",
        "RaBitQ memory or artifact size exceeds supported limits",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_bit_plane_order_and_centered_dot() {
        let codes = [0_u8, 1, 2, 3, 8, 9, 14, 15];
        let mut packed = vec![0; encoded_bytes(codes.len(), 4).unwrap()];
        pack(&codes, 4, &mut packed).unwrap();
        assert_eq!(packed, [0xaa, 0xcc, 0xc0, 0xf0]);
        let query = [1.0_f32; 8];
        let expected = codes.iter().map(|code| f64::from(*code) - 7.5).sum::<f64>();
        assert_eq!(centered_dot(&query, &packed, 4).unwrap(), expected);
    }
}
