//! Portable IEEE binary16 and bfloat16 conversion oracles.

use cognivium_common::{Result, StableError};

pub(crate) fn encode_fp16(value: f32) -> Result<u16> {
    if !value.is_finite() {
        return Err(numeric("FP16 input is not finite"));
    }
    let bits = value.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exponent = ((bits >> 23) & 0xff) as i32 - 127;
    let mantissa = bits & 0x7f_ffff;
    let magnitude = if exponent > 15 {
        return Err(numeric("FP16 input exceeds the finite binary16 range"));
    } else if exponent >= -14 {
        let significand = round_shift_even(mantissa, 13);
        let mut encoded = ((exponent + 15) as u32) << 10;
        encoded = encoded
            .checked_add(significand)
            .ok_or_else(|| numeric("FP16 rounding overflows"))?;
        if encoded >= 0x7c00 {
            return Err(numeric("FP16 rounding produces infinity"));
        }
        encoded as u16
    } else {
        let shift =
            u32::try_from(-exponent - 1).map_err(|_| numeric("FP16 subnormal shift is invalid"))?;
        if shift > 24 {
            0
        } else {
            round_shift_even(mantissa | 0x80_0000, shift) as u16
        }
    };
    Ok(sign | magnitude)
}

pub(crate) fn decode_fp16(value: u16) -> Result<f32> {
    let sign = u32::from(value & 0x8000) << 16;
    let exponent = (value >> 10) & 0x1f;
    let mantissa = u32::from(value & 0x03ff);
    let bits = match exponent {
        0 if mantissa == 0 => sign,
        0 => {
            let mut normalized = mantissa;
            let mut unbiased = -14_i32;
            while normalized & 0x0400 == 0 {
                normalized <<= 1;
                unbiased -= 1;
            }
            normalized &= 0x03ff;
            sign | (((unbiased + 127) as u32) << 23) | (normalized << 13)
        }
        0x1f => return Err(numeric("FP16 payload is not finite")),
        _ => sign | (u32::from(exponent + 112) << 23) | (mantissa << 13),
    };
    let output = f32::from_bits(bits);
    if output.is_finite() {
        Ok(output)
    } else {
        Err(numeric("FP16 payload decodes to a non-finite value"))
    }
}

pub(crate) fn encode_bf16(value: f32) -> Result<u16> {
    if !value.is_finite() {
        return Err(numeric("BF16 input is not finite"));
    }
    let bits = value.to_bits();
    let rounded = bits.wrapping_add(0x7fff_u32.wrapping_add((bits >> 16) & 1));
    let encoded = (rounded >> 16) as u16;
    decode_bf16(encoded)?;
    Ok(encoded)
}

pub(crate) fn decode_bf16(value: u16) -> Result<f32> {
    let output = f32::from_bits(u32::from(value) << 16);
    if output.is_finite() {
        Ok(output)
    } else {
        Err(numeric("BF16 payload decodes to a non-finite value"))
    }
}

fn round_shift_even(value: u32, shift: u32) -> u32 {
    debug_assert!((1..32).contains(&shift));
    let truncated = value >> shift;
    let remainder = value & ((1_u32 << shift) - 1);
    let halfway = 1_u32 << (shift - 1);
    truncated + u32::from(remainder > halfway || (remainder == halfway && truncated & 1 == 1))
}

fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_NUMERIC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fp16_known_values_and_boundaries_are_canonical() {
        for (value, bits) in [
            (0.0, 0x0000),
            (-0.0, 0x8000),
            (1.0, 0x3c00),
            (-2.0, 0xc000),
            (65_504.0, 0x7bff),
            (f32::from_bits(0x3380_0000), 0x0001),
        ] {
            assert_eq!(encode_fp16(value).unwrap(), bits);
            assert_eq!(decode_fp16(bits).unwrap().to_bits(), value.to_bits());
        }
        assert!(encode_fp16(65_520.0).is_err());
        assert!(decode_fp16(0x7c00).is_err());
    }

    #[test]
    fn fp16_and_bf16_round_ties_to_even() {
        assert_eq!(encode_fp16(f32::from_bits(0x3f80_1000)).unwrap(), 0x3c00);
        assert_eq!(encode_fp16(f32::from_bits(0x3f80_3000)).unwrap(), 0x3c02);
        assert_eq!(encode_bf16(f32::from_bits(0x3f80_8000)).unwrap(), 0x3f80);
        assert_eq!(encode_bf16(f32::from_bits(0x3f81_8000)).unwrap(), 0x3f82);
    }
}
