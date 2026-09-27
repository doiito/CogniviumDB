use std::arch::x86_64::*;

use crate::ValidatedInput;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Avx2Token {
    _private: (),
}

impl Avx2Token {
    pub(crate) fn detect() -> Option<Self> {
        std::arch::is_x86_feature_detected!("avx2").then_some(Self { _private: () })
    }
}

pub(crate) fn centered_dot_avx2(token: Avx2Token, input: ValidatedInput<'_>) -> f64 {
    // SAFETY: the token can only be constructed after successful AVX2
    // detection, and ValidatedInput can only be built after slice validation.
    unsafe { centered_dot_avx2_impl(token, input) }
}

#[target_feature(enable = "avx2")]
unsafe fn centered_dot_avx2_impl(_token: Avx2Token, input: ValidatedInput<'_>) -> f64 {
    let ValidatedInput {
        query,
        planes,
        bits,
    } = input;
    let plane_bytes = query.len() / 8;
    let center = -((1_u16 << bits) as f64 - 1.0) * 0.5;
    let mut dot = center * query.iter().map(|value| f64::from(*value)).sum::<f64>();
    let bit_masks = _mm256_setr_epi32(1, 2, 4, 8, 16, 32, 64, 128);
    let zero = _mm256_setzero_si256();
    for plane_index in 0..bits {
        let plane = &planes
            [usize::from(plane_index) * plane_bytes..usize::from(plane_index + 1) * plane_bytes];
        let mut selected = 0.0_f64;
        for (block, byte) in plane.iter().copied().enumerate() {
            let repeated = _mm256_set1_epi32(i32::from(byte));
            let isolated = _mm256_and_si256(repeated, bit_masks);
            let selected_i32 = _mm256_cmpgt_epi32(isolated, zero);
            // SAFETY: validation proves every block has eight query elements.
            let values = unsafe { _mm256_loadu_ps(query.as_ptr().add(block * 8)) };
            let chosen = _mm256_and_ps(values, _mm256_castsi256_ps(selected_i32));
            let low = _mm256_cvtps_pd(_mm256_castps256_ps128(chosen));
            let high = _mm256_cvtps_pd(_mm256_extractf128_ps(chosen, 1));
            let mut lanes = [0.0_f64; 8];
            // SAFETY: both stores target four in-bounds f64 lanes.
            unsafe {
                _mm256_storeu_pd(lanes.as_mut_ptr(), low);
                _mm256_storeu_pd(lanes.as_mut_ptr().add(4), high);
            }
            for lane in lanes {
                selected += lane;
            }
        }
        dot += selected * f64::from(1_u32 << plane_index);
    }
    dot
}
