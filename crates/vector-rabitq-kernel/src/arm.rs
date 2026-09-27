use std::arch::aarch64::*;

use crate::ValidatedInput;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NeonToken {
    _private: (),
}

impl NeonToken {
    pub(crate) fn detect() -> Option<Self> {
        std::arch::is_aarch64_feature_detected!("neon").then_some(Self { _private: () })
    }
}

pub(crate) fn centered_dot_neon(token: NeonToken, input: ValidatedInput<'_>) -> f64 {
    // SAFETY: the token can only be constructed after successful NEON
    // detection, and ValidatedInput can only be built after slice validation.
    unsafe { centered_dot_neon_impl(token, input) }
}

#[target_feature(enable = "neon")]
unsafe fn centered_dot_neon_impl(_token: NeonToken, input: ValidatedInput<'_>) -> f64 {
    let ValidatedInput {
        query,
        planes,
        bits,
    } = input;
    let plane_bytes = query.len() / 8;
    let center = -((1_u16 << bits) as f64 - 1.0) * 0.5;
    let mut dot = center * query.iter().map(|value| f64::from(*value)).sum::<f64>();
    let bit_masks = [1_u32, 2, 4, 8];
    // SAFETY: local arrays have the exact lane count required by the loads.
    let mask = unsafe { vld1q_u32(bit_masks.as_ptr()) };
    let zero = vdupq_n_f32(0.0);
    for plane_index in 0..bits {
        let plane = &planes
            [usize::from(plane_index) * plane_bytes..usize::from(plane_index + 1) * plane_bytes];
        let mut selected = 0.0_f64;
        for (block, byte) in plane.iter().copied().enumerate() {
            for half in 0..2 {
                let shifted = u32::from(byte >> (half * 4));
                let repeated = vdupq_n_u32(shifted);
                let lane_mask = vceqq_u32(vandq_u32(repeated, mask), mask);
                // SAFETY: validation proves every block has eight query elements.
                let values = unsafe { vld1q_f32(query.as_ptr().add(block * 8 + half * 4)) };
                let chosen = vbslq_f32(lane_mask, values, zero);
                let low = vcvt_f64_f32(vget_low_f32(chosen));
                let high = vcvt_high_f64_f32(chosen);
                let mut lanes = [0.0_f64; 4];
                // SAFETY: both stores target two in-bounds f64 lanes.
                unsafe {
                    vst1q_f64(lanes.as_mut_ptr(), low);
                    vst1q_f64(lanes.as_mut_ptr().add(2), high);
                }
                for lane in lanes {
                    selected += lane;
                }
            }
        }
        dot += selected * f64::from(1_u32 << plane_index);
    }
    dot
}
