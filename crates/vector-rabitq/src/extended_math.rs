use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetric;
use cognivium_vector_rabitq_kernel::QueryKernel;

use crate::bitplanes;
use crate::math::Factors;

const ERROR_MULTIPLIER: f64 = 1.9;

#[derive(Debug, Clone, Copy)]
struct Event {
    threshold: f64,
    index: usize,
}

impl PartialEq for Event {
    fn eq(&self, other: &Self) -> bool {
        self.threshold == other.threshold && self.index == other.index
    }
}

impl Eq for Event {}

impl PartialOrd for Event {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Event {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .threshold
            .total_cmp(&self.threshold)
            .then_with(|| other.index.cmp(&self.index))
    }
}

pub(crate) fn encode(
    metric: VectorMetric,
    vector: &[f32],
    centroid: &[f32],
    bits: u8,
    planes: &mut [u8],
) -> Result<Factors> {
    validate_shape(vector, centroid, bits, planes)?;
    let residual = vector
        .iter()
        .zip(centroid)
        .map(|(value, center)| f64::from(*value) - f64::from(*center))
        .collect::<Vec<_>>();
    let l2_squared = residual.iter().map(|value| value * value).sum::<f64>();
    if l2_squared == 0.0 {
        planes.fill(0);
        return Ok(Factors {
            add: if metric == VectorMetric::L2 { 0.0 } else { 1.0 },
            rescale: 0.0,
            error: 0.0,
        });
    }
    if !l2_squared.is_finite() {
        return Err(invalid("extended residual norm is invalid"));
    }
    let norm = l2_squared.sqrt();
    let magnitudes = residual
        .iter()
        .map(|value| value.abs() / norm)
        .collect::<Vec<_>>();
    let extra_bits = bits - 1;
    let scale = best_scale(&magnitudes, extra_bits)?;
    let maximum = (1_u16 << extra_bits) - 1;
    let mut codes = Vec::with_capacity(vector.len());
    for (residual, magnitude) in residual.iter().zip(&magnitudes) {
        let mut level = quantized_level(*magnitude, scale, maximum)?;
        if *residual <= 0.0 {
            level = maximum - level;
        }
        let sign = u16::from(*residual > 0.0) << extra_bits;
        codes.push(u8::try_from(level + sign).map_err(|_| invalid("code overflows"))?);
    }
    bitplanes::pack(&codes, bits, planes)?;

    let center = -((1_u16 << bits) as f64 - 1.0) * 0.5;
    let mut residual_code_ip = 0.0_f64;
    let mut centroid_code_ip = 0.0_f64;
    let mut residual_centroid_ip = 0.0_f64;
    let mut code_norm_squared = 0.0_f64;
    for ((residual, centroid), code) in residual.iter().zip(centroid).zip(codes) {
        let centered = f64::from(code) + center;
        residual_code_ip += residual * centered;
        centroid_code_ip += f64::from(*centroid) * centered;
        residual_centroid_ip += residual * f64::from(*centroid);
        code_norm_squared += centered * centered;
    }
    if !residual_code_ip.is_finite() || residual_code_ip <= 0.0 {
        return Err(invalid("extended residual/code inner product is invalid"));
    }
    let normalized_error =
        ((l2_squared * code_norm_squared / (residual_code_ip * residual_code_ip)) - 1.0)
            / (vector.len() as f64 - 1.0);
    let temporary_error = norm * ERROR_MULTIPLIER * normalized_error.max(0.0).sqrt();
    factors(
        metric,
        l2_squared,
        residual_code_ip,
        centroid_code_ip,
        residual_centroid_ip,
        temporary_error,
    )
}

pub(crate) fn estimate(
    query: &[f32],
    planes: &[u8],
    bits: u8,
    kernel: QueryKernel,
    factors: Factors,
    query_add: f32,
    query_error: f32,
) -> Result<(f32, f32)> {
    if [
        factors.add,
        factors.rescale,
        factors.error,
        query_add,
        query_error,
    ]
    .iter()
    .any(|value| !value.is_finite())
        || factors.error < 0.0
        || query_error < 0.0
    {
        return Err(invalid("extended estimate factors are invalid"));
    }
    let inner = bitplanes::centered_dot(query, planes, bits, kernel)?;
    let estimate =
        f64::from(factors.add) + f64::from(query_add) + f64::from(factors.rescale) * inner;
    let uncertainty = f64::from(factors.error) * f64::from(query_error);
    Ok((
        finite_f32(estimate, "extended distance estimate overflows")?,
        finite_f32(uncertainty, "extended uncertainty overflows")?,
    ))
}

fn best_scale(magnitudes: &[f64], extra_bits: u8) -> Result<f64> {
    let maximum = (1_u16 << extra_bits) - 1;
    let max_magnitude = magnitudes.iter().copied().fold(0.0_f64, f64::max);
    if max_magnitude == 0.0 {
        return Ok(0.0);
    }
    let tight_start = match extra_bits {
        3 => 0.52,
        6 => 0.75,
        _ => return Err(invalid("unsupported extended magnitude width")),
    };
    let end = (f64::from(maximum) + 10.0) / max_magnitude;
    let start = end * tight_start;
    let mut levels = Vec::with_capacity(magnitudes.len());
    let mut heap = BinaryHeap::with_capacity(magnitudes.len());
    let mut denominator_squared = magnitudes.len() as f64 * 0.25;
    let mut numerator = 0.0_f64;
    for (index, magnitude) in magnitudes.iter().copied().enumerate() {
        let level = quantized_level(magnitude, start, maximum)?;
        levels.push(level);
        denominator_squared += f64::from(level * level + level);
        numerator += (f64::from(level) + 0.5) * magnitude;
        if magnitude > 0.0 && level < maximum {
            let threshold = f64::from(level + 1) / magnitude;
            if threshold < end {
                heap.push(Event { threshold, index });
            }
        }
    }
    let mut best_score = numerator / denominator_squared.sqrt();
    let mut best = start;
    while let Some(first) = heap.pop() {
        let threshold = first.threshold;
        advance_event(
            first,
            magnitudes,
            maximum,
            end,
            &mut levels,
            &mut heap,
            &mut numerator,
            &mut denominator_squared,
        );
        while heap
            .peek()
            .is_some_and(|event| event.threshold == threshold)
        {
            let event = heap.pop().expect("peeked event exists");
            advance_event(
                event,
                magnitudes,
                maximum,
                end,
                &mut levels,
                &mut heap,
                &mut numerator,
                &mut denominator_squared,
            );
        }
        let score = numerator / denominator_squared.sqrt();
        if score > best_score {
            best_score = score;
            best = threshold;
        }
    }
    Ok(best)
}

#[allow(clippy::too_many_arguments)]
fn advance_event(
    event: Event,
    magnitudes: &[f64],
    maximum: u16,
    end: f64,
    levels: &mut [u16],
    heap: &mut BinaryHeap<Event>,
    numerator: &mut f64,
    denominator_squared: &mut f64,
) {
    levels[event.index] += 1;
    let level = levels[event.index];
    *denominator_squared += 2.0 * f64::from(level);
    *numerator += magnitudes[event.index];
    if level < maximum {
        let threshold = f64::from(level + 1) / magnitudes[event.index];
        if threshold < end {
            heap.push(Event {
                threshold,
                index: event.index,
            });
        }
    }
}

fn quantized_level(magnitude: f64, scale: f64, maximum: u16) -> Result<u16> {
    if !magnitude.is_finite() || magnitude < 0.0 || !scale.is_finite() || scale < 0.0 {
        return Err(invalid("extended scale search input is invalid"));
    }
    if magnitude == 0.0 {
        return Ok(0);
    }
    let mut level = (scale * magnitude).min(f64::from(maximum)) as u16;
    if level < maximum && f64::from(level + 1) / magnitude <= scale {
        level += 1;
    } else if level > 0 && f64::from(level) / magnitude > scale {
        level -= 1;
    }
    Ok(level)
}

fn factors(
    metric: VectorMetric,
    l2_squared: f64,
    residual_code_ip: f64,
    centroid_code_ip: f64,
    residual_centroid_ip: f64,
    temporary_error: f64,
) -> Result<Factors> {
    let (add, rescale, error) = match metric {
        VectorMetric::L2 => (
            l2_squared + 2.0 * l2_squared * centroid_code_ip / residual_code_ip,
            -2.0 * l2_squared / residual_code_ip,
            2.0 * temporary_error,
        ),
        VectorMetric::Cosine => (
            1.0 - residual_centroid_ip + l2_squared * centroid_code_ip / residual_code_ip,
            -l2_squared / residual_code_ip,
            temporary_error,
        ),
        _ => return Err(invalid("extended RaBitQ does not support this metric")),
    };
    Ok(Factors {
        add: finite_f32(add, "extended additive factor overflows")?,
        rescale: finite_f32(rescale, "extended scale factor overflows")?,
        error: finite_f32(error, "extended error factor overflows")?,
    })
}

fn validate_shape(vector: &[f32], centroid: &[f32], bits: u8, planes: &[u8]) -> Result<()> {
    if vector.len() != centroid.len()
        || vector.len() < 2
        || planes.len() != bitplanes::encoded_bytes(vector.len(), bits)?
        || vector
            .iter()
            .chain(centroid)
            .any(|value| !value.is_finite())
    {
        return Err(invalid("extended encoder shape or values are invalid"));
    }
    Ok(())
}

fn finite_f32(value: f64, message: &'static str) -> Result<f32> {
    let value = value as f32;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(invalid(message))
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_NUMERIC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_search_is_deterministic_and_finite() {
        let magnitudes = [0.0, 0.1, 0.2, 0.3, 0.4];
        for bits in [3, 6] {
            let first = best_scale(&magnitudes, bits).unwrap();
            assert!(first.is_finite() && first > 0.0);
            assert_eq!(first, best_scale(&magnitudes, bits).unwrap());
        }
    }

    #[test]
    fn higher_width_reduces_error_on_fixed_residual() {
        let vector = (0..64)
            .map(|index| ((index as f32 + 0.5) * 0.37).sin())
            .collect::<Vec<_>>();
        let centroid = vec![0.0; 64];
        let query = (0..64)
            .map(|index| ((index as f32 + 0.25) * 0.19).cos())
            .collect::<Vec<_>>();
        let exact = vector
            .iter()
            .zip(&query)
            .map(|(left, right)| f64::from(*left - *right).powi(2))
            .sum::<f64>();
        let (query_add, query_error) =
            crate::math::query_terms(VectorMetric::L2, &query, &centroid).unwrap();
        let mut errors = Vec::new();
        for bits in [4, 7] {
            let mut planes = vec![0; bitplanes::encoded_bytes(64, bits).unwrap()];
            let factors = encode(VectorMetric::L2, &vector, &centroid, bits, &mut planes).unwrap();
            let estimate = estimate(
                &query,
                &planes,
                bits,
                QueryKernel::portable(),
                factors,
                query_add,
                query_error,
            )
            .unwrap()
            .0;
            errors.push((f64::from(estimate) - exact).abs());
        }
        assert!(
            errors[1] <= errors[0],
            "7-bit={:?}, 4-bit={:?}",
            errors[1],
            errors[0]
        );
    }
}
