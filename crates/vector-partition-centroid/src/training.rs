use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::VectorPartitioningSpec;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;

#[derive(Debug)]
struct Sample {
    priority: u64,
    ordinal: u64,
    vector: Vec<f32>,
}

impl PartialEq for Sample {
    fn eq(&self, other: &Self) -> bool {
        (self.priority, self.ordinal) == (other.priority, other.ordinal)
    }
}

impl Eq for Sample {}

impl PartialOrd for Sample {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Sample {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.priority, self.ordinal).cmp(&(other.priority, other.ordinal))
    }
}

pub(crate) fn train(
    spec: &VectorPartitioningSpec,
    source: &mut dyn ReplayableVectorSource,
) -> Result<(u64, u64, Vec<f32>)> {
    let shape = source.shape();
    let expected_elements = shape
        .vector_count
        .checked_mul(u64::from(spec.dimension))
        .ok_or_else(|| limit("source element count overflows"))?;
    if shape.vector_elements != expected_elements {
        return Err(contract("source shape does not match partition dimension"));
    }
    let sample_limit = usize::try_from(shape.vector_count.min(spec.max_training_vectors))
        .map_err(|_| limit("training sample count exceeds address space"))?;
    let mut samples = BinaryHeap::<Sample>::new();
    samples
        .try_reserve(sample_limit)
        .map_err(|_| limit("training sample allocation failed"))?;
    let mut expected_ordinal = 0_u64;
    source.visit(&mut |ordinal, vector| {
        if ordinal != expected_ordinal {
            return Err(contract("training source ordinals are not contiguous"));
        }
        expected_ordinal = expected_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("training source ordinal overflows"))?;
        let prepared = prepare_vector(spec, vector)?;
        if sample_limit == 0 {
            return Ok(());
        }
        let sample = Sample {
            priority: priority(spec.build_seed, ordinal),
            ordinal,
            vector: prepared,
        };
        if samples.len() < sample_limit {
            samples.push(sample);
        } else if samples.peek().is_some_and(|worst| sample < *worst) {
            samples.pop();
            samples.push(sample);
        }
        Ok(())
    })?;
    if expected_ordinal != shape.vector_count {
        return Err(contract("training source emitted the wrong vector count"));
    }
    let mut samples = samples.into_vec();
    samples.sort_by_key(|sample| (sample.priority, sample.ordinal));
    let sampled_count = samples.len() as u64;
    let centroids = lloyd(spec, &samples)?;
    Ok((shape.vector_count, sampled_count, centroids))
}

fn lloyd(spec: &VectorPartitioningSpec, samples: &[Sample]) -> Result<Vec<f32>> {
    let dimension = spec.dimension as usize;
    let partitions = spec.partition_count as usize;
    let elements = partitions
        .checked_mul(dimension)
        .ok_or_else(|| limit("centroid element count overflows"))?;
    let mut centroids = vec![0.0_f32; elements];
    if samples.is_empty() {
        return Ok(centroids);
    }
    for partition in 0..partitions {
        let sample_index = partition.saturating_mul(samples.len()) / partitions;
        let sample = &samples[sample_index.min(samples.len() - 1)].vector;
        centroids[partition * dimension..(partition + 1) * dimension].copy_from_slice(sample);
    }
    let mut sums = vec![0.0_f64; elements];
    let mut counts = vec![0_u64; partitions];
    for _ in 0..spec.training_iterations {
        sums.fill(0.0);
        counts.fill(0);
        for sample in samples {
            let partition = nearest(spec.metric, &sample.vector, &centroids, dimension)?;
            counts[partition] = counts[partition]
                .checked_add(1)
                .ok_or_else(|| numeric("cluster count overflows"))?;
            let base = partition * dimension;
            for (offset, value) in sample.vector.iter().enumerate() {
                sums[base + offset] += f64::from(*value);
                if !sums[base + offset].is_finite() {
                    return Err(numeric("centroid accumulation overflows"));
                }
            }
        }
        for (partition, count) in counts.iter().copied().enumerate() {
            let range = partition * dimension..(partition + 1) * dimension;
            if count == 0 {
                let index = partition.saturating_mul(samples.len()) / partitions;
                centroids[range].copy_from_slice(&samples[index.min(samples.len() - 1)].vector);
                continue;
            }
            let denominator = count as f64;
            for offset in range.clone() {
                centroids[offset] = (sums[offset] / denominator) as f32;
            }
            if spec.metric == VectorMetric::Cosine {
                normalize_in_place(&mut centroids[range])?;
            }
        }
    }
    Ok(centroids)
}

pub(crate) fn prepare_vector(spec: &VectorPartitioningSpec, vector: &[f32]) -> Result<Vec<f32>> {
    if vector.len() != spec.dimension as usize || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract("vector shape or value is invalid"));
    }
    let mut output = vector.to_vec();
    if spec.metric == VectorMetric::Cosine {
        normalize_in_place(&mut output)?;
    }
    Ok(output)
}

pub(crate) fn nearest(
    metric: VectorMetric,
    vector: &[f32],
    centroids: &[f32],
    dimension: usize,
) -> Result<usize> {
    let mut best = None::<(f32, usize)>;
    for (partition, centroid) in centroids.chunks_exact(dimension).enumerate() {
        let distance = distance(metric, vector, centroid)?;
        if best.is_none_or(|current| {
            distance
                .total_cmp(&current.0)
                .then(partition.cmp(&current.1))
                .is_lt()
        }) {
            best = Some((distance, partition));
        }
    }
    best.map(|value| value.1)
        .ok_or_else(|| contract("partition model has no centroids"))
}

pub(crate) fn distance(metric: VectorMetric, left: &[f32], right: &[f32]) -> Result<f32> {
    let value = match metric {
        VectorMetric::L2 => left
            .iter()
            .zip(right)
            .map(|(left, right)| {
                let difference = f64::from(*left) - f64::from(*right);
                difference * difference
            })
            .sum::<f64>()
            .sqrt(),
        VectorMetric::Cosine => {
            1.0 - left
                .iter()
                .zip(right)
                .map(|(left, right)| f64::from(*left) * f64::from(*right))
                .sum::<f64>()
        }
        _ => return Err(contract("partition metric is unsupported")),
    };
    if !value.is_finite() || value > f64::from(f32::MAX) {
        return Err(numeric("partition distance is not finite"));
    }
    Ok(value.max(0.0) as f32)
}

pub(crate) fn locality_key(seed: u64, vector: &[f32]) -> [u8; 16] {
    let mut output = [0_u8; 16];
    for projection in 0..4_u64 {
        let value = vector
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
            .sum::<f64>() as f32;
        let bits = value.to_bits();
        let ordered = if bits & 0x8000_0000 == 0 {
            bits ^ 0x8000_0000
        } else {
            !bits
        };
        output[projection as usize * 4..projection as usize * 4 + 4]
            .copy_from_slice(&ordered.to_be_bytes());
    }
    output
}

fn normalize_in_place(vector: &mut [f32]) -> Result<()> {
    let norm = vector
        .iter()
        .map(|value| {
            let value = f64::from(*value);
            value * value
        })
        .sum::<f64>()
        .sqrt();
    if !norm.is_finite() || norm == 0.0 {
        return Err(numeric("cosine vector norm is invalid"));
    }
    for value in vector {
        *value = (f64::from(*value) / norm) as f32;
    }
    Ok(())
}

fn priority(seed: u64, ordinal: u64) -> u64 {
    mix(seed ^ 0x9e37_79b9_7f4a_7c15, ordinal)
}

fn mix(left: u64, right: u64) -> u64 {
    let mut value = left.wrapping_add(right.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_NUMERIC", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MEMORY_LIMIT", message)
}
