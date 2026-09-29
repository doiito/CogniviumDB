use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::Result;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;

use crate::config::{Algorithm, contract, limit, preprocess_vector_for, training_sample_limit};

#[derive(Debug, Clone)]
pub(crate) struct Sample {
    pub(crate) priority: u64,
    pub(crate) ordinal: u64,
    pub(crate) vector: Vec<f32>,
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

#[derive(Debug)]
pub(crate) struct TrainingSample {
    pub(crate) training_vector_count: u64,
    pub(crate) values: Vec<Sample>,
    pub(crate) digest: [u8; 32],
}

pub(crate) fn collect(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    source: &mut dyn ReplayableVectorSource,
) -> Result<TrainingSample> {
    let shape = source.shape();
    let expected_elements = shape
        .vector_count
        .checked_mul(u64::from(spec.dimension))
        .ok_or_else(|| limit("source element count overflows"))?;
    if shape.vector_elements != expected_elements {
        return Err(contract(
            "training source shape does not match its dimension",
        ));
    }
    let sample_limit = usize::try_from(training_sample_limit(spec, shape.vector_count)?)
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
        let vector = preprocess_vector_for(algorithm, spec, vector)?;
        if sample_limit == 0 {
            return Ok(());
        }
        let sample = Sample {
            priority: priority(spec.build_seed, ordinal),
            ordinal,
            vector,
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
    let mut values = samples.into_vec();
    values.sort_by_key(|sample| (sample.priority, sample.ordinal));
    let digest = digest_samples(spec, &values);
    Ok(TrainingSample {
        training_vector_count: shape.vector_count,
        values,
        digest,
    })
}

fn digest_samples(spec: VectorQuantizationSpec, samples: &[Sample]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-pq-training-sample-v1");
    hasher.update(&spec.dimension.to_le_bytes());
    hasher.update(&spec.build_seed.to_le_bytes());
    hasher.update(&(samples.len() as u64).to_le_bytes());
    for sample in samples {
        hasher.update(&sample.ordinal.to_le_bytes());
        for value in &sample.vector {
            hasher.update(&value.to_bits().to_le_bytes());
        }
    }
    *hasher.finalize().as_bytes()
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
