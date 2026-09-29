use cognivium_common::Result;
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::VectorQuantizationSpec;

use crate::config::{
    Algorithm, CENTROID_COUNT, SUBVECTOR_DIMENSIONS, TRAINING_ITERATIONS, codebook_elements_for,
    contract, limit, numeric, padded_dimension_for, subspace_count_for,
};
use crate::sampling::Sample;

pub(crate) fn train(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    samples: &[Sample],
) -> Result<Vec<f32>> {
    let subspaces = subspace_count_for(algorithm, spec.dimension)? as usize;
    let subdimension = SUBVECTOR_DIMENSIONS as usize;
    let centroid_count = CENTROID_COUNT as usize;
    let elements = subspaces
        .checked_mul(centroid_count)
        .and_then(|value| value.checked_mul(subdimension))
        .ok_or_else(|| limit("codebook element count overflows"))?;
    let mut codebooks = Vec::new();
    codebooks
        .try_reserve_exact(elements)
        .map_err(|_| limit("codebook allocation failed"))?;
    codebooks.resize(elements, 0.0_f32);
    if samples.is_empty() {
        return Ok(codebooks);
    }
    for subspace in 0..subspaces {
        let source_start = subspace * subdimension;
        for centroid in 0..centroid_count {
            let sample_index = centroid.saturating_mul(samples.len()) / centroid_count;
            let sample = &samples[sample_index.min(samples.len() - 1)].vector;
            let destination = codebook_range(subspace, centroid)?;
            codebooks[destination]
                .copy_from_slice(&sample[source_start..source_start + subdimension]);
        }
    }
    let mut sums = vec![0.0_f64; elements];
    let mut counts = vec![0_u64; subspaces * centroid_count];
    for _ in 0..TRAINING_ITERATIONS {
        sums.fill(0.0);
        counts.fill(0);
        for sample in samples {
            for subspace in 0..subspaces {
                let vector = subvector(&sample.vector, subspace)?;
                let centroid = nearest(&codebooks, subspace, vector)?;
                let cluster = subspace * centroid_count + centroid;
                counts[cluster] = counts[cluster]
                    .checked_add(1)
                    .ok_or_else(|| numeric("PQ cluster count overflows"))?;
                let base = cluster * subdimension;
                for (offset, value) in vector.iter().enumerate() {
                    sums[base + offset] += f64::from(*value);
                    if !sums[base + offset].is_finite() {
                        return Err(numeric("PQ centroid accumulation overflows"));
                    }
                }
            }
        }
        for subspace in 0..subspaces {
            for centroid in 0..centroid_count {
                let cluster = subspace * centroid_count + centroid;
                let range = codebook_range(subspace, centroid)?;
                let count = counts[cluster];
                if count == 0 {
                    let sample_index = centroid.saturating_mul(samples.len()) / centroid_count;
                    let sample = &samples[sample_index.min(samples.len() - 1)].vector;
                    let source = subspace * subdimension;
                    codebooks[range].copy_from_slice(&sample[source..source + subdimension]);
                    continue;
                }
                let denominator = count as f64;
                for (value, sum) in codebooks[range]
                    .iter_mut()
                    .zip(&sums[cluster * subdimension..(cluster + 1) * subdimension])
                {
                    let next = *sum / denominator;
                    if !next.is_finite() || next.abs() > f64::from(f32::MAX) {
                        return Err(numeric("PQ centroid is not representable as f32"));
                    }
                    *value = next as f32;
                }
            }
        }
    }
    Ok(codebooks)
}

pub(crate) fn encode(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    codebooks: &[f32],
    prepared: &[f32],
    output: &mut [u8],
) -> Result<()> {
    validate_codebooks(algorithm, spec, codebooks)?;
    if prepared.len() != padded_dimension_for(algorithm, spec.dimension)? as usize
        || output.len() != subspace_count_for(algorithm, spec.dimension)? as usize
    {
        return Err(contract("PQ encode shape is invalid"));
    }
    for (subspace, code) in output.iter_mut().enumerate() {
        let vector = subvector(prepared, subspace)?;
        *code = u8::try_from(nearest(codebooks, subspace, vector)?)
            .map_err(|_| contract("PQ centroid ordinal is invalid"))?;
    }
    Ok(())
}

pub(crate) fn adc_table(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    codebooks: &[f32],
    query: &[f32],
) -> Result<Vec<f32>> {
    validate_codebooks(algorithm, spec, codebooks)?;
    if query.len() != padded_dimension_for(algorithm, spec.dimension)? as usize {
        return Err(contract("PQ query shape is invalid"));
    }
    let subspaces = subspace_count_for(algorithm, spec.dimension)? as usize;
    let centroid_count = CENTROID_COUNT as usize;
    let mut table = Vec::new();
    table
        .try_reserve_exact(
            subspaces
                .checked_mul(centroid_count)
                .ok_or_else(|| limit("ADC table shape overflows"))?,
        )
        .map_err(|_| limit("ADC table allocation failed"))?;
    for subspace in 0..subspaces {
        let query = subvector(query, subspace)?;
        for centroid in 0..centroid_count {
            let centroid = &codebooks[codebook_range(subspace, centroid)?];
            let value = match spec.metric {
                VectorMetric::L2 | VectorMetric::L2Squared => squared_l2(query, centroid)?,
                VectorMetric::Cosine | VectorMetric::InnerProduct => -dot(query, centroid)?,
                _ => return Err(contract("PQ metric is unsupported")),
            };
            table.push(value);
        }
    }
    Ok(table)
}

pub(crate) fn estimate(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    table: &[f32],
    code: &[u8],
) -> Result<f32> {
    let subspaces = subspace_count_for(algorithm, spec.dimension)? as usize;
    if code.len() != subspaces || table.len() != subspaces * CENTROID_COUNT as usize {
        return Err(contract("PQ estimate shape is invalid"));
    }
    let mut total = 0.0_f64;
    for (subspace, centroid) in code.iter().copied().enumerate() {
        total += f64::from(table[subspace * CENTROID_COUNT as usize + centroid as usize]);
        if !total.is_finite() {
            return Err(numeric("PQ distance accumulation overflows"));
        }
    }
    let value = match spec.metric {
        VectorMetric::L2 => total.max(0.0).sqrt(),
        VectorMetric::L2Squared => total.max(0.0),
        VectorMetric::Cosine => (1.0 + total).max(0.0),
        VectorMetric::InnerProduct => total,
        _ => return Err(contract("PQ metric is unsupported")),
    };
    if !value.is_finite() || value.abs() > f64::from(f32::MAX) {
        return Err(numeric("PQ estimate is not representable as f32"));
    }
    Ok(value as f32)
}

pub(crate) fn validate_codebooks(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    codebooks: &[f32],
) -> Result<()> {
    let expected = usize::try_from(codebook_elements_for(algorithm, spec)?)
        .map_err(|_| limit("codebook exceeds address space"))?;
    if codebooks.len() != expected || codebooks.iter().any(|value| !value.is_finite()) {
        return Err(contract("PQ codebook shape or value is invalid"));
    }
    Ok(())
}

fn nearest(codebooks: &[f32], subspace: usize, vector: &[f32]) -> Result<usize> {
    let mut best = None::<(f32, usize)>;
    for centroid in 0..CENTROID_COUNT as usize {
        let distance = squared_l2(vector, &codebooks[codebook_range(subspace, centroid)?])?;
        if best.is_none_or(|current| {
            distance
                .total_cmp(&current.0)
                .then(centroid.cmp(&current.1))
                .is_lt()
        }) {
            best = Some((distance, centroid));
        }
    }
    best.map(|value| value.1)
        .ok_or_else(|| contract("PQ codebook has no centroids"))
}

fn subvector(vector: &[f32], subspace: usize) -> Result<&[f32]> {
    let start = subspace
        .checked_mul(SUBVECTOR_DIMENSIONS as usize)
        .ok_or_else(|| limit("subvector offset overflows"))?;
    let end = start
        .checked_add(SUBVECTOR_DIMENSIONS as usize)
        .ok_or_else(|| limit("subvector end overflows"))?;
    vector
        .get(start..end)
        .ok_or_else(|| contract("subvector is truncated"))
}

fn codebook_range(subspace: usize, centroid: usize) -> Result<std::ops::Range<usize>> {
    let cluster = subspace
        .checked_mul(CENTROID_COUNT as usize)
        .and_then(|value| value.checked_add(centroid))
        .ok_or_else(|| limit("codebook cluster offset overflows"))?;
    let start = cluster
        .checked_mul(SUBVECTOR_DIMENSIONS as usize)
        .ok_or_else(|| limit("codebook offset overflows"))?;
    let end = start
        .checked_add(SUBVECTOR_DIMENSIONS as usize)
        .ok_or_else(|| limit("codebook end overflows"))?;
    Ok(start..end)
}

fn squared_l2(left: &[f32], right: &[f32]) -> Result<f32> {
    let value = left.iter().zip(right).try_fold(0.0_f64, |sum, pair| {
        let difference = f64::from(*pair.0) - f64::from(*pair.1);
        let next = sum + difference * difference;
        if next.is_finite() {
            Ok(next)
        } else {
            Err(numeric("PQ squared distance overflows"))
        }
    })?;
    if value > f64::from(f32::MAX) {
        return Err(numeric("PQ squared distance exceeds f32"));
    }
    Ok(value as f32)
}

fn dot(left: &[f32], right: &[f32]) -> Result<f32> {
    let value = left.iter().zip(right).try_fold(0.0_f64, |sum, pair| {
        let next = sum + f64::from(*pair.0) * f64::from(*pair.1);
        if next.is_finite() {
            Ok(next)
        } else {
            Err(numeric("PQ dot product overflows"))
        }
    })?;
    if value.abs() > f64::from(f32::MAX) {
        return Err(numeric("PQ dot product exceeds f32"));
    }
    Ok(value as f32)
}
