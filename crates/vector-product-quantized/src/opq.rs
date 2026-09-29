use cognivium_common::Result;
use cognivium_index_api::quantization::VectorQuantizationSpec;

use crate::config::{
    Algorithm, CENTROID_COUNT, OPQ_BLOCK_DIMENSIONS, OPQ_ITERATIONS, SUBVECTOR_DIMENSIONS,
    contract, limit, numeric, padded_dimension_for,
};
use crate::sampling::Sample;
use crate::{config, kmeans};

const JACOBI_SWEEPS: usize = 24;
const ORTHOGONAL_TOLERANCE: f64 = 2.0e-4;

pub(crate) fn train(
    spec: VectorQuantizationSpec,
    samples: &[Sample],
) -> Result<(Vec<f32>, Vec<f32>)> {
    let padded = padded_dimension_for(Algorithm::Opq8, spec.dimension)? as usize;
    let mut rotation = identity_rotation(padded)?;
    if samples.is_empty() {
        return Ok((rotation, kmeans::train(Algorithm::Opq8, spec, samples)?));
    }
    for _ in 0..OPQ_ITERATIONS {
        let transformed = transform_samples(padded, &rotation, samples)?;
        let codebooks = kmeans::train(Algorithm::Opq8, spec, &transformed)?;
        let reconstructed = reconstruct(spec, &codebooks, &transformed)?;
        rotation = fit_block_rotation(padded, samples, &reconstructed)?;
    }
    let transformed = transform_samples(padded, &rotation, samples)?;
    let codebooks = kmeans::train(Algorithm::Opq8, spec, &transformed)?;
    verify_rotation(padded, &rotation)?;
    Ok((rotation, codebooks))
}

pub(crate) fn transform(padded: usize, rotation: &[f32], vector: &[f32]) -> Result<Vec<f32>> {
    validate_rotation_shape(padded, rotation)?;
    if vector.len() != padded || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract("OPQ transform vector shape or value is invalid"));
    }
    let block = OPQ_BLOCK_DIMENSIONS as usize;
    let mut output = Vec::new();
    output
        .try_reserve_exact(padded)
        .map_err(|_| limit("OPQ transform output allocation failed"))?;
    output.resize(padded, 0.0);
    for block_ordinal in 0..padded / block {
        let vector_base = block_ordinal * block;
        let matrix_base = block_ordinal * block * block;
        for row in 0..block {
            let mut sum = 0.0_f64;
            for column in 0..block {
                sum += f64::from(rotation[matrix_base + row * block + column])
                    * f64::from(vector[vector_base + column]);
            }
            if !sum.is_finite() || sum.abs() > f64::from(f32::MAX) {
                return Err(numeric("OPQ transform result is not representable as f32"));
            }
            output[vector_base + row] = sum as f32;
        }
    }
    Ok(output)
}

pub(crate) fn rotation_elements(spec: VectorQuantizationSpec) -> Result<u64> {
    u64::from(padded_dimension_for(Algorithm::Opq8, spec.dimension)?)
        .checked_mul(u64::from(OPQ_BLOCK_DIMENSIONS))
        .ok_or_else(|| limit("OPQ rotation shape overflows"))
}

pub(crate) fn verify_rotation(padded: usize, rotation: &[f32]) -> Result<()> {
    validate_rotation_shape(padded, rotation)?;
    let block = OPQ_BLOCK_DIMENSIONS as usize;
    for block_ordinal in 0..padded / block {
        let base = block_ordinal * block * block;
        for left in 0..block {
            for right in left..block {
                let mut dot = 0.0_f64;
                for column in 0..block {
                    dot += f64::from(rotation[base + left * block + column])
                        * f64::from(rotation[base + right * block + column]);
                }
                let expected = if left == right { 1.0 } else { 0.0 };
                if !dot.is_finite() || (dot - expected).abs() > ORTHOGONAL_TOLERANCE {
                    return Err(numeric("OPQ matrix is not orthogonal within tolerance"));
                }
            }
        }
    }
    Ok(())
}

fn identity_rotation(padded: usize) -> Result<Vec<f32>> {
    if !padded.is_multiple_of(OPQ_BLOCK_DIMENSIONS as usize) {
        return Err(contract("OPQ padded dimension is not block aligned"));
    }
    let block = OPQ_BLOCK_DIMENSIONS as usize;
    let elements = padded
        .checked_mul(block)
        .ok_or_else(|| limit("OPQ identity shape overflows"))?;
    let mut rotation = Vec::new();
    rotation
        .try_reserve_exact(elements)
        .map_err(|_| limit("OPQ identity allocation failed"))?;
    rotation.resize(elements, 0.0);
    for block_ordinal in 0..padded / block {
        let base = block_ordinal * block * block;
        for diagonal in 0..block {
            rotation[base + diagonal * block + diagonal] = 1.0;
        }
    }
    Ok(rotation)
}

fn transform_samples(padded: usize, rotation: &[f32], samples: &[Sample]) -> Result<Vec<Sample>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(samples.len())
        .map_err(|_| limit("OPQ transformed sample allocation failed"))?;
    for sample in samples {
        output.push(Sample {
            priority: sample.priority,
            ordinal: sample.ordinal,
            vector: transform(padded, rotation, &sample.vector)?,
        });
    }
    Ok(output)
}

fn reconstruct(
    spec: VectorQuantizationSpec,
    codebooks: &[f32],
    samples: &[Sample],
) -> Result<Vec<Vec<f32>>> {
    let padded = padded_dimension_for(Algorithm::Opq8, spec.dimension)? as usize;
    let code_bytes = padded / SUBVECTOR_DIMENSIONS as usize;
    let mut output = Vec::new();
    output
        .try_reserve_exact(samples.len())
        .map_err(|_| limit("OPQ reconstruction allocation failed"))?;
    let mut code = vec![0_u8; code_bytes];
    for sample in samples {
        kmeans::encode(Algorithm::Opq8, spec, codebooks, &sample.vector, &mut code)?;
        let mut reconstructed = vec![0.0_f32; padded];
        for (subspace, centroid) in code.iter().copied().enumerate() {
            let source = (subspace * CENTROID_COUNT as usize + centroid as usize)
                * SUBVECTOR_DIMENSIONS as usize;
            let destination = subspace * SUBVECTOR_DIMENSIONS as usize;
            reconstructed[destination..destination + SUBVECTOR_DIMENSIONS as usize]
                .copy_from_slice(&codebooks[source..source + SUBVECTOR_DIMENSIONS as usize]);
        }
        output.push(reconstructed);
    }
    Ok(output)
}

fn fit_block_rotation(padded: usize, source: &[Sample], target: &[Vec<f32>]) -> Result<Vec<f32>> {
    if source.len() != target.len() {
        return Err(contract("OPQ Procrustes source and target counts differ"));
    }
    let block = OPQ_BLOCK_DIMENSIONS as usize;
    let mut output = Vec::new();
    output
        .try_reserve_exact(
            padded
                .checked_mul(block)
                .ok_or_else(|| limit("OPQ fitted rotation shape overflows"))?,
        )
        .map_err(|_| limit("OPQ fitted rotation allocation failed"))?;
    for block_ordinal in 0..padded / block {
        let offset = block_ordinal * block;
        let mut cross = vec![0.0_f64; block * block];
        for (sample, reconstructed) in source.iter().zip(target) {
            for row in 0..block {
                let target_value = f64::from(reconstructed[offset + row]);
                for column in 0..block {
                    cross[row * block + column] +=
                        target_value * f64::from(sample.vector[offset + column]);
                    if !cross[row * block + column].is_finite() {
                        return Err(numeric("OPQ cross covariance overflows"));
                    }
                }
            }
        }
        output.extend(orthogonal_factor(&cross, block)?);
    }
    verify_rotation(padded, &output)?;
    Ok(output)
}

fn orthogonal_factor(matrix: &[f64], dimension: usize) -> Result<Vec<f32>> {
    if matrix.len() != dimension * dimension {
        return Err(contract("OPQ Procrustes matrix shape is invalid"));
    }
    if matrix.iter().all(|value| *value == 0.0) {
        return identity_matrix(dimension);
    }
    let mut gram = vec![0.0_f64; dimension * dimension];
    for row in 0..dimension {
        for column in row..dimension {
            let mut sum = 0.0_f64;
            for inner in 0..dimension {
                sum += matrix[inner * dimension + row] * matrix[inner * dimension + column];
            }
            gram[row * dimension + column] = sum;
            gram[column * dimension + row] = sum;
        }
    }
    let (eigenvalues, right) = symmetric_eigen(gram, dimension)?;
    let maximum = eigenvalues
        .iter()
        .copied()
        .fold(0.0_f64, |current, value| current.max(value.max(0.0)));
    if maximum == 0.0 || !maximum.is_finite() {
        return identity_matrix(dimension);
    }
    let singular_floor = maximum.sqrt() * 1.0e-10;
    let mut left = vec![0.0_f64; dimension * dimension];
    for (completed, column) in (0..dimension).enumerate() {
        let singular = eigenvalues[column].max(0.0).sqrt();
        let mut candidate = vec![0.0_f64; dimension];
        if singular > singular_floor {
            for row in 0..dimension {
                for inner in 0..dimension {
                    candidate[row] += matrix[row * dimension + inner]
                        * right[inner * dimension + column]
                        / singular;
                }
            }
        }
        if !orthonormalize(&mut candidate, &left, completed, dimension)? {
            let mut found = false;
            for basis in 0..dimension {
                candidate.fill(0.0);
                candidate[(column + basis) % dimension] = 1.0;
                if orthonormalize(&mut candidate, &left, completed, dimension)? {
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(numeric("OPQ could not complete an orthogonal basis"));
            }
        }
        for row in 0..dimension {
            left[row * dimension + completed] = candidate[row];
        }
    }
    let mut rotation = vec![0.0_f32; dimension * dimension];
    for row in 0..dimension {
        for column in 0..dimension {
            let mut sum = 0.0_f64;
            for inner in 0..dimension {
                sum += left[row * dimension + inner] * right[column * dimension + inner];
            }
            if !sum.is_finite() || sum.abs() > f64::from(f32::MAX) {
                return Err(numeric("OPQ rotation value is not representable as f32"));
            }
            rotation[row * dimension + column] = sum as f32;
        }
    }
    Ok(rotation)
}

fn symmetric_eigen(mut matrix: Vec<f64>, dimension: usize) -> Result<(Vec<f64>, Vec<f64>)> {
    let mut vectors = vec![0.0_f64; dimension * dimension];
    for diagonal in 0..dimension {
        vectors[diagonal * dimension + diagonal] = 1.0;
    }
    for _ in 0..JACOBI_SWEEPS {
        for left in 0..dimension {
            for right in left + 1..dimension {
                let off = matrix[left * dimension + right];
                let scale = matrix[left * dimension + left]
                    .abs()
                    .max(matrix[right * dimension + right].abs())
                    .max(1.0);
                if off.abs() <= scale * 1.0e-15 {
                    continue;
                }
                let tau = (matrix[right * dimension + right] - matrix[left * dimension + left])
                    / (2.0 * off);
                let sign = if tau < 0.0 { -1.0 } else { 1.0 };
                let tangent = sign / (tau.abs() + (1.0 + tau * tau).sqrt());
                let cosine = 1.0 / (1.0 + tangent * tangent).sqrt();
                let sine = tangent * cosine;
                rotate_symmetric(&mut matrix, dimension, left, right, cosine, sine);
                for row in 0..dimension {
                    let first = vectors[row * dimension + left];
                    let second = vectors[row * dimension + right];
                    vectors[row * dimension + left] = cosine * first - sine * second;
                    vectors[row * dimension + right] = sine * first + cosine * second;
                }
            }
        }
    }
    if matrix.iter().any(|value| !value.is_finite())
        || vectors.iter().any(|value| !value.is_finite())
    {
        return Err(numeric(
            "OPQ eigendecomposition produced a non-finite value",
        ));
    }
    let mut order = (0..dimension).collect::<Vec<_>>();
    order.sort_by(|left, right| {
        matrix[*right * dimension + *right]
            .total_cmp(&matrix[*left * dimension + *left])
            .then(left.cmp(right))
    });
    let eigenvalues = order
        .iter()
        .map(|index| matrix[*index * dimension + *index])
        .collect::<Vec<_>>();
    let mut ordered = vec![0.0_f64; dimension * dimension];
    for (new_column, old_column) in order.into_iter().enumerate() {
        for row in 0..dimension {
            ordered[row * dimension + new_column] = vectors[row * dimension + old_column];
        }
    }
    Ok((eigenvalues, ordered))
}

fn rotate_symmetric(
    matrix: &mut [f64],
    dimension: usize,
    left: usize,
    right: usize,
    cosine: f64,
    sine: f64,
) {
    let left_left = matrix[left * dimension + left];
    let right_right = matrix[right * dimension + right];
    let left_right = matrix[left * dimension + right];
    matrix[left * dimension + left] =
        cosine * cosine * left_left - 2.0 * sine * cosine * left_right + sine * sine * right_right;
    matrix[right * dimension + right] =
        sine * sine * left_left + 2.0 * sine * cosine * left_right + cosine * cosine * right_right;
    matrix[left * dimension + right] = 0.0;
    matrix[right * dimension + left] = 0.0;
    for index in 0..dimension {
        if index == left || index == right {
            continue;
        }
        let index_left = matrix[index * dimension + left];
        let index_right = matrix[index * dimension + right];
        let next_left = cosine * index_left - sine * index_right;
        let next_right = sine * index_left + cosine * index_right;
        matrix[index * dimension + left] = next_left;
        matrix[left * dimension + index] = next_left;
        matrix[index * dimension + right] = next_right;
        matrix[right * dimension + index] = next_right;
    }
}

fn orthonormalize(
    candidate: &mut [f64],
    basis: &[f64],
    completed: usize,
    dimension: usize,
) -> Result<bool> {
    for prior in 0..completed {
        let dot = (0..dimension)
            .map(|row| candidate[row] * basis[row * dimension + prior])
            .sum::<f64>();
        for row in 0..dimension {
            candidate[row] -= dot * basis[row * dimension + prior];
        }
    }
    let norm = candidate
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt();
    if !norm.is_finite() {
        return Err(numeric("OPQ orthogonal basis norm is not finite"));
    }
    if norm <= 1.0e-9 {
        return Ok(false);
    }
    for value in candidate {
        *value /= norm;
    }
    Ok(true)
}

fn identity_matrix(dimension: usize) -> Result<Vec<f32>> {
    let elements = dimension
        .checked_mul(dimension)
        .ok_or_else(|| limit("OPQ identity matrix shape overflows"))?;
    let mut output = vec![0.0_f32; elements];
    for diagonal in 0..dimension {
        output[diagonal * dimension + diagonal] = 1.0;
    }
    Ok(output)
}

fn validate_rotation_shape(padded: usize, rotation: &[f32]) -> Result<()> {
    let expected = padded
        .checked_mul(OPQ_BLOCK_DIMENSIONS as usize)
        .ok_or_else(|| limit("OPQ rotation shape overflows"))?;
    if !padded.is_multiple_of(OPQ_BLOCK_DIMENSIONS as usize)
        || rotation.len() != expected
        || rotation.iter().any(|value| !value.is_finite())
    {
        return Err(contract("OPQ rotation shape or value is invalid"));
    }
    Ok(())
}

pub(crate) fn expected_rotation_elements(spec: VectorQuantizationSpec) -> Result<usize> {
    usize::try_from(rotation_elements(spec)?)
        .map_err(|_| config::limit("OPQ rotation exceeds address space"))
}
