use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::VectorQuantizerRegistry;
use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedVectorQuantizer, SegmentedVectorQuantizerRegistry,
};

use super::{
    SegmentedBinary, SegmentedOpq8D12B48, SegmentedPq8D12, register_builtins,
    register_whole_builtins,
};
use crate::config::{Algorithm, preprocess_vector_for};

#[derive(Debug, Clone)]
struct Vectors(Vec<Vec<f32>>);

impl ReplayableVectorSource for Vectors {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: self.0.len() as u64,
            vector_elements: self.0.iter().map(|vector| vector.len() as u64).sum(),
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

fn spec(metric: VectorMetric, dimension: u32) -> VectorQuantizationSpec {
    VectorQuantizationSpec {
        dimension,
        metric,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 0x0123_4567_89ab_cdef,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
}

fn vectors(dimension: usize, count: usize) -> Vec<Vec<f32>> {
    (0..count)
        .map(|row| {
            (0..dimension)
                .map(|column| {
                    let phase = row as f64 * 0.173 + column as f64 * 0.271;
                    (phase.sin() + 0.5 * (phase * 0.37).cos()) as f32
                })
                .collect()
        })
        .collect()
}

#[test]
fn pq_identity_shape_and_registry_are_stable() {
    let provider = SegmentedPq8D12::new();
    assert_eq!(
        provider.identity().provider_id.as_str(),
        "builtin.vector.segmented-pq8-d12"
    );
    assert_eq!(
        provider
            .fixed_width_code_bytes_bound(spec(VectorMetric::L2, 768))
            .unwrap(),
        64
    );
    assert_eq!(
        provider
            .fixed_width_code_bytes_bound(spec(VectorMetric::L2, 13))
            .unwrap(),
        2
    );
    assert!(provider.validate(spec(VectorMetric::Poincare, 12)).is_err());

    let registry = SegmentedVectorQuantizerRegistry::default();
    register_builtins(&registry).unwrap();
    assert_eq!(
        register_builtins(&registry).unwrap_err().code,
        "DUPLICATE_SEGMENTED_VECTOR_QUANTIZER"
    );
}

#[test]
fn training_is_deterministic_seed_bound_and_has_a_portable_golden() {
    let provider = SegmentedPq8D12::new();
    let spec = spec(VectorMetric::L2Squared, 12);
    let input = vectors(12, 17);
    let artifact_a = provider
        .train_model(spec, &mut Vectors(input.clone()))
        .unwrap();
    let artifact_b = provider
        .train_model(spec, &mut Vectors(input.clone()))
        .unwrap();
    assert_eq!(artifact_a, artifact_b);
    assert_eq!(
        provider
            .inspect_model(spec, &artifact_a)
            .unwrap()
            .training_vector_count,
        17
    );
    let digest = blake3::hash(&artifact_a).to_hex().to_string();
    assert_eq!(
        digest,
        "95176188f228f37e2dca9df57ae5303c1d8256cd74e40a0c87a8c03bbba6e0ea"
    );

    let different_seed = VectorQuantizationSpec {
        build_seed: spec.build_seed + 1,
        ..spec
    };
    let artifact_c = provider
        .train_model(different_seed, &mut Vectors(input))
        .unwrap();
    assert_ne!(artifact_a, artifact_c);
}

#[test]
fn block_opq_is_deterministic_orthogonal_and_matches_its_adc_oracle() {
    let provider = SegmentedOpq8D12B48::new();
    let spec = spec(VectorMetric::L2Squared, 25);
    let input = vectors(25, 40);
    let artifact_a = provider
        .train_model(spec, &mut Vectors(input.clone()))
        .unwrap();
    let artifact_b = provider
        .train_model(spec, &mut Vectors(input.clone()))
        .unwrap();
    assert_eq!(artifact_a, artifact_b);
    let train_memory = provider
        .train_memory(spec, Vectors(input.clone()).shape())
        .unwrap();
    assert!(train_memory.peak_bytes >= artifact_a.len() as u64);
    assert!(train_memory.retained_bytes >= artifact_a.len() as u64);
    let open_memory = provider.open_model_memory(spec, &artifact_a).unwrap();
    assert_eq!(provider.fixed_width_code_bytes_bound(spec).unwrap(), 4);

    let layout = crate::format::inspect_model(spec, Algorithm::Opq8, &artifact_a).unwrap();
    assert_eq!(layout.shape.padded_dimension, 48);
    let rotation = crate::format::decode_f32_section(&artifact_a, layout.rotation).unwrap();
    crate::opq::verify_rotation(48, &rotation).unwrap();
    let codebooks = crate::format::decode_f32_section(&artifact_a, layout.codebooks).unwrap();
    let model = provider.open_model(spec, &artifact_a).unwrap();
    assert!(open_memory.peak_bytes >= model.resident_memory_bytes().unwrap());
    let fixed = model.fixed_width_codes().unwrap();
    let mut code = vec![0_u8; 4];
    fixed.encode_code(&input[17], &mut code).unwrap();
    let prepared_query = model.prepare_query(&input[5], &mut budget(0)).unwrap();
    let estimate = fixed
        .estimate_code(&prepared_query, &code, &mut budget(1))
        .unwrap();

    let query = preprocess_vector_for(Algorithm::Opq8, spec, &input[5]).unwrap();
    let query = crate::opq::transform(48, &rotation, &query).unwrap();
    let mut reconstructed = vec![0.0_f32; 48];
    for (subspace, centroid) in code.iter().copied().enumerate() {
        let source = (subspace * 256 + centroid as usize) * 12;
        reconstructed[subspace * 12..subspace * 12 + 12]
            .copy_from_slice(&codebooks[source..source + 12]);
    }
    let oracle = reconstructed_distance(VectorMetric::L2Squared, &query, &reconstructed);
    assert_eq!(estimate.estimate.to_bits(), oracle.to_bits());

    let page_artifact = model.encode_page(&input).unwrap();
    let page = model.open_page(&page_artifact).unwrap();
    assert_eq!(
        page.estimate(&prepared_query, 17, &mut budget(1)).unwrap(),
        estimate
    );

    let pq = SegmentedPq8D12::new();
    let pq_artifact = pq.train_model(spec, &mut Vectors(input)).unwrap();
    let pq_model = pq.open_model(spec, &pq_artifact).unwrap();
    let pq_query = pq_model
        .prepare_query(&vectors(25, 6)[5], &mut budget(0))
        .unwrap();
    assert!(
        fixed
            .estimate_code(&pq_query, &code, &mut budget(1))
            .is_err()
    );
}

#[test]
fn binary_sign_scale_is_deterministic_and_matches_explicit_reconstruction() {
    for metric in [
        VectorMetric::L2,
        VectorMetric::L2Squared,
        VectorMetric::Cosine,
        VectorMetric::InnerProduct,
    ] {
        let provider = SegmentedBinary::new();
        let spec = spec(metric, 13);
        let input = vectors(13, 37);
        let artifact_a = provider
            .train_model(spec, &mut Vectors(input.clone()))
            .unwrap();
        let artifact_b = provider
            .train_model(spec, &mut Vectors(input.clone()))
            .unwrap();
        assert_eq!(artifact_a, artifact_b);
        let train_memory = provider
            .train_memory(spec, Vectors(input.clone()).shape())
            .unwrap();
        assert!(train_memory.peak_bytes >= artifact_a.len() as u64);
        assert!(train_memory.retained_bytes >= artifact_a.len() as u64);
        let open_memory = provider.open_model_memory(spec, &artifact_a).unwrap();
        assert_eq!(provider.fixed_width_code_bytes_bound(spec).unwrap(), 6);
        let layout = crate::binary_format::inspect_model(spec, &artifact_a).unwrap();
        assert_eq!(layout.shape.padded_dimension, 16);
        let center = crate::binary_format::decode_center(&artifact_a, layout.center).unwrap();
        let model = provider.open_model(spec, &artifact_a).unwrap();
        assert!(open_memory.peak_bytes >= model.resident_memory_bytes().unwrap());
        let fixed = model.fixed_width_codes().unwrap();
        let mut code = vec![0_u8; 6];
        fixed.encode_code(&input[19], &mut code).unwrap();
        crate::binary::validate_code(spec, &code).unwrap();
        let prepared = model.prepare_query(&input[7], &mut budget(0)).unwrap();
        let estimate = fixed
            .estimate_code(&prepared, &code, &mut budget(1))
            .unwrap();

        let query = crate::binary::preprocess(spec, &input[7]).unwrap();
        let query_dot_center = query
            .iter()
            .zip(&center)
            .map(|(left, right)| f64::from(*left) * f64::from(*right))
            .sum::<f64>();
        let mut raw_rotated = query.clone();
        crate::binary::rotate_in_place(spec.build_seed, &mut raw_rotated).unwrap();
        let mut center_rotated = center.clone();
        crate::binary::rotate_in_place(spec.build_seed, &mut center_rotated).unwrap();
        let scale = f64::from(f32::from_bits(u32::from_le_bytes(
            code[..4].try_into().unwrap(),
        )));
        let oracle = match metric {
            VectorMetric::L2 | VectorMetric::L2Squared => {
                let squared = raw_rotated
                    .iter()
                    .zip(&center_rotated)
                    .enumerate()
                    .map(|(dimension, (query, center))| {
                        let sign = binary_sign(&code, dimension);
                        let difference = f64::from(*query) - f64::from(*center) - sign * scale;
                        difference * difference
                    })
                    .sum::<f64>();
                if metric == VectorMetric::L2 {
                    squared.sqrt()
                } else {
                    squared
                }
            }
            VectorMetric::Cosine | VectorMetric::InnerProduct => {
                let residual = raw_rotated
                    .iter()
                    .enumerate()
                    .map(|(dimension, value)| {
                        binary_sign(&code, dimension) * scale * f64::from(*value)
                    })
                    .sum::<f64>();
                let dot = query_dot_center + residual;
                if metric == VectorMetric::Cosine {
                    (1.0 - dot).max(0.0)
                } else {
                    -dot
                }
            }
            _ => unreachable!(),
        } as f32;
        assert_eq!(estimate.estimate.to_bits(), oracle.to_bits());

        let page_artifact = model.encode_page(&input).unwrap();
        let page = model.open_page(&page_artifact).unwrap();
        assert_eq!(
            page.estimate(&prepared, 19, &mut budget(1)).unwrap(),
            estimate
        );
        let mut damaged = page_artifact;
        *damaged.last_mut().unwrap() ^= 0x80;
        assert!(model.open_page(&damaged).is_err());
    }
}

#[test]
fn binary_empty_memory_golden_and_canonical_zero_code_are_stable() {
    let provider = SegmentedBinary::new();
    let spec = spec(VectorMetric::L2, 3);
    let artifact = provider
        .train_model(spec, &mut Vectors(Vec::new()))
        .unwrap();
    assert_eq!(
        blake3::hash(&artifact).to_hex().to_string(),
        "cb383a4e89c7b0b99e423db469321e1415d5efcc59b5f3790fc873379005aa4d"
    );
    let open = provider.open_model_memory(spec, &artifact).unwrap();
    let model = provider.open_model(spec, &artifact).unwrap();
    assert!(open.peak_bytes >= model.resident_memory_bytes().unwrap());
    let fixed = model.fixed_width_codes().unwrap();
    let mut code = vec![0xff_u8; fixed.code_shape().unwrap().code_bytes_per_vector as usize];
    fixed.encode_code(&[0.0, 0.0, 0.0], &mut code).unwrap();
    assert_eq!(code, vec![0_u8; 5]);

    let mut noncanonical = code;
    noncanonical[4] = 1;
    assert!(crate::binary::validate_code(spec, &noncanonical).is_err());
    for offset in [0, 16, 80, 112, 156, artifact.len() - 1] {
        let mut damaged = artifact.clone();
        damaged[offset] ^= 1;
        assert!(provider.open_model(spec, &damaged).is_err());
    }
}

#[test]
fn fixed_codes_pages_and_adc_match_the_reconstruction_oracle() {
    for metric in [
        VectorMetric::L2,
        VectorMetric::L2Squared,
        VectorMetric::Cosine,
        VectorMetric::InnerProduct,
    ] {
        let provider = SegmentedPq8D12::new();
        let spec = spec(metric, 13);
        let input = vectors(13, 32);
        let artifact = provider
            .train_model(spec, &mut Vectors(input.clone()))
            .unwrap();
        let model = provider.open_model(spec, &artifact).unwrap();
        let fixed = model.fixed_width_codes().unwrap();
        let mut code = vec![0_u8; fixed.code_shape().unwrap().code_bytes_per_vector as usize];
        fixed.encode_code(&input[9], &mut code).unwrap();
        let query_vector = &input[3];
        let prepared_query = model.prepare_query(query_vector, &mut budget(0)).unwrap();
        let estimated = fixed
            .estimate_code(&prepared_query, &code, &mut budget(1))
            .unwrap();
        assert_eq!(estimated.estimated_absolute_error, None);
        assert_eq!(estimated.proven_lower_bound, None);

        let layout = crate::format::inspect_model(spec, Algorithm::Pq8, &artifact).unwrap();
        let codebooks = crate::format::decode_f32_section(&artifact, layout.codebooks).unwrap();
        let query = preprocess_vector_for(Algorithm::Pq8, spec, query_vector).unwrap();
        let mut reconstructed = vec![0.0_f32; layout.shape.padded_dimension as usize];
        for (subspace, centroid) in code.iter().copied().enumerate() {
            let codebook_start = (subspace * 256 + centroid as usize) * 12;
            reconstructed[subspace * 12..subspace * 12 + 12]
                .copy_from_slice(&codebooks[codebook_start..codebook_start + 12]);
        }
        let oracle = reconstructed_distance(metric, &query, &reconstructed);
        assert_eq!(estimated.estimate.to_bits(), oracle.to_bits());

        let page_artifact = model.encode_page(&input).unwrap();
        let page = model.open_page(&page_artifact).unwrap();
        assert_eq!(
            page.estimate(&prepared_query, 9, &mut budget(1)).unwrap(),
            estimated
        );
        assert_eq!(
            fixed
                .estimate_code(&prepared_query, &code, &mut budget(0))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
    }
}

#[test]
fn empty_model_memory_and_corruption_fail_closed() {
    let provider = SegmentedPq8D12::new();
    let spec = spec(VectorMetric::L2, 25);
    let input = Vectors(Vec::new());
    let estimate = provider.train_memory(spec, input.shape()).unwrap();
    let artifact = provider.train_model(spec, &mut input.clone()).unwrap();
    assert!(estimate.peak_bytes >= artifact.len() as u64);
    assert!(estimate.retained_bytes >= artifact.len() as u64);
    let open = provider.open_model_memory(spec, &artifact).unwrap();
    let model = provider.open_model(spec, &artifact).unwrap();
    assert!(open.peak_bytes >= model.resident_memory_bytes().unwrap());

    for offset in [0, 16, 136, 168, 200, 255, artifact.len() - 1] {
        let mut damaged = artifact.clone();
        damaged[offset] ^= 1;
        assert!(
            provider.open_model(spec, &damaged).is_err(),
            "offset {offset}"
        );
    }
    assert!(
        provider
            .open_model(spec, &artifact[..artifact.len() - 1])
            .is_err()
    );
    let mut trailing = artifact.clone();
    trailing.push(0);
    assert!(provider.open_model(spec, &trailing).is_err());
    let wrong_spec = VectorQuantizationSpec {
        build_seed: spec.build_seed ^ 1,
        ..spec
    };
    assert!(provider.open_model(wrong_spec, &artifact).is_err());
}

#[test]
fn source_and_vector_contracts_fail_closed() {
    let provider = SegmentedPq8D12::new();
    let l2 = spec(VectorMetric::L2, 3);
    let wrong_shape = VectorQuantizationInput {
        vector_count: 2,
        vector_elements: 5,
    };
    assert!(provider.train_memory(l2, wrong_shape).is_err());
    assert!(
        provider
            .train_model(l2, &mut Vectors(vec![vec![1.0, 2.0]]))
            .is_err()
    );
    assert!(
        provider
            .train_model(l2, &mut Vectors(vec![vec![1.0, f32::NAN, 2.0]]))
            .is_err()
    );

    let cosine = spec(VectorMetric::Cosine, 3);
    assert!(
        provider
            .train_model(cosine, &mut Vectors(vec![vec![0.0; 3]]))
            .is_err()
    );
}

#[test]
fn whole_adapters_build_open_and_estimate_for_all_product_providers() {
    let registry = VectorQuantizerRegistry::default();
    register_whole_builtins(&registry).unwrap();
    assert_eq!(
        register_whole_builtins(&registry).unwrap_err().code,
        "DUPLICATE_VECTOR_QUANTIZER"
    );
    let input = vectors(64, 40);
    for provider_id in [
        "builtin.vector.pq8-d12",
        "builtin.vector.opq8-d12-b48",
        "builtin.vector.binary",
    ] {
        let provider = registry
            .quantizer(&cognivium_types::ProviderId::parse(provider_id).unwrap())
            .unwrap();
        let spec = spec(VectorMetric::L2Squared, 64);
        let input_shape = VectorQuantizationInput::from_vectors(&input).unwrap();
        let build_memory = provider.build_memory(spec, input_shape).unwrap();
        let artifact = provider.build(spec, &input).unwrap();
        assert!(artifact.len() as u64 <= build_memory.retained_bytes);
        let open_memory = provider.open_memory(spec, &artifact).unwrap();
        let opened = provider.open(spec, &artifact).unwrap();
        assert!(opened.resident_memory_bytes().unwrap() <= open_memory.retained_bytes);
        assert!(opened.resident_memory_bytes().unwrap() <= build_memory.retained_bytes);
        let prepared = opened.prepare_query(&input[3], &mut budget(0)).unwrap();
        let estimate = opened.estimate(&prepared, 9, &mut budget(1)).unwrap();
        assert!(estimate.estimate.is_finite());
        opened.verify().unwrap();
    }
}

fn reconstructed_distance(metric: VectorMetric, query: &[f32], reconstructed: &[f32]) -> f32 {
    let value = match metric {
        VectorMetric::L2 | VectorMetric::L2Squared => {
            let squared = query
                .iter()
                .zip(reconstructed)
                .map(|(left, right)| {
                    let difference = f64::from(*left) - f64::from(*right);
                    difference * difference
                })
                .sum::<f64>();
            if metric == VectorMetric::L2 {
                squared.sqrt()
            } else {
                squared
            }
        }
        VectorMetric::Cosine => {
            1.0 - query
                .iter()
                .zip(reconstructed)
                .map(|(left, right)| f64::from(*left) * f64::from(*right))
                .sum::<f64>()
        }
        VectorMetric::InnerProduct => -query
            .iter()
            .zip(reconstructed)
            .map(|(left, right)| f64::from(*left) * f64::from(*right))
            .sum::<f64>(),
        _ => unreachable!(),
    };
    value.max(if metric == VectorMetric::Cosine {
        0.0
    } else {
        f64::NEG_INFINITY
    }) as f32
}

fn binary_sign(code: &[u8], dimension: usize) -> f64 {
    if code[4 + dimension / 8] & (1 << (dimension % 8)) == 0 {
        -1.0
    } else {
        1.0
    }
}
