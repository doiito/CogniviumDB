use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::quantization::{
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerRegistry,
};
use cognivium_index_api::{
    VectorAlgorithm, VectorBuildSpec, VectorMetric, VectorMetricSpec, VectorNormalization,
    VectorPoint, exact_vector_distance,
};
use cognivium_types::{ProviderId, ResourceId, TenantId};
use cognivium_vector_rabitq_graph::QuantizedLayeredGraph;

use super::*;
use crate::codec::{self, QuantizerKind};
use crate::float16::{decode_bf16, decode_fp16};

fn spec(metric: VectorMetric, dimension: u32) -> VectorQuantizationSpec {
    VectorQuantizationSpec {
        dimension,
        metric,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 0x5eed,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
}

fn vectors() -> Vec<Vec<f32>> {
    vec![
        vec![1.0, -0.5, 0.25, 2.0],
        vec![-0.75, 1.5, 0.5, 0.125],
        vec![0.5, 0.25, -1.0, 0.75],
    ]
}

fn decode_record(
    kind: QuantizerKind,
    metric: VectorMetric,
    dimension: u32,
    artifact: &[u8],
    index: u64,
) -> Vec<f32> {
    let layout = codec::inspect(kind, spec(metric, dimension), artifact).unwrap();
    let record = codec::record(artifact, &layout, index).unwrap();
    match kind {
        QuantizerKind::Fp16 => record
            .as_chunks::<2>()
            .0
            .iter()
            .map(|value| decode_fp16(u16::from_le_bytes(*value)).unwrap())
            .collect(),
        QuantizerKind::Bf16 => record
            .as_chunks::<2>()
            .0
            .iter()
            .map(|value| decode_bf16(u16::from_le_bytes(*value)).unwrap())
            .collect(),
        QuantizerKind::Sq8 => artifact[layout.metadata]
            .as_chunks::<8>()
            .0
            .iter()
            .zip(record)
            .map(|(parameter, code)| {
                let minimum = f32::from_le_bytes(parameter[..4].try_into().unwrap());
                let scale = f32::from_le_bytes(parameter[4..].try_into().unwrap());
                (f64::from(minimum) + f64::from(scale) * f64::from(*code)) as f32
            })
            .collect(),
    }
}

#[test]
fn all_quantizers_match_the_decoded_fp32_oracle_for_four_metrics() {
    let quantizers: [(QuantizerKind, Box<dyn VectorQuantizer>); 3] = [
        (QuantizerKind::Fp16, Box::new(PortableFp16::new())),
        (QuantizerKind::Bf16, Box::new(PortableBf16::new())),
        (QuantizerKind::Sq8, Box::new(PortableSq8::new())),
    ];
    let query = [0.875, -0.25, 0.75, 1.25];
    for metric in [
        VectorMetric::L2,
        VectorMetric::L2Squared,
        VectorMetric::Cosine,
        VectorMetric::InnerProduct,
    ] {
        for (kind, quantizer) in &quantizers {
            let artifact = quantizer.build(spec(metric, 4), &vectors()).unwrap();
            let set = quantizer.open(spec(metric, 4), &artifact).unwrap();
            let prepared = set.prepare_query(&query, &mut budget(4)).unwrap();
            for index in 0..3 {
                let estimate = set
                    .estimate(&prepared, index, &mut budget(1))
                    .unwrap()
                    .estimate;
                let decoded = decode_record(*kind, metric, 4, &artifact, index);
                assert_eq!(
                    estimate.to_bits(),
                    (exact_vector_distance(VectorMetricSpec::canonical(metric), &query, &decoded,)
                        .unwrap() as f32)
                        .to_bits(),
                    "{kind:?} {metric:?} vector {index}"
                );
            }
            set.verify().unwrap();
        }
    }
}

#[test]
fn formats_are_deterministic_bounded_and_fail_closed() {
    for quantizer in [
        Box::new(PortableFp16::new()) as Box<dyn VectorQuantizer>,
        Box::new(PortableBf16::new()),
        Box::new(PortableSq8::new()),
    ] {
        let input = vectors();
        let shape = VectorQuantizationInput::from_vectors(&input).unwrap();
        let memory = quantizer
            .build_memory(spec(VectorMetric::L2, 4), shape)
            .unwrap();
        let left = quantizer.build(spec(VectorMetric::L2, 4), &input).unwrap();
        let right = quantizer.build(spec(VectorMetric::L2, 4), &input).unwrap();
        assert_eq!(left, right);
        assert!(left.capacity() as u64 <= memory.peak_bytes);
        assert_eq!(
            quantizer
                .inspect(spec(VectorMetric::L2, 4), &left)
                .unwrap()
                .vector_count,
            3
        );
        let open_memory = quantizer
            .open_memory(spec(VectorMetric::L2, 4), &left)
            .unwrap();
        let set = quantizer.open(spec(VectorMetric::L2, 4), &left).unwrap();
        assert!(set.resident_memory_bytes().unwrap() <= open_memory.retained_bytes);

        let mut corrupt = left.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0x80;
        assert_eq!(
            quantizer
                .open(spec(VectorMetric::L2, 4), &corrupt)
                .unwrap_err()
                .code,
            "VECTOR_QUANTIZED_ARTIFACT_CORRUPT"
        );
        assert!(
            quantizer
                .open(spec(VectorMetric::Cosine, 4), &left)
                .is_err()
        );
    }
}

#[test]
fn sq8_handles_constant_dimensions_and_empty_artifacts() {
    let quantizer = PortableSq8::new();
    let values = vec![vec![3.0, -2.0], vec![3.0, 4.0]];
    let artifact = quantizer.build(spec(VectorMetric::L2, 2), &values).unwrap();
    assert_eq!(
        decode_record(QuantizerKind::Sq8, VectorMetric::L2, 2, &artifact, 0)[0],
        3.0
    );
    assert_eq!(
        decode_record(QuantizerKind::Sq8, VectorMetric::L2, 2, &artifact, 1)[0],
        3.0
    );
    let empty = quantizer.build(spec(VectorMetric::L2, 2), &[]).unwrap();
    assert_eq!(
        quantizer
            .inspect(spec(VectorMetric::L2, 2), &empty)
            .unwrap()
            .vector_count,
        0
    );
    quantizer
        .open(spec(VectorMetric::L2, 2), &empty)
        .unwrap()
        .verify()
        .unwrap();
}

#[test]
fn numeric_and_budget_guards_reject_unsafe_inputs() {
    assert!(
        PortableFp16::new()
            .build(spec(VectorMetric::L2, 1), &[vec![65_520.0]])
            .is_err()
    );
    assert!(
        PortableBf16::new()
            .build(spec(VectorMetric::L2, 1), &[vec![f32::MAX]])
            .is_err()
    );
    assert!(
        PortableSq8::new()
            .build(spec(VectorMetric::Cosine, 2), &[vec![0.0, 0.0]])
            .is_err()
    );
    assert!(
        PortableSq8::new()
            .build(spec(VectorMetric::Poincare, 2), &[vec![0.1, 0.2]])
            .is_err()
    );

    let quantizer = PortableSq8::new();
    let artifact = quantizer
        .build(spec(VectorMetric::L2, 4), &vectors())
        .unwrap();
    let set = quantizer
        .open(spec(VectorMetric::L2, 4), &artifact)
        .unwrap();
    let prepared = set.prepare_query(&vectors()[0], &mut budget(1)).unwrap();
    let mut exhausted = budget(0);
    assert!(set.estimate(&prepared, 0, &mut exhausted).is_err());
    let foreign = PortableFp16::new()
        .build(spec(VectorMetric::L2, 4), &vectors())
        .and_then(|artifact| PortableFp16::new().open(spec(VectorMetric::L2, 4), &artifact))
        .unwrap();
    let foreign_query = foreign
        .prepare_query(&vectors()[0], &mut budget(1))
        .unwrap();
    assert!(set.estimate(&foreign_query, 0, &mut budget(1)).is_err());
}

#[test]
fn registry_and_quantized_graph_accept_each_portable_quantizer() {
    let registry = VectorQuantizerRegistry::default();
    registry.register(Arc::new(PortableFp16::new())).unwrap();
    registry.register(Arc::new(PortableBf16::new())).unwrap();
    registry.register(Arc::new(PortableSq8::new())).unwrap();
    assert!(registry.register(Arc::new(PortableSq8::new())).is_err());

    let points = (0..12)
        .map(|index| VectorPoint {
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse(format!("r-{index:02}")).unwrap(),
            vector: (0..64)
                .map(|dimension| (((index + 1) * (dimension + 3)) as f32 * 0.013).sin())
                .collect(),
        })
        .collect::<Vec<_>>();
    let graph_spec = VectorBuildSpec {
        dimension: 64,
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        max_neighbors: 8,
        max_layers: 4,
        build_seed: 9,
    };
    for id in [
        "builtin.vector.fp16",
        "builtin.vector.bf16",
        "builtin.vector.sq8",
    ] {
        let graph = QuantizedLayeredGraph::new(
            ProviderId::parse(format!("fixture.graph.{}", id.rsplit('.').next().unwrap())).unwrap(),
            registry.quantizer(&ProviderId::parse(id).unwrap()).unwrap(),
        );
        let artifact = graph.build(&graph_spec, &points).unwrap();
        let opened = graph.open(&graph_spec, &artifact).unwrap();
        let found = opened
            .search(
                &points[0].tenant,
                &points[0].vector,
                100,
                4,
                &mut budget(100),
            )
            .unwrap();
        assert!(found.contains(&points[0].resource_id), "{id}");
    }
}

#[test]
fn portable_artifact_golden_is_stable() {
    let input = vectors();
    let digests = [
        PortableFp16::new()
            .build(spec(VectorMetric::L2Squared, 4), &input)
            .unwrap(),
        PortableBf16::new()
            .build(spec(VectorMetric::L2Squared, 4), &input)
            .unwrap(),
        PortableSq8::new()
            .build(spec(VectorMetric::L2Squared, 4), &input)
            .unwrap(),
    ]
    .map(|artifact| blake3::hash(&artifact).to_hex().to_string());
    assert_eq!(
        digests,
        [
            "e118f1a240f2c9ddc84e1431133b5bb71be7bc75be5d3111f183360e58bb0efc",
            "912547f28bbb255981d36e9be550add086dd399f8f4c9813376bb32bcd750f8d",
            "5f3717d30a7a56dee49b66096948d15b83c60591b331b3b9a55f9dce5c2e9653",
        ]
    );
}
