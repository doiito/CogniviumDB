use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::quantization::{
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerIdentity,
};
use cognivium_index_api::{FormatVersion, VectorMetric, VectorMetricSpec, exact_vector_distance};
use cognivium_types::ProviderId;
use cognivium_vector_segmented_exact::SegmentedExactFp32;

use crate::SegmentedWholeVectorQuantizer;

fn adapter() -> SegmentedWholeVectorQuantizer {
    SegmentedWholeVectorQuantizer::new(
        VectorQuantizerIdentity {
            provider_id: ProviderId::parse("fixture.vector.whole-exact").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            implementation: "fixture-whole-exact-v1".into(),
        },
        Arc::new(SegmentedExactFp32::new()),
    )
    .unwrap()
}

fn spec() -> VectorQuantizationSpec {
    VectorQuantizationSpec {
        dimension: 4,
        metric: VectorMetric::L2Squared,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 19,
    }
}

fn vectors() -> Vec<Vec<f32>> {
    vec![
        vec![1.0, 2.0, 3.0, 4.0],
        vec![4.0, 1.0, -2.0, 0.5],
        vec![0.25, 0.5, 0.75, 1.0],
    ]
}

#[test]
fn whole_adapter_round_trips_and_matches_exact_segmented_codes() {
    let adapter = adapter();
    let vectors = vectors();
    let input = VectorQuantizationInput::from_vectors(&vectors).unwrap();
    let build_memory = adapter.build_memory(spec(), input).unwrap();
    let artifact = adapter.build(spec(), &vectors).unwrap();
    assert!(artifact.len() as u64 <= build_memory.retained_bytes);
    let shape = adapter.inspect(spec(), &artifact).unwrap();
    assert_eq!(shape.vector_count, 3);
    assert_eq!(shape.code_bytes_per_vector, 16);
    let open_memory = adapter.open_memory(spec(), &artifact).unwrap();
    let opened = adapter.open(spec(), &artifact).unwrap();
    assert!(opened.resident_memory_bytes().unwrap() <= open_memory.retained_bytes);
    assert!(opened.resident_memory_bytes().unwrap() <= build_memory.retained_bytes);
    assert_eq!(
        blake3::hash(&artifact).to_hex().to_string(),
        "bdefbc230982c18f3cec26da93edefc1b2135d47fb79874d1f5e7089a25e2d4b"
    );
    let query = vec![1.0, 1.5, 2.0, 2.5];
    let prepared = opened
        .prepare_query(
            &query,
            &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap();
    assert!(prepared.state().is_empty());
    for (index, vector) in vectors.iter().enumerate() {
        let estimate = opened
            .estimate(
                &prepared,
                index as u64,
                &mut ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(5))),
            )
            .unwrap();
        let exact = exact_vector_distance(
            VectorMetricSpec::canonical(VectorMetric::L2Squared),
            &query,
            vector,
        )
        .unwrap() as f32;
        assert_eq!(estimate.estimate.to_bits(), exact.to_bits());
    }
    opened.verify().unwrap();
}

#[test]
fn valid_outer_integrity_cannot_hide_a_noncanonical_private_code() {
    let adapter = adapter();
    let artifact = adapter.build(spec(), &vectors()).unwrap();
    let layout = crate::format::inspect(
        adapter.identity(),
        adapter.segmented().as_ref(),
        spec(),
        &artifact,
    )
    .unwrap();
    let mut codes = artifact[layout.codes.clone()].to_vec();
    codes[..4].copy_from_slice(&f32::NAN.to_bits().to_le_bytes());
    let resigned = crate::format::encode(
        adapter.identity(),
        adapter.segmented().as_ref(),
        spec(),
        crate::format::Encoding {
            vector_count: layout.shape.vector_count,
            padded_dimension: layout.shape.padded_dimension,
            code_bytes_per_vector: layout.shape.code_bytes_per_vector,
            model: &artifact[layout.model],
            codes: &codes,
        },
    )
    .unwrap();
    assert_eq!(
        adapter.open(spec(), &resigned).unwrap_err().code,
        "VECTOR_QUANTIZER_ADAPTER_CORRUPT"
    );
}

#[test]
fn corruption_wrong_identity_spec_and_budget_fail_closed() {
    let adapter = adapter();
    let artifact = adapter.build(spec(), &vectors()).unwrap();
    for offset in [0, 16, 80, 112, 144, 232, 236, 255, artifact.len() - 1] {
        let mut damaged = artifact.clone();
        damaged[offset] ^= 1;
        assert!(adapter.open(spec(), &damaged).is_err(), "offset {offset}");
    }
    assert!(
        adapter
            .open(spec(), &artifact[..artifact.len() - 1])
            .is_err()
    );
    let mut trailing = artifact.clone();
    trailing.push(0);
    assert!(adapter.open(spec(), &trailing).is_err());
    let wrong_spec = VectorQuantizationSpec {
        build_seed: 20,
        ..spec()
    };
    assert!(adapter.open(wrong_spec, &artifact).is_err());
    let wrong = SegmentedWholeVectorQuantizer::new(
        VectorQuantizerIdentity {
            provider_id: ProviderId::parse("fixture.vector.other").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            implementation: "fixture-other-v1".into(),
        },
        Arc::new(SegmentedExactFp32::new()),
    )
    .unwrap();
    assert!(wrong.open(spec(), &artifact).is_err());

    let opened = adapter.open(spec(), &artifact).unwrap();
    let prepared = opened
        .prepare_query(
            &[1.0, 1.5, 2.0, 2.5],
            &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap();
    assert_eq!(
        opened
            .estimate(
                &prepared,
                0,
                &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(5))),
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn typed_query_clone_has_identity_equality_without_exposing_state() {
    let adapter = adapter();
    let artifact = adapter.build(spec(), &vectors()).unwrap();
    let opened = adapter.open(spec(), &artifact).unwrap();
    let prepared = opened
        .prepare_query(
            &[1.0, 1.5, 2.0, 2.5],
            &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap();
    assert_eq!(prepared, prepared.clone());
    let other = opened
        .prepare_query(
            &[1.0, 1.5, 2.0, 2.5],
            &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap();
    assert_ne!(prepared, other);
}
