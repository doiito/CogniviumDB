use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::VectorPartitioner;
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;

use super::PortableCentroidPartitioner;

#[derive(Debug, Clone)]
struct Vectors(Vec<Vec<f32>>);

impl ReplayableVectorSource for Vectors {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput::from_vectors(&self.0).unwrap()
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

fn spec(
    metric: VectorMetric,
    seed: u64,
) -> cognivium_index_api::partitioning::VectorPartitioningSpec {
    cognivium_index_api::partitioning::VectorPartitioningSpec {
        dimension: 2,
        metric,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: seed,
        partition_count: 2,
        max_training_vectors: 4,
        training_iterations: 8,
    }
}

fn vectors() -> Vectors {
    Vectors(vec![
        vec![-10.0, -9.0],
        vec![-9.0, -10.0],
        vec![9.0, 10.0],
        vec![10.0, 9.0],
        vec![11.0, 10.0],
        vec![-11.0, -10.0],
    ])
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
}

#[test]
fn training_is_deterministic_bounded_and_portable() {
    let provider = PortableCentroidPartitioner::new();
    let spec = spec(VectorMetric::L2, 91);
    let mut first = vectors();
    let mut second = vectors();
    let artifact_a = provider.train_model(&spec, &mut first).unwrap();
    let artifact_b = provider.train_model(&spec, &mut second).unwrap();
    assert_eq!(artifact_a, artifact_b);
    let shape = provider.inspect_model(&spec, &artifact_a).unwrap();
    assert_eq!(shape.training_vector_count, 6);
    assert_eq!(shape.sampled_vector_count, 4);
    assert_eq!(shape.dimension, 2);
    assert_eq!(shape.partition_count, 2);
    assert_eq!(shape.artifact_bytes as usize, artifact_a.len());
    assert_eq!(
        shape.model_digest.value,
        "de665f2402159ffd5b1809cd767bd0963b6c6ae69d958d30bb2b1624cab68f38"
    );
}

#[test]
fn assignment_probe_and_budget_contracts_hold() {
    let provider = PortableCentroidPartitioner::new();
    let spec = spec(VectorMetric::L2, 91);
    let mut source = vectors();
    let artifact = provider.train_model(&spec, &mut source).unwrap();
    let model = provider.open_model(&spec, &artifact).unwrap();

    let mut assign_budget = budget(2);
    let negative = model.assign(&[-10.0, -10.0], &mut assign_budget).unwrap();
    let mut assign_budget = budget(2);
    let positive = model.assign(&[10.0, 10.0], &mut assign_budget).unwrap();
    assert_ne!(negative.partition_ordinal, positive.partition_ordinal);
    assert_ne!(negative.locality_key, positive.locality_key);

    let mut prepare_budget = budget(0);
    let prepared = model
        .prepare_query(&[9.5, 9.5], &mut prepare_budget)
        .unwrap();
    let mut probe_budget = budget(2);
    let probes = model.probe(&prepared, 2, &mut probe_budget).unwrap();
    assert_eq!(probes.len(), 2);
    assert_eq!(probes[0].partition_ordinal, positive.partition_ordinal);
    assert!(probes[0].coarse_distance <= probes[1].coarse_distance);

    let mut short = budget(1);
    assert_eq!(
        model.assign(&[10.0, 10.0], &mut short).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(short.remaining_candidates(), 1);
    let mut short = budget(1);
    assert_eq!(
        model.probe(&prepared, 1, &mut short).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(short.remaining_candidates(), 1);
}

#[test]
fn prepared_queries_are_bound_to_one_model() {
    let provider = PortableCentroidPartitioner::new();
    let spec_a = spec(VectorMetric::L2, 1);
    let spec_b = spec(VectorMetric::L2, 2);
    let mut source = vectors();
    let artifact_a = provider.train_model(&spec_a, &mut source).unwrap();
    let mut source = vectors();
    let artifact_b = provider.train_model(&spec_b, &mut source).unwrap();
    let model_a = provider.open_model(&spec_a, &artifact_a).unwrap();
    let model_b = provider.open_model(&spec_b, &artifact_b).unwrap();
    let prepared = model_a.prepare_query(&[1.0, 2.0], &mut budget(0)).unwrap();
    assert_eq!(
        model_b
            .probe(&prepared, 1, &mut budget(2))
            .unwrap_err()
            .code,
        "VECTOR_PARTITIONING_CONTRACT"
    );
}

#[test]
fn corrupt_artifacts_and_invalid_queries_fail_closed() {
    let provider = PortableCentroidPartitioner::new();
    let spec = spec(VectorMetric::Cosine, 7);
    let mut source = Vectors(vec![
        vec![1.0, 0.0],
        vec![0.9, 0.1],
        vec![0.0, 1.0],
        vec![0.1, 0.9],
    ]);
    let artifact = provider.train_model(&spec, &mut source).unwrap();
    let model = provider.open_model(&spec, &artifact).unwrap();
    assert_eq!(
        model
            .prepare_query(&[0.0, 0.0], &mut budget(0))
            .unwrap_err()
            .code,
        "VECTOR_PARTITION_NUMERIC"
    );
    assert_eq!(
        model
            .probe(
                &model.prepare_query(&[1.0, 0.0], &mut budget(0)).unwrap(),
                0,
                &mut budget(2),
            )
            .unwrap_err()
            .code,
        "VECTOR_PARTITIONING_CONTRACT"
    );
    let mut corrupt = artifact.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    assert_eq!(
        provider.inspect_model(&spec, &corrupt).unwrap_err().code,
        "VECTOR_PARTITION_MODEL_CORRUPT"
    );
    let mut corrupt = artifact;
    corrupt[80] = 1;
    assert_eq!(
        provider.inspect_model(&spec, &corrupt).unwrap_err().code,
        "VECTOR_PARTITION_MODEL_CORRUPT"
    );
}

#[test]
fn declared_open_memory_covers_resident_model() {
    let provider = PortableCentroidPartitioner::new();
    let spec = spec(VectorMetric::L2, 33);
    let mut source = vectors();
    let input = source.shape();
    let training = provider.train_memory(&spec, input).unwrap();
    let artifact = provider.train_model(&spec, &mut source).unwrap();
    assert!(training.peak_bytes >= artifact.len() as u64);
    let declared = provider.open_model_memory(&spec, &artifact).unwrap();
    let model = provider.open_model(&spec, &artifact).unwrap();
    assert!(model.resident_memory_bytes().unwrap() <= declared.retained_bytes);
    model.verify().unwrap();
}

#[test]
fn empty_source_has_a_canonical_model() {
    let provider = PortableCentroidPartitioner::new();
    let spec = spec(VectorMetric::L2, 3);
    let mut source = Vectors(Vec::new());
    let artifact = provider.train_model(&spec, &mut source).unwrap();
    let shape = provider.inspect_model(&spec, &artifact).unwrap();
    assert_eq!(shape.training_vector_count, 0);
    assert_eq!(shape.sampled_vector_count, 0);
    let model = provider.open_model(&spec, &artifact).unwrap();
    assert_eq!(
        model
            .assign(&[1.0, 1.0], &mut budget(2))
            .unwrap()
            .partition_ordinal,
        0
    );
}

#[derive(Debug)]
struct BadSource;

impl ReplayableVectorSource for BadSource {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: 2,
            vector_elements: 4,
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        visitor(1, &[1.0, 2.0])
    }
}

#[test]
fn replayable_source_contract_is_enforced() {
    let provider = PortableCentroidPartitioner::new();
    assert_eq!(
        provider
            .train_model(&spec(VectorMetric::L2, 3), &mut BadSource)
            .unwrap_err()
            .code,
        "VECTOR_PARTITIONING_CONTRACT"
    );
}
