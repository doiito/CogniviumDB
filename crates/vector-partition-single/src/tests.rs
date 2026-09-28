use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::{VectorPartitioner, VectorPartitioningSpec};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;

use super::PortableSinglePartitioner;

#[derive(Debug)]
struct Vectors(Vec<Vec<f32>>);

impl ReplayableVectorSource for Vectors {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: self.0.len() as u64,
            vector_elements: self.0.iter().map(|value| value.len() as u64).sum(),
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

fn build_spec(metric: VectorMetric, curvature: f64, dimension: u32) -> VectorPartitioningSpec {
    VectorPartitioningSpec {
        dimension,
        metric,
        curvature_bits: curvature.to_bits(),
        build_seed: 7,
        partition_count: 1,
        max_training_vectors: 16,
        training_iterations: 1,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
}

#[test]
fn poincare_model_is_portable_deterministic_and_complete() {
    let provider = PortableSinglePartitioner::new();
    let spec = build_spec(VectorMetric::Poincare, 0.5, 2);
    let mut source = Vectors(vec![vec![0.0, 0.0], vec![0.2, -0.1]]);
    let first = provider.train_model(&spec, &mut source).unwrap();
    let second = provider.train_model(&spec, &mut source).unwrap();
    assert_eq!(first, second);
    let model = provider.open_model(&spec, &first).unwrap();
    assert_eq!(model.shape().training_vector_count, 2);
    let assignment = model.assign(&[0.2, -0.1], &mut budget(1)).unwrap();
    assert_eq!(assignment.partition_ordinal, 0);
    let query = model.prepare_query(&[0.1, 0.0], &mut budget(0)).unwrap();
    assert_eq!(model.probe(&query, 1, &mut budget(1)).unwrap().len(), 1);
    assert_eq!(
        model.probe(&query, 1, &mut budget(0)).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn corruption_geometry_and_spec_mismatch_fail_closed() {
    let provider = PortableSinglePartitioner::new();
    let spec = build_spec(VectorMetric::Lorentz, 1.0, 2);
    let mut source = Vectors(vec![vec![1.0, 0.0]]);
    let artifact = provider.train_model(&spec, &mut source).unwrap();
    let mut corrupt = artifact.clone();
    corrupt[110] ^= 1;
    assert!(provider.open_model(&spec, &corrupt).is_err());
    let wrong_curvature = build_spec(VectorMetric::Lorentz, 0.5, 2);
    assert!(provider.open_model(&wrong_curvature, &artifact).is_err());
    let model = provider.open_model(&spec, &artifact).unwrap();
    assert!(model.prepare_query(&[0.0, 1.0], &mut budget(0)).is_err());
    let many = VectorPartitioningSpec {
        partition_count: 2,
        ..spec
    };
    assert!(provider.validate(&many).is_err());
}
