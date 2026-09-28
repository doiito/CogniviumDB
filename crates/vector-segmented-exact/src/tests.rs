use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedVectorQuantizer,
};

use super::SegmentedExactFp32;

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

fn build_spec(metric: VectorMetric, curvature: f64, dimension: u32) -> VectorQuantizationSpec {
    VectorQuantizationSpec {
        dimension,
        metric,
        curvature_bits: curvature.to_bits(),
        build_seed: 17,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
}

#[test]
fn poincare_fixed_codes_and_pages_are_exact() {
    let provider = SegmentedExactFp32::new();
    let spec = build_spec(VectorMetric::Poincare, 0.5, 2);
    let vectors = vec![vec![0.0, 0.0], vec![0.2, -0.1], vec![0.4, 0.1]];
    let mut source = Vectors(vectors.clone());
    let artifact = provider.train_model(spec, &mut source).unwrap();
    let model = provider.open_model(spec, &artifact).unwrap();
    let query = model.prepare_query(&[0.1, 0.0], &mut budget(0)).unwrap();
    let fixed = model.fixed_width_codes().unwrap();
    let mut code = vec![0; fixed.code_shape().unwrap().code_bytes_per_vector as usize];
    fixed.encode_code(&vectors[1], &mut code).unwrap();
    let estimate = fixed.estimate_code(&query, &code, &mut budget(1)).unwrap();
    assert_eq!(estimate.estimated_absolute_error, Some(0.0));
    assert_eq!(estimate.proven_lower_bound, Some(estimate.estimate));
    let page = model.encode_page(&vectors).unwrap();
    let opened = model.open_page(&page).unwrap();
    assert_eq!(
        opened.estimate(&query, 1, &mut budget(1)).unwrap(),
        estimate
    );
    assert_eq!(
        fixed
            .estimate_code(&query, &code, &mut budget(0))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn model_page_curvature_and_geometry_corruption_fail_closed() {
    let provider = SegmentedExactFp32::new();
    let spec = build_spec(VectorMetric::Lorentz, 1.0, 2);
    let vectors = vec![vec![1.0, 0.0], vec![1.25, 0.75]];
    let mut source = Vectors(vectors.clone());
    let artifact = provider.train_model(spec, &mut source).unwrap();
    let mut corrupt = artifact.clone();
    corrupt[110] ^= 1;
    assert!(provider.open_model(spec, &corrupt).is_err());
    let wrong = build_spec(VectorMetric::Lorentz, 0.5, 2);
    assert!(provider.open_model(wrong, &artifact).is_err());

    let model = provider.open_model(spec, &artifact).unwrap();
    let page = model.encode_page(&vectors).unwrap();
    let mut damaged = page.clone();
    *damaged.last_mut().unwrap() ^= 1;
    assert!(model.open_page(&damaged).is_err());

    let mut overflowing = page;
    overflowing[56..64].copy_from_slice(&u64::MAX.to_le_bytes());
    overflowing[132..136].fill(0);
    let header_crc = checksum::hash(&overflowing[..160]);
    overflowing[132..136].copy_from_slice(&header_crc.to_le_bytes());
    assert_eq!(
        model.open_page(&overflowing).unwrap_err().code,
        "VECTOR_EXACT_FP32_MEMORY_LIMIT"
    );
    assert!(model.prepare_query(&[0.0, 1.0], &mut budget(0)).is_err());
}
