use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use crate::{MetricError, VectorMetricSpec, exact_distance, validate_vector};

pub trait VectorMetricKernel: Send + Sync + std::fmt::Debug {
    fn kernel_id(&self) -> &'static str;
    fn validate(&self, spec: VectorMetricSpec, vector: &[f32]) -> Result<(), MetricError>;
    fn distance(
        &self,
        spec: VectorMetricSpec,
        left: &[f32],
        right: &[f32],
    ) -> Result<f64, MetricError>;
}

#[derive(Debug, Default)]
pub struct PortableExactKernel;

impl VectorMetricKernel for PortableExactKernel {
    fn kernel_id(&self) -> &'static str {
        "builtin.metric.portable-exact.v1"
    }

    fn validate(&self, spec: VectorMetricSpec, vector: &[f32]) -> Result<(), MetricError> {
        validate_vector(spec, vector)
    }

    fn distance(
        &self,
        spec: VectorMetricSpec,
        left: &[f32],
        right: &[f32],
    ) -> Result<f64, MetricError> {
        exact_distance(spec, left, right)
    }
}

#[derive(Debug, Default)]
pub struct VectorMetricRegistry {
    kernels: RwLock<BTreeMap<String, Arc<dyn VectorMetricKernel>>>,
}

impl VectorMetricRegistry {
    pub fn register(&self, kernel: Arc<dyn VectorMetricKernel>) -> Result<(), MetricError> {
        let id = kernel.kernel_id();
        if id.is_empty() || id.len() > 128 || !id.is_ascii() {
            return Err(MetricError::new(
                "INVALID_METRIC_KERNEL",
                "metric kernel identity is invalid",
            ));
        }
        let mut kernels = self.kernels.write().map_err(|_| {
            MetricError::new("LOCK_POISONED", "metric kernel registry lock poisoned")
        })?;
        if kernels.contains_key(id) {
            return Err(MetricError::new(
                "DUPLICATE_METRIC_KERNEL",
                "metric kernel is already registered",
            ));
        }
        kernels.insert(id.to_owned(), kernel);
        Ok(())
    }

    pub fn kernel(&self, id: &str) -> Result<Arc<dyn VectorMetricKernel>, MetricError> {
        self.kernels
            .read()
            .map_err(|_| MetricError::new("LOCK_POISONED", "metric kernel registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| MetricError::new("METRIC_KERNEL_UNAVAILABLE", id))
    }
}
