#![forbid(unsafe_code)]

mod geometry;
mod registry;

use std::fmt::{Display, Formatter};

pub use geometry::{
    exact_distance, exact_distance_f64, exact_distance_le_bytes, lorentz_to_poincare,
    poincare_to_lorentz, validate_vector, validate_vector_f64,
};
pub use registry::{PortableExactKernel, VectorMetricKernel, VectorMetricRegistry};
use serde::{Deserialize, Serialize};

/// Built-in metric identities persisted in index configurations and artifacts.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum VectorMetric {
    Cosine,
    L2,
    Poincare,
    Lorentz,
}

/// Complete metric identity. `curvature` is the positive magnitude of the
/// negative sectional curvature and is canonical `1.0` for Euclidean metrics.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct VectorMetricSpec {
    pub metric: VectorMetric,
    #[serde(default = "canonical_curvature")]
    pub curvature: f64,
}

impl VectorMetricSpec {
    #[must_use]
    pub const fn canonical(metric: VectorMetric) -> Self {
        Self {
            metric,
            curvature: 1.0,
        }
    }

    pub fn new(metric: VectorMetric, curvature: f64) -> Result<Self, MetricError> {
        let value = Self { metric, curvature };
        value.validate()?;
        Ok(value)
    }

    pub fn validate(self) -> Result<Self, MetricError> {
        if !self.curvature.is_finite()
            || self.curvature <= 0.0
            || !self.curvature.recip().is_finite()
        {
            return Err(MetricError::new(
                "INVALID_CURVATURE",
                "curvature must be finite, positive, and have a finite reciprocal",
            ));
        }
        if matches!(self.metric, VectorMetric::Cosine | VectorMetric::L2)
            && self.curvature.to_bits() != 1.0_f64.to_bits()
        {
            return Err(MetricError::new(
                "NON_CANONICAL_CURVATURE",
                "cosine and L2 require canonical curvature 1.0",
            ));
        }
        Ok(self)
    }

    #[must_use]
    pub const fn is_hyperbolic(self) -> bool {
        matches!(self.metric, VectorMetric::Poincare | VectorMetric::Lorentz)
    }
}

impl Default for VectorMetricSpec {
    fn default() -> Self {
        Self::canonical(VectorMetric::Cosine)
    }
}

const fn canonical_curvature() -> f64 {
    1.0
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricError {
    pub code: &'static str,
    pub message: String,
}

impl MetricError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl Display for MetricError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for MetricError {}

#[cfg(test)]
mod tests;
