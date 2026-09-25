use std::sync::Arc;

use crate::{
    PortableExactKernel, VectorMetric, VectorMetricRegistry, VectorMetricSpec, exact_distance,
    exact_distance_f64, lorentz_to_poincare, poincare_to_lorentz, validate_vector,
};

#[test]
fn poincare_known_distance_and_curvature_scaling_are_exact() {
    let unit = VectorMetricSpec::new(VectorMetric::Poincare, 1.0).unwrap();
    let distance = exact_distance_f64(unit, &[0.0], &[0.5]).unwrap();
    assert!((distance - 3.0_f64.ln()).abs() < 1.0e-14);

    let curved = VectorMetricSpec::new(VectorMetric::Poincare, 4.0).unwrap();
    let scaled = exact_distance_f64(curved, &[0.0], &[0.25]).unwrap();
    assert!((scaled - distance / 2.0).abs() < 1.0e-14);
}

#[test]
fn lorentz_known_geodesic_uses_future_sheet() {
    let spec = VectorMetricSpec::new(VectorMetric::Lorentz, 1.0).unwrap();
    let origin = [1.0, 0.0, 0.0];
    let point = [2.0_f64.cosh(), 2.0_f64.sinh(), 0.0];
    let distance = exact_distance_f64(spec, &origin, &point).unwrap();
    assert!((distance - 2.0).abs() < 1.0e-12);
    assert!(validate_vector(spec, &[-1.0, 0.0]).is_err());
}

#[test]
fn lorentz_deep_f32_identity_avoids_minkowski_dot_cancellation() {
    let spec = VectorMetricSpec::new(VectorMetric::Lorentz, 1.0).unwrap();
    let point = vec![10.0_f32.cosh(), 10.0_f32.sinh()];
    validate_vector(spec, &point).unwrap();
    assert_eq!(exact_distance(spec, &point, &point).unwrap(), 0.0);
    let bytes = point
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect::<Vec<_>>();
    assert_eq!(
        crate::exact_distance_le_bytes(spec, &point, &bytes).unwrap(),
        0.0
    );
}

#[test]
fn model_conversion_round_trips_and_preserves_distance() {
    let curvature = 0.75;
    let left = [0.1, -0.2, 0.05];
    let right = [-0.3, 0.15, 0.1];
    let left_lorentz = poincare_to_lorentz(&left, curvature).unwrap();
    let right_lorentz = poincare_to_lorentz(&right, curvature).unwrap();
    let recovered = lorentz_to_poincare(&left_lorentz, curvature).unwrap();
    for (expected, actual) in left.iter().zip(recovered) {
        assert!((expected - actual).abs() < 1.0e-12);
    }
    let poincare = exact_distance_f64(
        VectorMetricSpec::new(VectorMetric::Poincare, curvature).unwrap(),
        &left,
        &right,
    )
    .unwrap();
    let lorentz = exact_distance_f64(
        VectorMetricSpec::new(VectorMetric::Lorentz, curvature).unwrap(),
        &left_lorentz,
        &right_lorentz,
    )
    .unwrap();
    assert!((poincare - lorentz).abs() < 1.0e-11);
}

#[test]
fn validation_rejects_boundary_nonfinite_dimension_and_wrong_curvature() {
    let poincare = VectorMetricSpec::new(VectorMetric::Poincare, 1.0).unwrap();
    assert!(validate_vector(poincare, &[1.0, 0.0]).is_err());
    assert!(validate_vector(poincare, &[f32::NAN]).is_err());
    assert!(exact_distance(poincare, &[0.1], &[0.1, 0.2]).is_err());
    assert!(VectorMetricSpec::new(VectorMetric::Poincare, 0.0).is_err());
    assert!(VectorMetricSpec::new(VectorMetric::Cosine, 2.0).is_err());
}

#[test]
fn portable_registry_is_duplicate_safe_and_dispatches() {
    let registry = VectorMetricRegistry::default();
    registry.register(Arc::new(PortableExactKernel)).unwrap();
    assert!(registry.register(Arc::new(PortableExactKernel)).is_err());
    let kernel = registry.kernel("builtin.metric.portable-exact.v1").unwrap();
    let spec = VectorMetricSpec::canonical(VectorMetric::L2);
    assert_eq!(kernel.distance(spec, &[0.0], &[3.0]).unwrap(), 3.0);
}

#[test]
fn metric_laws_hold_for_representative_f32_points() {
    let cases = [
        (
            VectorMetricSpec::new(VectorMetric::Poincare, 1.0).unwrap(),
            vec![0.2, 0.1],
            vec![-0.3, 0.1],
        ),
        (
            VectorMetricSpec::new(VectorMetric::Lorentz, 1.0).unwrap(),
            vec![1.0, 0.0],
            vec![1.543_080_7, 1.175_201_2],
        ),
    ];
    for (spec, left, right) in cases {
        let forward = exact_distance(spec, &left, &right).unwrap();
        let reverse = exact_distance(spec, &right, &left).unwrap();
        assert!((forward - reverse).abs() < 1.0e-12);
        assert_eq!(exact_distance(spec, &left, &left).unwrap(), 0.0);
        assert!(forward.is_finite() && forward >= 0.0);
    }
}
