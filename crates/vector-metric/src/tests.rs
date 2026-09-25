use std::sync::Arc;

use crate::{
    PortableExactKernel, VectorMetric, VectorMetricRegistry, VectorMetricSpec, VectorNormalization,
    exact_distance, exact_distance_f64, lorentz_to_poincare, poincare_to_lorentz,
    prepare_query_vector, prepare_stored_vector, validate_persisted_vector,
    validate_persisted_vector_le_bytes, validate_vector,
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
fn euclidean_ordering_values_cover_l2_squared_and_inner_product() {
    let left = [1.0, 2.0];
    let right = [4.0, 6.0];
    let l2 = exact_distance(VectorMetricSpec::canonical(VectorMetric::L2), &left, &right).unwrap();
    let squared = exact_distance(
        VectorMetricSpec::canonical(VectorMetric::L2Squared),
        &left,
        &right,
    )
    .unwrap();
    let inner = exact_distance(
        VectorMetricSpec::canonical(VectorMetric::InnerProduct),
        &left,
        &right,
    )
    .unwrap();
    assert_eq!(l2, 5.0);
    assert_eq!(squared, 25.0);
    assert_eq!(inner, -16.0);
}

#[test]
fn normalization_policy_is_role_specific_and_persisted() {
    let spec = VectorMetricSpec::canonical(VectorMetric::InnerProduct);
    let input = [3.0, 4.0];
    let stored = prepare_stored_vector(spec, VectorNormalization::OnWrite, &input).unwrap();
    assert_eq!(stored.as_ref(), &[0.6, 0.8]);
    validate_persisted_vector(spec, VectorNormalization::OnWrite, &stored).unwrap();
    assert!(validate_persisted_vector(spec, VectorNormalization::OnWrite, &input).is_err());
    assert!(matches!(
        prepare_query_vector(spec, VectorNormalization::OnWrite, &input).unwrap(),
        std::borrow::Cow::Borrowed(_)
    ));
    let query = prepare_query_vector(spec, VectorNormalization::QueryTime, &input).unwrap();
    assert_eq!(query.as_ref(), &[0.6, 0.8]);
    let near_unit =
        prepare_query_vector(spec, VectorNormalization::QueryTime, &[1.000_05, 0.0]).unwrap();
    assert_eq!(near_unit.as_ref(), &[1.0, 0.0]);
}

#[test]
fn normalization_rejects_zero_and_hyperbolic_vectors() {
    let l2 = VectorMetricSpec::canonical(VectorMetric::L2);
    assert!(prepare_stored_vector(l2, VectorNormalization::None, &[0.0, 0.0]).is_ok());
    assert!(prepare_stored_vector(l2, VectorNormalization::OnWrite, &[0.0, 0.0]).is_err());
    let hyperbolic = VectorMetricSpec::canonical(VectorMetric::Poincare);
    assert!(prepare_query_vector(hyperbolic, VectorNormalization::QueryTime, &[0.1, 0.0]).is_err());
}

#[test]
fn persisted_byte_validation_covers_normalization_and_manifolds_without_decode_buffer() {
    let encoded = |values: &[f32]| {
        values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>()
    };
    let inner = VectorMetricSpec::canonical(VectorMetric::InnerProduct);
    validate_persisted_vector_le_bytes(inner, VectorNormalization::OnWrite, &encoded(&[0.6, 0.8]))
        .unwrap();
    assert!(
        validate_persisted_vector_le_bytes(
            inner,
            VectorNormalization::OnWrite,
            &encoded(&[3.0, 4.0]),
        )
        .is_err()
    );
    let poincare = VectorMetricSpec::canonical(VectorMetric::Poincare);
    assert!(
        validate_persisted_vector_le_bytes(
            poincare,
            VectorNormalization::None,
            &encoded(&[1.0, 0.0]),
        )
        .is_err()
    );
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
