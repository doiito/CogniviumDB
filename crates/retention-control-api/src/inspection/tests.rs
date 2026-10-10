use super::*;

#[test]
fn default_request_is_closed_finite_and_roundtrips() {
    let request: RetentionScrubRequest = serde_json::from_str("{}").unwrap();
    request.limits.validate().unwrap();
    assert_eq!(request, RetentionScrubRequest::default());
    assert_eq!(request.limits.deadline_ms, 30_000);
    assert_eq!(request.limits.maximum_candidates, 10_000_000);
    assert_eq!(
        request.limits.maximum_logical_io_bytes,
        128 * 1024 * 1024 * 1024
    );
    assert_eq!(
        request.limits.maximum_device_io_bytes,
        256 * 1024 * 1024 * 1024
    );
    assert_eq!(request.limits.maximum_metadata_operations, 1_000_000);
    assert_eq!(
        serde_json::from_str::<RetentionScrubRequest>(&serde_json::to_string(&request).unwrap())
            .unwrap(),
        request
    );
}

#[test]
fn exact_max_integer_and_partial_limits_are_not_rounded() {
    let request: RetentionScrubRequest = serde_json::from_str(
        r#"{"limits":{"maximum_candidates":18446744073709551615,"deadline_ms":1}}"#,
    )
    .unwrap();
    request.limits.validate().unwrap();
    assert_eq!(request.limits.maximum_candidates, u64::MAX);
    assert_eq!(
        request.limits.maximum_device_io_bytes,
        RetentionInspectionLimits::default().maximum_device_io_bytes
    );
    assert!(
        serde_json::to_string(&request)
            .unwrap()
            .contains("18446744073709551615")
    );
}

#[test]
fn unknown_duplicate_and_non_integer_or_overflow_input_are_rejected() {
    for json in [
        r#"{"generation":1}"#,
        r#"{"path":"x"}"#,
        r#"{"limits":{},"limits":{}}"#,
        r#"{"limits":{"maximum_candidates":1,"maximum_candidates":2}}"#,
        r#"{"limits":{"maximum_tail_commits":1}}"#,
        r#"{"limits":{"maximum_candidates":18446744073709551616}}"#,
        r#"{"limits":{"maximum_candidates":1.0}}"#,
        r#"{"limits":{"maximum_candidates":-1}}"#,
        r#"{"limits":{"deadline_ms":"1"}}"#,
        r#"{"limits":null}"#,
    ] {
        assert!(
            serde_json::from_str::<RetentionScrubRequest>(json).is_err(),
            "{json}"
        );
    }
}

#[test]
fn zero_fields_and_deadline_above_hard_bound_are_rejected() {
    for field in [
        "deadline_ms",
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        let request: RetentionScrubRequest =
            serde_json::from_str(&format!(r#"{{"limits":{{"{field}":0}}}}"#)).unwrap();
        assert!(request.limits.validate().is_err(), "{field}");
    }
    let mut limits = RetentionInspectionLimits {
        deadline_ms: 7 * 24 * 60 * 60 * 1000,
        ..Default::default()
    };
    limits.validate().unwrap();
    limits.deadline_ms += 1;
    assert!(limits.validate().is_err());
    assert!(serde_json::from_str::<RetentionScrubScope>(r#""full_database""#).is_err());
    assert_eq!(
        serde_json::to_string(&RetentionScrubScope::BaseArtifact).unwrap(),
        r#""base_artifact""#
    );
}
