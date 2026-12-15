use super::*;

#[test]
fn request_defaults_limits_and_strict_fields() {
    let default: RetentionGenerationsRequest = serde_json::from_str("{}").unwrap();
    assert_eq!(default, RetentionGenerationsRequest::default());
    default.validate().unwrap();
    for value in [
        serde_json::json!({"limit":0}),
        serde_json::json!({"limit":257}),
        serde_json::json!({"maximum_examined":0}),
        serde_json::json!({"maximum_examined":4097}),
        serde_json::json!({"maximum_output_bytes":2047}),
        serde_json::json!({"maximum_output_bytes":131073}),
        serde_json::json!({"deadline_ms":0}),
        serde_json::json!({"deadline_ms":30001}),
        serde_json::json!({"continuation":""}),
        serde_json::json!({"continuation":"x".repeat(513)}),
    ] {
        assert!(
            serde_json::from_value::<RetentionGenerationsRequest>(value)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    for wire in [
        "{\"tenant\":\"system\"}",
        "{\"limit\":1,\"limit\":2}",
        "{\"state\":\"unknown\"}",
    ] {
        assert!(serde_json::from_str::<RetentionGenerationsRequest>(wire).is_err());
    }
}

#[test]
fn request_boundary_values_and_deadline_contract() {
    RetentionGenerationsRequest {
        limit: 256,
        maximum_examined: 4096,
        maximum_output_bytes: MAX_RETENTION_OUTPUT_BYTES,
        deadline_ms: 30_000,
        continuation: Some("x".repeat(512)),
        state: Some(RetentionLifecycleState::Failed),
    }
    .validate()
    .unwrap();
    assert!(serde_json::from_str::<RetentionReadRequest>("{\"generation\":1}").is_err());
    assert!(
        RetentionReadRequest {
            deadline_ms: u64::MAX
        }
        .validate()
        .is_err()
    );
    assert!(RetentionReadRequest { deadline_ms: 0 }.validate().is_err());
    RetentionReadRequest { deadline_ms: 1 }.validate().unwrap();
}

#[test]
fn owned_and_borrowed_response_preserve_u64_and_strict_shape() {
    let borrowed = RetentionGenerationsResponse {
        rows: &[] as &[RetentionGenerationMetadata],
        revision: u64::MAX,
        examined: 4096,
        continuation: None,
    };
    let wire = serde_json::to_string(&borrowed).unwrap();
    assert!(wire.contains("18446744073709551615"));
    let owned: RetentionGenerationsResponse = serde_json::from_str(&wire).unwrap();
    assert_eq!(owned.revision, u64::MAX);
    assert_eq!(serde_json::to_string(&owned).unwrap(), wire);
    let mut json = serde_json::to_value(owned).unwrap();
    json["config"] = serde_json::json!({});
    assert!(serde_json::from_value::<RetentionGenerationsResponse>(json).is_err());
}
