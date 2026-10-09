use super::*;

#[test]
fn strict_register_contract_keeps_options_raw_and_debug_redacted() {
    let request: RetentionRegisterRequest = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"secret":"private-path"}}"#,
    )
    .unwrap();
    request.validate().unwrap();
    assert_eq!(request.deadline_ms, 1000);
    assert!(request.options.get().contains("private-path"));
    assert!(!format!("{request:?}").contains("private-path"));
    for invalid in [
        r#"{"provider":"p","options":{},"generation":1}"#,
        r#"{"provider":"p","provider":"p","options":{}}"#,
        r#"{"provider":"p","options":{},"options":{}}"#,
        r#"{"provider":"p","options":{},"deadline_ms":1,"deadline_ms":1}"#,
        r#"{"provider":"p","options":{},"deadline_ms":18446744073709551616}"#,
        r#"{"provider":"p","options":{},"deadline_ms":-1}"#,
        r#"{"provider":"p","options":{},"deadline_ms":1.5}"#,
        r#"{"provider":"p"}"#,
    ] {
        assert!(
            serde_json::from_str::<RetentionRegisterRequest>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn register_lengths_types_provider_and_unsigned_deadline_are_bounded() {
    for provider in [
        "".into(),
        "a/b".into(),
        " a".into(),
        "中文".into(),
        "x".repeat(129),
    ] {
        let request = RetentionRegisterRequest {
            provider,
            options: RawValue::from_string("{}".into()).unwrap(),
            deadline_ms: 1000,
        };
        assert!(request.validate().is_err());
    }
    for options in [
        "null".into(),
        "[]".into(),
        "0".into(),
        format!(
            "{{\"s\":\"{}\"}}",
            "x".repeat(MAX_RETENTION_WRITE_OPTIONS_BYTES)
        ),
    ] {
        let request = RetentionRegisterRequest {
            provider: "p".into(),
            options: RawValue::from_string(options).unwrap(),
            deadline_ms: 1000,
        };
        assert!(request.validate().is_err());
    }
    for deadline_ms in [0, 1, 30000, 30001, u64::MAX] {
        let request = RetentionRegisterRequest {
            provider: "p".repeat(128),
            options: RawValue::from_string("{}".into()).unwrap(),
            deadline_ms,
        };
        assert_eq!(
            request.validate().is_ok(),
            (1..=30000).contains(&deadline_ms)
        );
    }
}

#[test]
fn failure_is_a_strict_bounded_symbol_not_arbitrary_error_text() {
    let request: RetentionFailRequest =
        serde_json::from_str(r#"{"failure_code":"BUILD_FAILED_1"}"#).unwrap();
    request.validate().unwrap();
    assert_eq!(request.deadline_ms, 1000);
    for code in [
        "".into(),
        "a".into(),
        "_CODE".into(),
        "1CODE".into(),
        "/secret".into(),
        "BAD CODE".into(),
        "X".repeat(65),
    ] {
        assert!(
            RetentionFailRequest {
                failure_code: code,
                deadline_ms: 1000
            }
            .validate()
            .is_err()
        );
    }
    for invalid in [
        r#"{"failure_code":"X","path":"secret"}"#,
        r#"{"failure_code":"X","failure_code":"Y"}"#,
        r#"{"failure_code":"X","deadline_ms":"1"}"#,
    ] {
        assert!(serde_json::from_str::<RetentionFailRequest>(invalid).is_err());
    }
    assert!(
        RetentionFailRequest {
            failure_code: "X".repeat(64),
            deadline_ms: 30000
        }
        .validate()
        .is_ok()
    );
}

#[test]
fn receipt_round_trip_preserves_full_width_identity() {
    let response = RetentionWriteResponse {
        generation: u64::MAX,
        state: RetentionLifecycleState::Building,
        commit_seq: u64::MAX,
        trace_id: "trace".into(),
        idempotent_replay: true,
    };
    let wire = serde_json::to_vec(&response).unwrap();
    assert_eq!(
        serde_json::from_slice::<RetentionWriteResponse>(&wire).unwrap(),
        response
    );
}
