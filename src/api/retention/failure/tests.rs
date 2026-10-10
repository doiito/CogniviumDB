use super::super::switch::CONTRACT;
use super::*;
use cognivium_common::SharedMemoryBudget;

fn details() -> std::collections::BTreeMap<&'static str, &'static str> {
    Default::default()
}

#[tokio::test]
async fn full_parent_keeps_prepaid_error_owner_until_last_bytes_and_redacts_internal_text() {
    let parent = SharedMemoryBudget::new(super::super::dispatch::DISPATCH_MEMORY_BYTES);
    let paid = parent.reserve(parent.usage().limit).unwrap();
    let response = encode(
        &Error::Backpressure {
            code: "A".repeat(128),
            message: "SECRET/path".into(),
        },
        details(),
        paid,
        &CONTRACT,
    )
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
        .await
        .unwrap();
    let clone = bytes.clone();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["code"], "A".repeat(128));
    assert_eq!(body["retryable"], true);
    assert_eq!(body["details"], serde_json::json!({}));
    assert!(uuid::Uuid::parse_str(body["trace_id"].as_str().unwrap()).is_ok());
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("SECRET"));
    drop(bytes);
    assert_eq!(parent.usage().used, parent.usage().limit);
    drop(clone);
    assert_eq!(parent.usage().used, 0);
}

#[tokio::test]
async fn invalid_code_is_replaced_without_changing_recovery_classification() {
    for code in [
        "".into(),
        "A".repeat(129),
        "../SECRET".into(),
        "TOKEN=SECRET".into(),
    ] {
        let parent = SharedMemoryBudget::new(8192);
        let paid = parent.reserve(8192).unwrap();
        let response = encode(
            &Error::RecoveryRequired {
                code,
                message: "SECRET".into(),
            },
            details(),
            paid,
            &CONTRACT,
        )
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], "RETENTION_SWITCH_FAILED");
        assert_eq!(body["retryable"], false);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains("SECRET"));
        drop(bytes);
        assert_eq!(parent.usage().used, 0);
    }
}

#[tokio::test]
async fn overflowing_or_failed_serializer_returns_static_fallback_and_refunds_owner() {
    struct Broken;
    impl Serialize for Broken {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("SECRET"))
        }
    }
    let parent = SharedMemoryBudget::new(8192);
    let error = Error::DeadlineExceeded;
    for response in [
        encode(
            &error,
            "x".repeat(OUTPUT_BYTES + 1),
            parent.reserve(8192).unwrap(),
            &CONTRACT,
        )
        .unwrap(),
        encode(&error, Broken, parent.reserve(8192).unwrap(), &CONTRACT).unwrap(),
    ] {
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(parent.usage().used, 0);
        let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
            .await
            .unwrap();
        assert_eq!(&bytes[..], CONTRACT.fallback_body);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains("SECRET"));
    }
}
