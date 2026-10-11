use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::DeviceIoOperationReceipt;

#[tokio::test]
async fn prepaid_diagnostic_keeps_all_maximum_counters_even_when_parent_is_full() {
    let parent = SharedMemoryBudget::new(super::super::DISPATCH_MEMORY_BYTES);
    let paid = parent.reserve(parent.usage().limit).unwrap();
    let original = RetentionBuildProgress {
        recovered_publication_bytes: u64::MAX,
        remaining_candidates: Some(u64::MAX),
        remaining_logical_io_bytes: Some(u64::MAX),
        physical_observation: Some(Default::default()),
        io: Some(DeviceIoOperationReceipt {
            admitted_data_bytes: u64::MAX,
            data_operations: u64::MAX,
            completed_data_bytes: u64::MAX,
            completed_read_bytes: u64::MAX,
            completed_write_bytes: u64::MAX,
            completed_unclassified_bytes: u64::MAX,
            metadata_operations: u64::MAX,
            bootstrap_metadata_operations: u64::MAX,
            failed_operations: u64::MAX,
            cancelled_operations: u64::MAX,
        }),
    };
    let error = Error::Backpressure {
        code: "A".repeat(128),
        message: "secret/path/credentials".into(),
    };
    let response = failure(&error, original, paid).unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
        .await
        .unwrap();
    let last = bytes.clone();
    let envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(envelope["code"], "A".repeat(128));
    assert_eq!(envelope["retryable"], true);
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("secret"));
    let detail: RetentionBuildProgressResponse = serde_json::from_str(
        envelope["details"]["retention_build_progress_v1"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(detail.version, 1);
    assert_eq!(detail.recovered_publication_bytes, u64::MAX);
    assert_eq!(detail.remaining_candidates, Some(u64::MAX));
    assert_eq!(detail.remaining_logical_io_bytes, Some(u64::MAX));
    assert!(
        serde_json::to_value(detail.io)
            .unwrap()
            .as_object()
            .unwrap()
            .values()
            .all(|n| n.as_u64() == Some(u64::MAX))
    );
    assert_eq!(parent.usage().used, parent.usage().limit);
    drop(bytes);
    assert_eq!(parent.usage().used, parent.usage().limit);
    drop(last);
    assert_eq!(parent.usage().used, 0);
}

#[tokio::test]
async fn invalid_provider_codes_and_internal_error_text_are_never_exposed() {
    for code in [
        "".into(),
        "A".repeat(129),
        "../private/model".into(),
        "TOKEN=secret".into(),
    ] {
        let parent = SharedMemoryBudget::new(super::super::DISPATCH_MEMORY_BYTES);
        let paid = parent.reserve(parent.usage().limit).unwrap();
        let response = failure(
            &Error::RecoveryRequired {
                code,
                message: "sensitive detail".into(),
            },
            RetentionBuildProgress::default(),
            paid,
        )
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
            .await
            .unwrap();
        let envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope["code"], "RETENTION_BUILD_FAILED");
        assert_eq!(envelope["retryable"], false);
        let detail: RetentionBuildProgressResponse = serde_json::from_str(
            envelope["details"]["retention_build_progress_v1"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(detail.io, None);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains("sensitive"));
        drop(bytes);
        assert_eq!(parent.usage().used, 0);
    }
}

#[tokio::test]
async fn typed_io_codes_remain_retryable_and_private_on_http_failure() {
    for code in [
        "IO_OPERATION_DEADLINE",
        "IO_OPERATION_LIMIT",
        "IO_ADMISSION_TIMEOUT",
        "DEVICE_CAPACITY_IO",
        "ARTIFACT_RANGE_IO",
        "PAGED_RETENTION_STREAM_IO",
        "ARTIFACT_WRITE",
    ] {
        let parent = SharedMemoryBudget::new(super::super::DISPATCH_MEMORY_BYTES);
        let paid = parent.reserve(parent.usage().limit).unwrap();
        let response = failure(
            &Error::Backpressure {
                code: code.into(),
                message: "private component detail".into(),
            },
            RetentionBuildProgress::default(),
            paid,
        )
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(response.into_body(), OUTPUT_BYTES)
            .await
            .unwrap();
        let envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope["code"], code);
        assert_eq!(envelope["retryable"], true);
        assert!(!std::str::from_utf8(&bytes).unwrap().contains("private"));
        drop(bytes);
        assert_eq!(parent.usage().used, 0);
    }
}
