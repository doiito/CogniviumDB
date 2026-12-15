use super::*;
use serde_json::json;

#[test]
fn plan_requires_explicit_kind_and_strict_exact_json() {
    for text in [
        "{}",
        r#"{"operation":"future"}"#,
        r#"{"operation":"reclaim_retired","path":"x"}"#,
        r#"{"operation":"reclaim_retired","limit":1,"limit":2}"#,
        r#"{"operation":"reclaim_retired","minimum_retired_commits":1.0}"#,
        r#"{"operation":"reclaim_retired","minimum_retired_commits":-1}"#,
        r#"{"operation":"reclaim_retired","limits":{"future":1}}"#,
    ] {
        assert!(
            serde_json::from_str::<RetentionReclamationPlanRequest>(text).is_err(),
            "{text}"
        );
    }
    let request: RetentionReclamationPlanRequest = serde_json::from_str(
        r#"{"operation":"reclaim_retired","minimum_retired_commits":18446744073709551615}"#,
    )
    .unwrap();
    request.validate().unwrap();
    assert_eq!(request.minimum_retired_commits, u64::MAX);
    assert_eq!(request.limit, 64);
    assert_eq!(
        serde_json::from_slice::<RetentionReclamationPlanRequest>(
            &serde_json::to_vec(&request).unwrap()
        )
        .unwrap(),
        request
    );
}

#[test]
fn plan_policy_and_scan_output_token_limits_are_bounded() {
    for scenario in 0..10 {
        let mut request = RetentionReclamationPlanRequest::default();
        match scenario {
            0 => request.limit = 0,
            1 => request.limit = 257,
            2 => request.maximum_examined = 0,
            3 => request.maximum_examined = 4097,
            4 => request.maximum_output_bytes = 4095,
            5 => request.maximum_output_bytes = MAX_RETENTION_OUTPUT_BYTES + 1,
            6 => request.minimum_retired_commits = 0,
            7 => request.continuation = Some(String::new()),
            8 => request.continuation = Some("x".repeat(MAX_RETENTION_CONTINUATION_JSON_BYTES + 1)),
            _ => {
                request.operation = RetentionTerminalKind::DiscardFailed;
                request.minimum_retired_commits = 2;
            }
        }
        assert!(request.validate().is_err(), "{scenario}");
    }
    let request = RetentionReclamationPlanRequest {
        limit: 256,
        maximum_examined: 4096,
        maximum_output_bytes: MAX_RETENTION_OUTPUT_BYTES,
        ..Default::default()
    };
    request.validate().unwrap();
    let request = RetentionReclamationPlanRequest {
        operation: RetentionTerminalKind::DiscardFailed,
        ..Default::default()
    };
    request.validate().unwrap();
}

#[test]
fn maximum_row_and_continuation_envelope_fit_prepaid_encoding_bounds() {
    for state in [
        RetentionLifecycleState::Building,
        RetentionLifecycleState::Ready,
        RetentionLifecycleState::Active,
        RetentionLifecycleState::Retired,
        RetentionLifecycleState::Failed,
        RetentionLifecycleState::Reclaimed,
    ] {
        for disposition in [
            RetentionReclamationDisposition::Eligible,
            RetentionReclamationDisposition::Busy,
            RetentionReclamationDisposition::GracePending,
            RetentionReclamationDisposition::IncompatibleLifecycle,
        ] {
            let row = RetentionReclamationPlanRow {
                generation: u64::MAX,
                state,
                retired_at: Some(u64::MAX),
                artifact_bytes: Some(u64::MAX),
                disposition,
            };
            assert!(serde_json::to_vec(&row).unwrap().len() <= RETENTION_PLAN_ROW_JSON_UPPER_BYTES);
        }
    }
    let position: RetentionReclamationContinuation = serde_json::from_value(json!({"observed_head":u64::MAX,"cursor":{"version":1,"catalog_epoch":vec![255;16],"revision":u64::MAX,"after_generation":u64::MAX,"state":null,"authentication":vec![255;32]}})).unwrap();
    assert!(serde_json::to_vec(&position).unwrap().len() <= MAX_RETENTION_CONTINUATION_JSON_BYTES);
    let response = RetentionReclamationPlanResponse {
        operation: RetentionTerminalKind::DiscardFailed,
        revision: u64::MAX,
        observed_head: u64::MAX,
        minimum_retired_commits: u64::MAX,
        examined: usize::MAX,
        rows: Vec::<RetentionReclamationPlanRow>::new(),
        continuation: Some(position),
    };
    assert!(serde_json::to_vec(&response).unwrap().len() < RETENTION_PLAN_ENVELOPE_UPPER_BYTES);
    let mut value = serde_json::to_value(position).unwrap();
    value["future"] = json!(1);
    assert!(serde_json::from_value::<RetentionReclamationContinuation>(value).is_err());
}
