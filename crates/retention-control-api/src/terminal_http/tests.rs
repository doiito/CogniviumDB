use super::*;
use crate::{RetentionLifecycleState, RetentionTerminalKind};

fn largest() -> RetentionTerminalHttpResponse {
    RetentionTerminalHttpResponse {
        receipt: RetentionTerminalResponse {
            operation: RetentionTerminalKind::DiscardFailed,
            generations: vec![u64::MAX; 256],
            state: RetentionLifecycleState::Reclaimed,
            commit_seq: u64::MAX,
            trace_id: "\0".repeat(128),
            idempotent_replay: false,
        },
        physical_progress: Some(RetentionTerminalProgress {
            quarantined: u64::MAX,
            quarantined_bytes: u64::MAX,
            physical_pending: u64::MAX,
        }),
    }
}

#[test]
fn maximum_terminal_http_encoding_fits_finite_cap_and_preserves_exact_counters() {
    let response = largest();
    let bytes = serde_json::to_vec(&response).unwrap();
    assert!(bytes.len() < MAX_RETENTION_TERMINAL_HTTP_BYTES);
    assert_eq!(
        serde_json::from_slice::<RetentionTerminalHttpResponse>(&bytes).unwrap(),
        response
    );
}

#[test]
fn terminal_http_requires_explicit_nullable_progress_and_strict_nested_fields() {
    let mut response = largest();
    response.physical_progress = None;
    response.receipt.idempotent_replay = true;
    let bytes = serde_json::to_vec(&response).unwrap();
    assert_eq!(
        serde_json::from_slice::<RetentionTerminalHttpResponse>(&bytes).unwrap(),
        response
    );
    let value = serde_json::to_value(response).unwrap();
    for mode in 0..5 {
        let mut changed = value.clone();
        match mode {
            0 => {
                changed.as_object_mut().unwrap().remove("physical_progress");
            }
            1 => changed["path"] = "private".into(),
            2 => changed["receipt"]["future"] = 1.into(),
            3 => {
                changed["physical_progress"] = serde_json::json!({"quarantined":0,"quarantined_bytes":0,"physical_pending":0,"future":1})
            }
            _ => {
                changed["physical_progress"] =
                    serde_json::json!({"quarantined":-1,"quarantined_bytes":0,"physical_pending":0})
            }
        }
        assert!(
            serde_json::from_value::<RetentionTerminalHttpResponse>(changed).is_err(),
            "mode {mode}"
        );
    }
}
