use std::time::{Duration, Instant};

use cognivium_client::{Client, Endpoint, RequestContext, RequestOptions};
use cognivium_strict_json::parse_strict_json;
use serde_json::Value;

use super::model::DaemonQueryMetrics;
use crate::{LiveError, LiveResult};

const MAXIMUM_METRICS_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct MetricsSnapshot {
    encoded_response_attempts: u64,
    encoded_byte_attempts: u64,
    egress_handoffs: u64,
    egress_handoff_bytes: u64,
    egress_continuations: u64,
    issued_sessions: u64,
    issued_token_attempts: u64,
    active_sessions: u64,
    active_tokens: u64,
    result_memory_used: u64,
    wire_memory_used: u64,
    tcp_accepted: u64,
}

impl MetricsSnapshot {
    pub(crate) fn query_delta(&self, before: &Self) -> LiveResult<DaemonQueryMetrics> {
        let encoded_responses = delta(
            self.encoded_response_attempts,
            before.encoded_response_attempts,
        )?;
        let encoded_bytes = delta(self.encoded_byte_attempts, before.encoded_byte_attempts)?;
        let egress_handoffs = delta(self.egress_handoffs, before.egress_handoffs)?;
        let egress_handoff_bytes = delta(self.egress_handoff_bytes, before.egress_handoff_bytes)?;
        let egress_continuations = delta(self.egress_continuations, before.egress_continuations)?;
        let _issued_token_attempts =
            delta(self.issued_token_attempts, before.issued_token_attempts)?;
        if egress_handoffs > encoded_responses
            || egress_handoff_bytes > encoded_bytes
            || egress_continuations > egress_handoffs
        {
            return Err(LiveError::new("metrics-counter"));
        }
        Ok(DaemonQueryMetrics {
            encoded_responses: egress_handoffs,
            encoded_bytes: egress_handoff_bytes,
            issued_sessions: delta(self.issued_sessions, before.issued_sessions)?,
            issued_tokens: egress_continuations,
        })
    }

    pub(crate) fn reconnects(&self, before: &Self) -> LiveResult<u64> {
        delta(self.tcp_accepted, before.tcp_accepted)
    }

    fn ownership_clean(&self) -> bool {
        self.active_sessions == 0
            && self.active_tokens == 0
            && self.result_memory_used == 0
            && self.wire_memory_used == 0
    }
}

pub(crate) async fn read_metrics(client: &Client) -> LiveResult<MetricsSnapshot> {
    let response = client
        .execute_with_context::<Value>(
            &Endpoint::metrics(),
            None,
            RequestOptions::default(),
            RequestContext::default()
                .purpose("research")
                .workspace("space-a"),
        )
        .await
        .map_err(|_| LiveError::new("metrics-request"))?;
    decode_metrics(response.body())
}

fn decode_metrics(bytes: &[u8]) -> LiveResult<MetricsSnapshot> {
    let value = parse_strict_json(bytes, MAXIMUM_METRICS_BYTES, 64, 100_000)
        .map_err(|_| LiveError::new("metrics-json"))?;
    Ok(MetricsSnapshot {
        encoded_response_attempts: integer(&value, "query_wire_encoded_responses_total")?,
        encoded_byte_attempts: integer(&value, "query_wire_encoded_bytes_total")?,
        egress_handoffs: integer(&value, "query_egress_handoffs_total")?,
        egress_handoff_bytes: integer(&value, "query_egress_handoff_bytes_total")?,
        egress_continuations: integer(&value, "query_egress_continuations_total")?,
        issued_sessions: integer(&value, "query_page_issued_sessions_total")?,
        issued_token_attempts: integer(&value, "query_page_issued_tokens_total")?,
        active_sessions: integer(&value, "query_page_active_sessions")?,
        active_tokens: integer(&value, "query_page_active_tokens")?,
        result_memory_used: nested_integer(&value, "query_result_memory", "used")?,
        wire_memory_used: nested_integer(&value, "query_wire_memory", "used")?,
        tcp_accepted: nested_integer(&value, "transport", "tcpAccepted")?,
    })
}

pub(crate) async fn wait_for_clean(client: &Client) -> LiveResult<MetricsSnapshot> {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let snapshot = read_metrics(client).await?;
        if snapshot.ownership_clean() {
            return Ok(snapshot);
        }
        if Instant::now() >= deadline {
            return Err(LiveError::new("ownership"));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn integer(value: &Value, name: &str) -> LiveResult<u64> {
    value
        .as_object()
        .and_then(|object| object.get(name))
        .and_then(Value::as_u64)
        .ok_or_else(|| LiveError::new("metrics-shape"))
}

fn nested_integer(value: &Value, parent: &str, name: &str) -> LiveResult<u64> {
    value
        .as_object()
        .and_then(|object| object.get(parent))
        .and_then(Value::as_object)
        .and_then(|object| object.get(name))
        .and_then(Value::as_u64)
        .ok_or_else(|| LiveError::new("metrics-shape"))
}

fn delta(after: u64, before: u64) -> LiveResult<u64> {
    after
        .checked_sub(before)
        .ok_or_else(|| LiveError::new("metrics-counter"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(
        encoded_response_attempts: u64,
        encoded_byte_attempts: u64,
        egress_handoffs: u64,
        egress_handoff_bytes: u64,
        egress_continuations: u64,
    ) -> MetricsSnapshot {
        MetricsSnapshot {
            encoded_response_attempts,
            encoded_byte_attempts,
            egress_handoffs,
            egress_handoff_bytes,
            egress_continuations,
            issued_sessions: 3,
            issued_token_attempts: 4,
            active_sessions: 0,
            active_tokens: 0,
            result_memory_used: 0,
            wire_memory_used: 0,
            tcp_accepted: 2,
        }
    }

    #[test]
    fn metrics_snapshot_requires_transport_and_unsigned_counters() {
        let snapshot = decode_metrics(
            br#"{
                "query_wire_encoded_responses_total": 7,
                "query_wire_encoded_bytes_total": 800,
                "query_egress_handoffs_total": 6,
                "query_egress_handoff_bytes_total": 700,
                "query_egress_continuations_total": 4,
                "query_page_issued_sessions_total": 3,
                "query_page_issued_tokens_total": 4,
                "query_page_active_sessions": 0,
                "query_page_active_tokens": 0,
                "query_result_memory": {"used": 0},
                "query_wire_memory": {"used": 0},
                "transport": {"tcpAccepted": 2}
            }"#,
        )
        .unwrap();
        assert!(snapshot.ownership_clean());
        assert_eq!(snapshot.tcp_accepted, 2);
        assert!(
            decode_metrics(
                br#"{
                "query_wire_encoded_responses_total": 0,
                "query_wire_encoded_bytes_total": 0,
                "query_egress_handoffs_total": 0,
                "query_egress_handoff_bytes_total": 0,
                "query_egress_continuations_total": 0,
                "query_page_issued_sessions_total": 0,
                "query_page_issued_tokens_total": 0,
                "query_page_active_sessions": 0,
                "query_page_active_tokens": 0,
                "query_result_memory": {"used": 0},
                "query_wire_memory": {"used": 0}
            }"#
            )
            .is_err()
        );
    }

    #[test]
    fn counter_delta_rejects_reset() {
        assert_eq!(delta(10, 4).unwrap(), 6);
        assert!(delta(4, 10).is_err());
    }

    #[test]
    fn query_delta_uses_egress_and_rejects_handoff_without_encoding() {
        let before = snapshot(10, 1_000, 8, 800, 6);
        let delta = snapshot(17, 1_800, 14, 1_500, 10)
            .query_delta(&before)
            .unwrap();
        assert_eq!(delta.encoded_responses, 6);
        assert_eq!(delta.encoded_bytes, 700);
        assert_eq!(delta.issued_tokens, 4);
        assert!(
            snapshot(17, 1_800, 16, 1_500, 10)
                .query_delta(&before)
                .is_err()
        );
        assert!(
            snapshot(17, 1_800, 14, 1_900, 10)
                .query_delta(&before)
                .is_err()
        );
        assert!(
            snapshot(17, 1_800, 14, 1_500, 13)
                .query_delta(&before)
                .is_err()
        );
    }
}
