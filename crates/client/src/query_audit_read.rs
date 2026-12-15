//! Bounded, fixed-head Query audit reads for authenticated network clients.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{Client, ClientError, Endpoint, RequestOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryAuditReadRequest {
    pub through_seq: Option<u64>,
    pub after_seq: u64,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditReadPage {
    pub through_seq: u64,
    pub entries: Vec<QueryAuditReadEntry>,
    pub next_after_seq: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditReadEntry {
    pub audit: QueryAuditEvent,
    pub page: QueryAuditPage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditEvent {
    pub id: String,
    pub tenant_id: String,
    pub action: String,
    pub subject: String,
    pub object_ids: Vec<String>,
    pub outcome: String,
    pub timestamp: i64,
    pub commit_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditPage {
    pub execution_id: String,
    pub page_ordinal: u32,
    pub identity_digest: [u8; 32],
    pub rule_stamp: QueryAuditRuleStamp,
    pub authorization_digest: [u8; 32],
    pub plan_digest: [u8; 32],
    pub snapshot_seq: u64,
    pub request_digest: [u8; 32],
    pub publication: QueryAuditPublication,
    pub row_count: u32,
    pub result_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditRuleStamp {
    pub generation: u64,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryAuditPublication {
    Atomic,
    MaterializedPage,
    StreamingPage,
}

impl QueryAuditReadRequest {
    pub(crate) fn validate(&self) -> Result<(), ClientError> {
        if self.max_rows == 0
            || self.max_rows > 256
            || self.max_materialized_bytes == 0
            || self.max_materialized_bytes > 16 * 1024 * 1024
            || self.deadline_ms == 0
            || self.deadline_ms > 30_000
            || self
                .through_seq
                .is_some_and(|through| self.after_seq > through)
        {
            return Err(ClientError::request(
                "Query audit read exceeds its row, byte, cursor or deadline bound",
            ));
        }
        Ok(())
    }
}

impl QueryAuditReadPage {
    /// Checks the fixed-head page against the request and an independently
    /// expected tenant. This is consistency validation, not WAL attestation.
    pub fn validate(
        &self,
        request: &QueryAuditReadRequest,
        expected_tenant: &str,
    ) -> Result<(), ClientError> {
        let invalid =
            || ClientError::Protocol("Query audit response violates its page contract".into());
        if self.through_seq < request.after_seq
            || request
                .through_seq
                .is_some_and(|through| self.through_seq != through)
            || self.entries.len() > request.max_rows
            || self.next_after_seq.is_some() && self.entries.is_empty()
        {
            return Err(invalid());
        }
        let mut previous = request.after_seq;
        let mut identities = HashSet::with_capacity(self.entries.len());
        for entry in &self.entries {
            let audit = &entry.audit;
            let page = &entry.page;
            let execution_id = page.execution_id.as_bytes();
            if audit.commit_seq <= previous
                || audit.commit_seq > self.through_seq
                || audit.tenant_id != expected_tenant
                || audit.action != "query_page_prepared"
                || audit.outcome != "committed"
                || audit.subject.is_empty()
                || audit.subject.len() > 512
                || audit.subject.trim() != audit.subject
                || audit.subject.bytes().any(|byte| byte.is_ascii_control())
                || !audit.object_ids.is_empty()
                || audit.hook.is_some()
                || execution_id.len() != 32
                || !execution_id
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
                || audit.id != format!("query-audit:{}:{}", page.execution_id, page.page_ordinal)
                || page.snapshot_seq >= audit.commit_seq
                || page.row_count > 10_000
                || page.publication == QueryAuditPublication::Atomic && page.page_ordinal != 0
                || !identities.insert((page.execution_id.as_str(), page.page_ordinal))
            {
                return Err(invalid());
            }
            previous = audit.commit_seq;
        }
        if self.next_after_seq.is_some_and(|cursor| cursor != previous) {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Client {
    /// Reads one tenant-bound page. The server derives tenant from the audit
    /// credential; `expected_tenant` is only a local response check. Retain
    /// `through_seq` for subsequent pages; a full final page can still carry
    /// a cursor, followed by an empty terminal page.
    pub async fn query_audit_history(
        &self,
        request: &QueryAuditReadRequest,
        expected_tenant: &str,
    ) -> Result<QueryAuditReadPage, ClientError> {
        if expected_tenant.is_empty() {
            return Err(ClientError::request("expected Query audit tenant is empty"));
        }
        let endpoint = Endpoint::query_audit_history(request)?;
        let page: QueryAuditReadPage = self
            .execute::<serde_json::Value>(&endpoint, None, RequestOptions::default())
            .await?
            .json()?;
        page.validate(request, expected_tenant)?;
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::{ClientConfig, Transport, TransportFuture, TransportRequest, TransportResponse};

    #[derive(Debug)]
    struct Reply {
        body: Vec<u8>,
        calls: AtomicUsize,
    }

    impl Transport for Reply {
        fn execute(&self, _: TransportRequest) -> TransportFuture<'_> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                Ok(TransportResponse::new(
                    200,
                    [
                        ("x-cognivium-protocol-version".into(), "1".into()),
                        ("content-type".into(), "application/json".into()),
                    ],
                    self.body.clone(),
                ))
            })
        }
    }

    fn request() -> QueryAuditReadRequest {
        QueryAuditReadRequest {
            through_seq: Some(11),
            after_seq: 10,
            max_rows: 2,
            max_materialized_bytes: 64 * 1024,
            deadline_ms: 30_000,
        }
    }

    fn page() -> QueryAuditReadPage {
        let execution_id = "0123456789abcdef0123456789abcdef";
        QueryAuditReadPage {
            through_seq: 11,
            entries: vec![QueryAuditReadEntry {
                audit: QueryAuditEvent {
                    id: format!("query-audit:{execution_id}:0"),
                    tenant_id: "tenant-a".into(),
                    action: "query_page_prepared".into(),
                    subject: "reader".into(),
                    object_ids: Vec::new(),
                    outcome: "committed".into(),
                    timestamp: 100,
                    commit_seq: 11,
                    hook: None,
                },
                page: QueryAuditPage {
                    execution_id: execution_id.into(),
                    page_ordinal: 0,
                    identity_digest: [1; 32],
                    rule_stamp: QueryAuditRuleStamp {
                        generation: 1,
                        digest: [2; 32],
                    },
                    authorization_digest: [3; 32],
                    plan_digest: [4; 32],
                    snapshot_seq: 10,
                    request_digest: [5; 32],
                    publication: QueryAuditPublication::Atomic,
                    row_count: 1,
                    result_digest: [6; 32],
                },
            }],
            next_after_seq: Some(11),
        }
    }

    #[test]
    fn fixed_head_and_query_envelope_reject_cross_boundary_pages() {
        let valid = page();
        valid.validate(&request(), "tenant-a").unwrap();
        let mut invalid = Vec::new();
        let mut foreign = valid.clone();
        foreign.entries[0].audit.tenant_id = "tenant-b".into();
        invalid.push(foreign);
        let mut outside = valid.clone();
        outside.entries[0].audit.commit_seq = 12;
        invalid.push(outside);
        let mut bad_id = valid.clone();
        bad_id.entries[0].audit.id = "other".into();
        invalid.push(bad_id);
        let mut bad_execution = valid.clone();
        bad_execution.entries[0].page.execution_id = "ABCDEF".into();
        invalid.push(bad_execution);
        let mut object_list = valid.clone();
        object_list.entries[0]
            .audit
            .object_ids
            .push("resource-a".into());
        invalid.push(object_list);
        let mut hook = valid.clone();
        hook.entries[0].audit.hook = Some(serde_json::json!({"tag":"forged"}));
        invalid.push(hook);
        let mut future_snapshot = valid.clone();
        future_snapshot.entries[0].page.snapshot_seq = 11;
        invalid.push(future_snapshot);
        let mut bad_cursor = valid.clone();
        bad_cursor.next_after_seq = Some(10);
        invalid.push(bad_cursor);
        let mut duplicate = valid.clone();
        duplicate.entries.push(duplicate.entries[0].clone());
        invalid.push(duplicate);
        let mut empty_cursor = valid.clone();
        empty_cursor.entries.clear();
        invalid.push(empty_cursor);
        let mut wrong_head = valid.clone();
        wrong_head.through_seq = 12;
        invalid.push(wrong_head);
        for (index, candidate) in invalid.iter().enumerate() {
            assert!(
                matches!(
                    candidate.validate(&request(), "tenant-a"),
                    Err(ClientError::Protocol(_))
                ),
                "corrupt Query audit response {index} was accepted"
            );
        }
        assert!(matches!(
            valid.validate(&request(), "tenant-b"),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn wire_rejects_unknown_fields_and_short_digests() {
        let mut unknown = serde_json::to_value(page()).unwrap();
        unknown["entries"][0]["page"]["future_field"] = serde_json::json!(true);
        assert!(serde_json::from_value::<QueryAuditReadPage>(unknown).is_err());
        let mut truncated = serde_json::to_value(page()).unwrap();
        truncated["entries"][0]["page"]["result_digest"] = serde_json::json!([1, 2, 3]);
        assert!(serde_json::from_value::<QueryAuditReadPage>(truncated).is_err());
    }

    #[tokio::test]
    async fn client_rechecks_server_page_and_rejects_invalid_local_requests_before_transport() {
        let mut forged = page();
        forged.entries[0].audit.tenant_id = "tenant-b".into();
        let transport = Arc::new(Reply {
            body: serde_json::to_vec(&forged).unwrap(),
            calls: AtomicUsize::new(0),
        });
        let client = Client::with_transport(
            ClientConfig::builder("https://db.example", "auditor-token")
                .build()
                .unwrap(),
            transport.clone(),
        )
        .unwrap();
        assert!(matches!(
            client.query_audit_history(&request(), "tenant-a").await,
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(transport.calls.load(Ordering::Relaxed), 1);
        assert!(matches!(
            client.query_audit_history(&request(), "").await,
            Err(ClientError::InvalidRequest(_))
        ));
        assert!(matches!(
            client
                .query_audit_history(
                    &QueryAuditReadRequest {
                        max_rows: 0,
                        ..request()
                    },
                    "tenant-a"
                )
                .await,
            Err(ClientError::InvalidRequest(_))
        ));
        assert_eq!(transport.calls.load(Ordering::Relaxed), 1);
    }
}
