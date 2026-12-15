//! Canonical control record construction, shared by the typed switch contracts.
use super::*;
use crate::engine::retention_control::{RetentionManageScope, write};
use cognivium_retention_catalog::RetentionActivation;
pub(super) fn make(
    key: &str,
    scope: &RetentionManageScope,
    digest: &str,
    generation: Generation,
    previous: Option<Generation>,
    seq: u64,
    rollback: bool,
) -> DurableRecord {
    let timestamp = now_millis();
    let object = write::aggregate(generation.0);
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: "system".into(),
        idempotency_key: key.into(),
        request_digest: Some(digest.into()),
        hook_stamp: None,
        operation: {
            let activation = RetentionActivation {
                previous,
                current: generation,
                commit_seq: CommitSeq(seq),
                verified_through: CommitSeq(seq),
            };
            if rollback {
                IntegrationOperation::RollbackRetentionGeneration { activation }
            } else {
                IntegrationOperation::ActivateRetentionGeneration { activation }
            }
        },
        audit: AuditEvent {
            id: crate::engine::resource_id("system", "audit"),
            tenant_id: "system".into(),
            action: (if rollback {
                "retention.generation.rollback"
            } else {
                "retention.generation.activate"
            })
            .into(),
            subject: scope.subject().into(),
            object_ids: vec![object.clone()],
            outcome: "committed".into(),
            timestamp,
            commit_seq: seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: crate::engine::resource_id("system", "outbox"),
            tenant_id: "system".into(),
            event_type: (if rollback {
                "retention.generation.rolled_back"
            } else {
                "retention.generation.activated"
            })
            .into(),
            aggregate_id: object,
            commit_seq: seq,
            created_at: timestamp,
            hook: None,
        }),
    }))
}
