//! Shared replay records; existing named test paths stay unchanged.
use super::*;

pub(super) fn management_record(seq: u64) -> DurableRecord {
    let timestamp = i64::try_from(seq).unwrap();
    DurableRecord::Management(Box::new(ManagementRecord {
        format_version: 1,
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: "tenant-a".into(),
        idempotency_key: format!("replay-{seq}"),
        operation: ManagementOperation::ActivateShapeSet {
            shape_set_id: "shape-a".into(),
            generation: 1,
            expected_active_generation: None,
        },
        audit: AuditEvent {
            id: format!("audit:{seq}"),
            tenant_id: "tenant-a".into(),
            action: "shape.activate".into(),
            subject: "test".into(),
            object_ids: vec!["shape-a".into()],
            outcome: "ok".into(),
            timestamp,
            commit_seq: seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: format!("outbox:{seq}"),
            tenant_id: "tenant-a".into(),
            event_type: "shape.activate".into(),
            aggregate_id: "shape-a".into(),
            commit_seq: seq,
            created_at: timestamp,
            hook: None,
        },
    }))
}

pub(super) fn context_registration_record(seq: u64) -> DurableRecord {
    let document = serde_json::json!({
        "@context": {"name": "https://schema.example/name"}
    });
    let compiled = cognivium_semantic::compile_context(
        &document,
        cognivium_semantic::SemanticLimits::default(),
    )
    .unwrap();
    let digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    let mut durable = management_record(seq);
    let DurableRecord::Management(record) = &mut durable else {
        unreachable!()
    };
    record.operation = ManagementOperation::RegisterContext {
        context: ContextRecord {
            context_id: "context-a".into(),
            tenant_id: "tenant-a".into(),
            content_hash: digest.clone(),
            document,
            compiled_digest: digest.clone(),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation: seq,
            registered_at: i64::try_from(seq).unwrap(),
            active: true,
        },
    };
    record.audit.action = "context.register".into();
    record.audit.object_ids = vec!["context-a".into(), digest.clone()];
    record.audit.outcome = "committed".into();
    record.outbox.event_type = "context.registered".into();
    record.outbox.aggregate_id = digest;
    durable
}

pub(super) fn named_context_registration_record(seq: u64, context_id: &str) -> DurableRecord {
    let mut durable = context_registration_record(seq);
    let DurableRecord::Management(record) = &mut durable else {
        unreachable!()
    };
    let ManagementOperation::RegisterContext { context } = &mut record.operation else {
        unreachable!()
    };
    context.context_id = context_id.into();
    record.audit.object_ids[0] = context.context_id.clone();
    durable
}
