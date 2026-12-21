use super::*;
fn invalid() -> Error {
    corrupt_message("knowledge batch WAL envelope is inconsistent")
}
fn digest_error(error: Error) -> Error {
    match error {
        Error::DeadlineExceeded => Error::DeadlineExceeded,
        _ => invalid(),
    }
}
pub(super) fn validate(record: &IntegrationRecord, deadline: Deadline) -> Result<()> {
    let IntegrationOperation::IngestObservationBatch { publication: p } = &record.operation else {
        return Err(invalid());
    };
    let r = &p.receipt;
    preparation::validate_original_receipt(
        &record.tenant_id,
        &r.batch_key,
        r,
        record.commit_seq,
        deadline,
    )?;
    if record.format_version != 1
        || record.commit_seq != r.commit_seq
        || record.idempotency_key != transaction_key(&record.tenant_id, &r.batch_key)
        || record.request_digest.as_deref() != Some(r.transaction_digest.as_str())
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.subject != p.actor
        || record.audit.action != "knowledge.ingest_batch"
        || record.outbox.is_some()
        || record.hook_stamp.is_some()
        || record.audit.hook.is_some()
        || p.observations.len() > preparation::MAX_BATCH_ITEMS
        || p.resources.len() > preparation::MAX_BATCH_RESOURCES
        || p.observations.len() != r.items.len()
        || p.resources.len() != r.resources.len()
        || !record
            .audit
            .object_ids
            .iter()
            .map(String::as_str)
            .eq(r.items.iter().map(|i| i.external_observation_id.as_str()))
        || preparation::durable::request_digest(p, deadline).map_err(digest_error)?
            != r.request_digest
        || preparation::durable::projection_digest(&p.resources, deadline).map_err(digest_error)?
            != r.projection_digest
    {
        return Err(invalid());
    }
    let mut keys = BTreeSet::new();
    let mut audits = BTreeSet::new();
    let mut evidences = BTreeSet::new();
    audits.insert(record.audit.id.as_str());
    for (child, response) in p.observations.iter().zip(&r.items) {
        check(deadline)?;
        let o = &child.observation;
        observation_quarantine::validate_observation_shape(o)?;
        if child.format_version != 1
            || !child.supported_format_pair()
            || child.audit.hook.is_some()
            || child.commit_seq != record.commit_seq
            || child.committed_at != record.committed_at
            || o.created_at != record.committed_at
            || o.commit_seq != record.commit_seq
            || o.tenant_id != record.tenant_id
            || o.id != response.external_observation_id
            || o.status != response.status
            || child.audit.id != response.trace_id
            || child.audit.commit_seq != record.commit_seq
            || child.audit.tenant_id != record.tenant_id
            || child.audit.subject != p.actor
            || child.audit.timestamp != record.committed_at
            || child.audit.action != "knowledge.ingest"
            || child.audit.object_ids != [o.id.clone()]
            || response.violations != o.violations
            || !keys.insert(o.idempotency_key.as_str())
            || !audits.insert(child.audit.id.as_str())
            || reserved_key(&o.idempotency_key)
            || o.idempotency_key
                .starts_with(observation_quarantine::internal_idempotency_prefix())
            || o.violations.iter().any(|v| {
                v.reason_code.starts_with("INVALID_") || v.reason_code.starts_with("LIMIT_")
            })
        {
            return Err(invalid());
        }
        match (&child.evidence, &child.claim, &child.outbox) {
            (None, None, None) if o.status == ObservationStatus::ReviewRequired => {}
            (Some(e), Some(c), Some(out)) if o.status == ObservationStatus::Committed => {
                let i = &o.input;
                artifact_evidence::validate_transaction_binding(o, e)?;
                if e.tenant_id != record.tenant_id
                    || e.commit_seq != record.commit_seq
                    || !evidences.insert(e.id.as_str())
                    || e.trust != i.evidence.trust
                    || e.artifact_uri != i.evidence.artifact_uri
                    || e.locator != i.evidence.locator
                    || e.content_hash != i.evidence.content_hash
                    || c.id != response.claim_ids[0]
                    || c.tenant_id != record.tenant_id
                    || c.observation_id != o.id
                    || c.status != ClaimStatus::Verified
                    || c.subject != i.subject
                    || c.predicate != i.predicate
                    || c.object != i.object
                    || c.confidence != i.confidence
                    || c.valid_from != i.valid_from
                    || c.valid_to != i.valid_to
                    || c.text != i.text
                    || c.embedding != i.embedding
                    || c.attributes != i.attributes
                    || c.system_from != record.commit_seq
                    || c.system_to.is_some()
                    || c.superseded_by.is_some()
                    || c.evidence_ids != [e.id.clone()]
                    || out.tenant_id != record.tenant_id
                    || out.commit_seq != record.commit_seq
                    || out.created_at != record.committed_at
                    || out.aggregate_id != c.id
                    || out.event_type != "claim.verified"
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
    }
    keys.clear();
    for (resource, response) in p.resources.iter().zip(&r.resources) {
        check(deadline)?;
        let o = &resource.object;
        if !keys.insert(resource.idempotency_key.as_str())
            || reserved_key(&resource.idempotency_key)
            || !matches!(o.payload, ResourcePayload::Resource { .. })
            || o.tenant_id != record.tenant_id
            || o.deleted
            || o.system_to.is_some()
            || o.system_from != response.commit_seq
            || o.id != response.id
            || o.version != response.version
            || (resource.alias_created && response.trace_id != record.audit.id)
            || (!resource.alias_created && resource.created)
            || resource.created == response.idempotent_replay
            || (resource.created
                && (resource.expected_version.unwrap_or(0).checked_add(1) != Some(o.version)
                    || o.system_from != record.commit_seq))
            || matches!(resource.expected_version, Some(0))
            || (!resource.created && resource.expected_version.is_some())
            || (!resource.created && o.system_from >= record.commit_seq)
        {
            return Err(invalid());
        }
        o.payload
            .validate_persisted()
            .map_err(integration_corruption)?;
        validate_resource_valid_time(&o.attributes).map_err(as_corruption)?;
    }
    Ok(())
}
