use super::catalog::Watermark;
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_policy::{MAXIMUM_POLICY_BYTES, PolicySnapshot};

pub(super) fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

pub(super) fn valid_auxiliary(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

pub(super) fn reserve(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    if bytes == 0 || bytes > MAXIMUM_POLICY_BYTES {
        return Err(Error::InvalidInput(
            "object-policy document exceeds its byte boundary".into(),
        ));
    }
    // Logical allocation envelope, not allocator RSS: durable point/body and
    // transient decoder/canonical/config copies; held through the owning lease.
    let shape = bytes
        .checked_mul(64)
        .and_then(|n| n.checked_add(6 * 1024 * 1024))
        .ok_or_else(|| Error::InvalidInput("object-policy allocation shape overflow".into()))?;
    memory.reserve(shape).map_err(memory_error)
}

pub(super) fn memory_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(error.to_string())
    }
}

pub(super) fn valid_digest(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && digest.value.bytes().any(|b| b != b'0')
}

pub(super) fn request_digest(
    tenant: &str,
    subject: &str,
    p: &ObjectPolicyPublication,
) -> Result<String> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(
            "cognivium.object-policy.publish.v1",
            tenant,
            subject,
            p.expected_generation,
            p.generation,
            &p.digest,
            p.identity_generation,
            &p.context_digest,
            p.bootstrap_authority,
            &p.request_agent,
            &p.request_purpose,
            &p.request_workspace,
        ),
    )?;
    Ok(Digest::from_blake3_bytes(writer.finish().0).value)
}

pub(super) fn record_fingerprint(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(writer.finish().0)
}

pub(super) fn validate_envelope(
    record: &IntegrationRecord,
    snapshot: &PolicySnapshot,
) -> Result<Watermark> {
    let p = record
        .operation
        .policy_publication()
        .ok_or_else(|| corrupt_message("unexpected object-policy operation"))?;
    let id = identity(&record.tenant_id);
    if record.format_version != 1
        || record.commit_seq == 0
        || !valid_identity(&record.tenant_id)
        || snapshot.tenant() != record.tenant_id
        || snapshot.generation() != p.generation
        || p.digest != Digest::from_blake3_bytes(snapshot.digest())
        || !valid_digest(&p.context_digest)
        || p.identity_generation == 0
        || [&p.request_agent, &p.request_purpose, &p.request_workspace]
            .into_iter()
            .flatten()
            .any(|v| !valid_identity(v))
        || p.expected_generation
            .is_some_and(|g| g == 0 || g >= p.generation)
        || !valid_identity(&record.audit.subject)
        || !valid_auxiliary(&record.audit.id)
        || !valid_auxiliary(&record.idempotency_key)
        || record.request_digest.as_deref()
            != Some(request_digest(&record.tenant_id, &record.audit.subject, p)?.as_str())
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.action != "security.policy.publish"
        || record.audit.outcome != "committed"
        || record.audit.object_ids != [id.clone()]
        || record.audit.timestamp != record.committed_at
        || record.outbox.as_ref().is_none_or(|o| {
            !valid_auxiliary(&o.id)
                || o.tenant_id != record.tenant_id
                || o.commit_seq != record.commit_seq
                || o.aggregate_id != id
                || o.event_type != "security.policy.published"
                || o.created_at != record.committed_at
        })
    {
        return Err(corrupt_message(
            "object-policy durable envelope disagrees with its compiled source",
        ));
    }
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    let (record_fingerprint, record_bytes) = writer.finish();
    let record_bytes = usize::try_from(record_bytes)
        .map_err(|_| corrupt_message("policy record size exceeds address space"))?;
    if record_bytes > MAXIMUM_DURABLE_POINT_BYTES {
        return Err(corrupt_message(
            "policy record exceeds durable point boundary",
        ));
    }
    Ok(Watermark {
        generation: p.generation,
        commit_seq: record.commit_seq,
        digest: snapshot.digest(),
        creation_defaults_digest: snapshot.creation_defaults_digest(),
        source_bytes: p.document.len(),
        record_bytes,
        record_fingerprint,
    })
}

pub(super) fn validate_record(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<(Watermark, MemoryReservation)> {
    let publication = record
        .operation
        .policy_publication()
        .ok_or_else(|| corrupt_message("unexpected object-policy operation"))?;
    let owned = reserve(memory, publication.document.len())?;
    let snapshot = PolicySnapshot::from_json(publication.document.as_bytes())
        .map_err(|_| corrupt_message("durable object-policy source is invalid"))?;
    Ok((validate_envelope(record, &snapshot)?, owned))
}

pub(in crate::engine) fn prepare_admission(
    catalog: &PolicyCatalog,
    record: &IntegrationRecord,
) -> Result<Option<SecurityAdmission>> {
    if record.operation.is_security_transaction() {
        catalog.prepare_security(record).map(Some)
    } else {
        Ok(None)
    }
}
