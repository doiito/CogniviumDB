//! Durable Hook signing-authority transitions. Rule execution remains in
//! `hook_rules`; this module owns the format-14 security envelope.
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    MAX_TRUST_TRANSITION_BYTES, PreparedTrustTransition, TrustTransitionDocument,
};

pub(super) fn identity(tenant: &str) -> String {
    format!("hook-trust:{}", blake3::hash(tenant.as_bytes()).to_hex())
}

pub(super) fn validate_change(
    change: &HookTrustTransitionChange,
) -> Result<TrustTransitionDocument> {
    if change.document.is_empty() || change.document.len() > MAX_TRUST_TRANSITION_BYTES {
        return Err(Error::InvalidInput(
            "Hook trust transition document length is invalid".into(),
        ));
    }
    decode_signature(&change.previous_signature_base64)
        .ok_or_else(|| Error::InvalidInput("previous Hook trust signature is invalid".into()))?;
    decode_signature(&change.next_signature_base64)
        .ok_or_else(|| Error::InvalidInput("next Hook trust signature is invalid".into()))?;
    serde_json::from_str(&change.document)
        .map_err(|_| Error::InvalidInput("Hook trust transition JSON is invalid".into()))
}

pub(super) fn change_bytes(change: &HookTrustTransitionChange) -> Result<usize> {
    change
        .document
        .len()
        .checked_add(change.previous_signature_base64.len())
        .and_then(|bytes| bytes.checked_add(change.next_signature_base64.len()))
        .and_then(|bytes| bytes.checked_add(1024))
        .ok_or_else(|| Error::InvalidInput("Hook trust transition length overflow".into()))
}

pub(super) fn prepare_online(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<PreparedTrustTransition>> {
    prepare(state, record, false)
}

pub(super) fn prepare_replay(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<PreparedTrustTransition>> {
    prepare(state, record, true)
}

fn prepare(
    state: &State,
    record: &IntegrationRecord,
    replay: bool,
) -> Result<Option<PreparedTrustTransition>> {
    let IntegrationOperation::RotateHookTrust { change } = &record.operation else {
        return Ok(None);
    };
    validate_envelope(record)?;
    let previous = decode_signature(&change.previous_signature_base64)
        .ok_or_else(|| corrupt_message("previous Hook trust signature encoding is invalid"))?;
    let next = decode_signature(&change.next_signature_base64)
        .ok_or_else(|| corrupt_message("next Hook trust signature encoding is invalid"))?;
    let prepared = if replay {
        state.hooks.prepare_trust_transition_for_replay(
            change.document.as_bytes(),
            &previous,
            &next,
            &record.tenant_id,
        )
    } else {
        state.hooks.prepare_trust_transition(
            change.document.as_bytes(),
            &previous,
            &next,
            &record.tenant_id,
        )
    };
    prepared.map(Some).map_err(|error| {
        if replay {
            corrupt_message("Hook trust transition does not match durable authority")
        } else {
            hook_rules::admission_error(error)
        }
    })
}

pub(super) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    let IntegrationOperation::RotateHookTrust { .. } = &record.operation else {
        return Ok(());
    };
    let expected_id = identity(&record.tenant_id);
    let outbox = record
        .outbox
        .as_ref()
        .ok_or_else(|| corrupt_message("Hook trust transition Outbox is missing"))?;
    if !record.supported_format_pair()
        || record.tenant_id.trim().is_empty()
        || record.idempotency_key.trim().is_empty()
        || record.idempotency_key.len() > 512
        || record.committed_at < 0
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "security.hook.trust.rotate"
        || record.audit.subject.trim().is_empty()
        || record.audit.object_ids.as_slice() != [expected_id.as_str()]
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.hook.is_some()
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "security.hook.trust.rotated"
        || outbox.aggregate_id != expected_id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
        || outbox.hook.is_some()
    {
        return Err(corrupt_message(
            "Hook trust transition durable envelope is inconsistent",
        ));
    }
    Ok(())
}

fn decode_signature(value: &str) -> Option<[u8; 64]> {
    if value.len() != 86 {
        return None;
    }
    let decoded = STANDARD_NO_PAD.decode(value.as_bytes()).ok()?;
    let signature: [u8; 64] = decoded.try_into().ok()?;
    (STANDARD_NO_PAD.encode(signature) == value).then_some(signature)
}
