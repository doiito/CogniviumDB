//! Validate immutable persisted responses before exposing an ingest replay.
use super::*;

/// Metadata only: do not reconstruct or copy the full batch request for a
/// project/target check. Raw admission precedes canonical object-key scratch.
pub(crate) fn context_digest(
    context: &ObservationBatchContext,
    deadline: Deadline,
) -> Result<String> {
    if context.binding.is_empty()
        || context.actor.trim().is_empty()
        || context.actor.len() > 1024
        || context.reason.trim().is_empty()
        || context.reason.len() > 4096
    {
        return Err(Error::InvalidInput(
            "batch receipt context is missing or oversized".into(),
        ));
    }
    let mut nodes = 0;
    for value in context.binding.values() {
        json_shape(value, &mut nodes, deadline)?;
    }
    let domain = b"cognivium.knowledge-batch.receipt-context.v1\0";
    digest(
        domain,
        context,
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    digest(
        domain,
        &(
            CanonicalAttributes(&context.binding),
            &context.actor,
            &context.reason,
        ),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )
}

fn corrupt() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "knowledge batch receipt identity, digest or original outcome is invalid".into(),
    }
}

fn valid_id(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= MAX_IDENTIFIER_BYTES
}

/// Checks a stored original receipt, before a caller sets its transient replay
/// flag. `snapshot_seq` is the actual captured durable storage head, not an
/// arbitrary unbounded client-provided maximum. Absence/recovery decisions are
/// deliberately left to the authority implementation, never guessed here.
pub fn validate_original_receipt(
    tenant: &str,
    key: &str,
    receipt: &ObservationBatchReceipt,
    snapshot_seq: u64,
    deadline: Deadline,
) -> Result<()> {
    identity(tenant, key)?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    if receipt.format_version != 1
        || receipt.tenant_id != tenant
        || receipt.batch_key != key
        || receipt.commit_seq == 0
        || receipt.commit_seq > snapshot_seq
        || receipt.idempotent_replay
        || transaction_digest(&receipt.request_digest, &receipt.projection_digest)
            .map_err(|_| corrupt())?
            != receipt.transaction_digest
    {
        return Err(corrupt());
    }
    // Admit the whole encoded receipt before allocating ID comparison scratch.
    // This keeps the existing native WAL frame limit; it does not grant a new
    // per-element allowance or materialize another JSON copy of the payload.
    digest(
        TRANSACTION_DOMAIN,
        receipt,
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    let status = match receipt.disposition {
        ObservationBatchDisposition::Committed => ObservationStatus::Committed,
        ObservationBatchDisposition::ReviewRequired => ObservationStatus::ReviewRequired,
    };
    let mut observations = BTreeSet::new();
    let mut claims = BTreeSet::new();
    for item in &receipt.items {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if item.status != status
            || item.commit_seq != receipt.commit_seq
            || item.idempotent_replay
            || !valid_id(&item.external_observation_id)
            || !valid_id(&item.trace_id)
            || item.claim_ids.len() != usize::from(status == ObservationStatus::Committed)
            || !observations.insert(item.external_observation_id.as_str())
        {
            return Err(corrupt());
        }
        for claim in &item.claim_ids {
            if !valid_id(claim) || !claims.insert(claim.as_str()) {
                return Err(corrupt());
            }
        }
    }
    let mut resources = BTreeSet::new();
    for resource in &receipt.resources {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        // A create-or-exact-content projection can reuse a pre-existing native
        // Resource. Its original version/sequence/trace must not be rewritten
        // to pretend that it was newly created by this batch.
        if !valid_id(&resource.id)
            || !valid_id(&resource.trace_id)
            || resource.version == 0
            || resource.commit_seq == 0
            || resource.commit_seq > receipt.commit_seq
            || !resources.insert(resource.id.as_str())
        {
            return Err(corrupt());
        }
    }
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

/// Replays run a pure projection factory against these ORIGINAL planned IDs
/// and statuses. Current observation promotion/deletion is not consulted.
pub fn original_preview(
    tenant: &str,
    key: &str,
    receipt: &ObservationBatchReceipt,
    snapshot_seq: u64,
    deadline: Deadline,
) -> Result<ObservationBatchPreview> {
    validate_original_receipt(tenant, key, receipt, snapshot_seq, deadline)?;
    let preview = ObservationBatchPreview {
        tenant_id: receipt.tenant_id.clone(),
        batch_key: receipt.batch_key.clone(),
        request_digest: receipt.request_digest.clone(),
        commit_seq: receipt.commit_seq,
        items: receipt.items.clone(),
    };
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(preview)
}
