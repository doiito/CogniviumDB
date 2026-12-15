//! Bounded replay validation for authenticated resource updates and deletes.
use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

pub(in crate::engine) struct PreparedResourceWriteAuthorization {
    pub(in crate::engine) fingerprint: [u8; 32],
    _proof: AuthenticatedProof,
}

impl std::fmt::Debug for PreparedResourceWriteAuthorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedResourceWriteAuthorization")
            .finish_non_exhaustive()
    }
}

pub(in crate::engine) fn fingerprint(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut sink, record)?;
    let (digest, bytes) = sink.finish();
    if bytes > 4 * 1024 * 1024 {
        return Err(corrupt_message(
            "authorized resource record exceeds its durable boundary",
        ));
    }
    Ok(digest)
}

pub(in crate::engine) fn prepare(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<PreparedResourceWriteAuthorization> {
    let IntegrationOperation::WriteAuthorizedResource {
        object,
        authorization: app,
    } = &record.operation
    else {
        return Err(corrupt_message("unexpected authorized resource operation"));
    };
    let deleting = object.deleted;
    let expected_digest = if deleting {
        if app.resource_list_transformation.is_some() {
            return Err(corrupt_message(
                "authorized deletion carries a Resource Hook transformation",
            ));
        }
        let reason = app
            .request_reason
            .as_ref()
            .ok_or_else(|| corrupt_message("authorized deletion lacks its request reason"))?;
        authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_DELETE_DIGEST_DOMAIN,
            &record.tenant_id,
            &app.request_subject,
            app.identity_generation,
            &app.context_digest,
            &(
                object.id.as_str(),
                DeleteRequest {
                    expected_version: app.expected_object_version,
                    reason: reason.clone(),
                },
            ),
        )?
    } else {
        if app.request_reason.is_some() {
            return Err(corrupt_message(
                "authorized update unexpectedly contains a deletion reason",
            ));
        }
        let payload = match app.resource_list_transformation.as_ref() {
            Some(proof) => resource_hook_transform::restore_original(&object.payload, proof)?,
            None => object.payload.clone(),
        };
        authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
            &record.tenant_id,
            &app.request_subject,
            app.identity_generation,
            &app.context_digest,
            &ResourceWriteRequest {
                id: Some(object.id.clone()),
                payload,
                attributes: object.attributes.clone(),
                expected_version: Some(app.expected_object_version),
            },
        )?
    };
    let action = if deleting {
        "resource.delete"
    } else {
        "resource.upsert"
    };
    let event = if deleting {
        "resource.deleted"
    } else {
        "resource.changed"
    };
    let expected_format = if app.resource_list_transformation.is_some() {
        6
    } else {
        2
    };
    if record.format_version != expected_format
        || record.commit_seq == 0
        || !body::valid(&record.tenant_id)
        || !body::valid(&object.id)
        || object.tenant_id != record.tenant_id
        || app.target.id != object.id
        || !matches!(
            (&object.payload, app.target.kind),
            (ResourcePayload::Resource { .. }, ObjectKind::Resource)
                | (ResourcePayload::Entity { .. }, ObjectKind::Entity)
                | (ResourcePayload::Artifact { .. }, ObjectKind::Artifact)
                | (ResourcePayload::Chunk { .. }, ObjectKind::Chunk)
        )
        || app.expected_object_version == 0
        || app.expected_object_commit == 0
        || app.expected_object_version > app.expected_object_commit
        || object.version
            != app.expected_object_version.checked_add(1).ok_or_else(|| {
                corrupt_message("authorized resource predecessor version exhausted")
            })?
        || object.system_from != record.commit_seq
        || object.system_to.is_some()
        || app.expected_object_commit >= record.commit_seq
        || app.expected_label_revision == 0
        || app.expected_label_commit == 0
        || app.expected_label_commit >= record.commit_seq
        || app.predecessor.generation == 0
        || app.predecessor.digest == [0; 32]
        || app.predecessor.labels_root == [0; 32]
        || app.predecessor.commit_seq == 0
        || app.predecessor.commit_seq >= record.commit_seq
        || app.policy_generation == 0
        || app.policy_digest == [0; 32]
        || app.identity_generation == 0
        || app.context_digest == [0; 32]
        || !body::valid(&app.request_subject)
        || [&app.request_purpose, &app.request_workspace]
            .into_iter()
            .flatten()
            .any(|value| !body::valid(value))
        || app
            .request_reason
            .as_ref()
            .is_some_and(|reason| reason.len() > 64 * 1024)
        || record.request_digest.as_deref() != Some(expected_digest.as_str())
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || record.idempotency_key.trim() != record.idempotency_key
        || record.idempotency_key.chars().any(char::is_control)
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.action != action
        || record.audit.subject != app.request_subject
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.object_ids != [object.id.clone()]
        || record.outbox.as_ref().is_none_or(|outbox| {
            outbox.id.is_empty()
                || outbox.tenant_id != record.tenant_id
                || outbox.commit_seq != record.commit_seq
                || outbox.aggregate_id != object.id
                || outbox.event_type != event
                || outbox.created_at != record.committed_at
        })
        || app.proof.len() > cognivium_authenticated_map::MAXIMUM_PROOF_NODES
        || app.proof.iter().any(|node| node.len() > 22_000)
        || app.proof.iter().map(String::len).sum::<usize>() > 64 * 1024
    {
        return Err(corrupt_message(
            "authorized resource durable envelope is invalid",
        ));
    }
    let mut nodes = Vec::new();
    for encoded in &app.proof {
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| corrupt_message("resource authorization proof encoding is invalid"))?;
        if URL_SAFE_NO_PAD.encode(&bytes) != *encoded {
            return Err(corrupt_message(
                "resource authorization proof encoding is not canonical",
            ));
        }
        nodes.push(bytes);
    }
    let mut budget = work(Deadline::after(Duration::from_secs(30)));
    let proof = AuthenticatedProof::from_nodes(
        app.predecessor.labels_root,
        label_key(&record.tenant_id, &app.target)?,
        &nodes,
        memory,
        &mut budget,
    )
    .map_err(map_error)?;
    let labels = proof
        .value()
        .map(|bytes| body::decode(bytes, &record.tenant_id, &app.target))
        .transpose()?
        .ok_or_else(|| corrupt_message("authorized resource has no trusted labels"))?;
    if labels.revision != app.expected_label_revision
        || labels.commit_seq != app.expected_label_commit
        || labels.object_version > app.expected_object_version
        || labels.object_commit > app.expected_object_commit
        || labels.metadata.denied
        || labels.metadata.workspace != app.request_workspace
    {
        return Err(corrupt_message(
            "authorized resource label predecessor differs",
        ));
    }
    Ok(PreparedResourceWriteAuthorization {
        fingerprint: fingerprint(record)?,
        _proof: proof,
    })
}
