//! Format-2 first creation: one business object, one trusted label root update.
use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;

const MAX_ATOMIC_RECORD_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Serialize)]
struct OriginalResourceRequest<'a> {
    id: Option<&'a str>,
    payload: &'a ResourcePayload,
    attributes: &'a std::collections::BTreeMap<String, serde_json::Value>,
    expected_version: Option<u64>,
}

fn parts(record: &IntegrationRecord) -> Result<(&ResourceObject, &AtomicCreateApplication)> {
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        ..
    } = &record.operation
    else {
        return Err(corrupt_message("not an atomic creation record"));
    };
    Ok((object, application))
}

pub(in crate::engine) fn fingerprint(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut sink, record)?;
    let (digest, size) = sink.finish();
    if size > MAX_ATOMIC_RECORD_BYTES {
        return Err(corrupt_message("atomic creation record exceeds 4 MiB"));
    }
    Ok(digest)
}

fn expected_request_digest(
    record: &IntegrationRecord,
    object: &ResourceObject,
    app: &AtomicCreateApplication,
) -> Result<String> {
    let restored;
    let payload = match app.resource_list_transformation.as_ref() {
        Some(proof) => {
            restored = resource_hook_transform::restore_original(&object.payload, proof)?;
            &restored
        }
        None => &object.payload,
    };
    let request = OriginalResourceRequest {
        id: (!app.request_id_implicit).then_some(object.id.as_str()),
        payload,
        attributes: &object.attributes,
        expected_version: None,
    };
    authenticated_resource_request_digest(
        AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
        &record.tenant_id,
        &app.request_subject,
        app.identity_generation,
        &app.context_digest,
        &request,
    )
}

pub(in crate::engine) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    let (object, app) = parts(record)?;
    let label_id = identity(&record.tenant_id, &app.value.target)?;
    let kind_matches = matches!(
        (&object.payload, app.value.target.kind),
        (ResourcePayload::Resource { .. }, ObjectKind::Resource)
            | (ResourcePayload::Entity { .. }, ObjectKind::Entity)
            | (ResourcePayload::Artifact { .. }, ObjectKind::Artifact)
            | (ResourcePayload::Chunk { .. }, ObjectKind::Chunk)
    );
    let digest = expected_request_digest(record, object, app)?;
    let expected_format = if app.resource_list_transformation.is_some() {
        6
    } else {
        2
    };
    if record.format_version != expected_format
        || record.commit_seq == 0
        || !kind_matches
        || object.deleted
        || object.version != 1
        || object.system_from != record.commit_seq
        || object.system_to.is_some()
        || object.tenant_id != record.tenant_id
        || object.id != app.value.target.id
        || app.value.tenant != record.tenant_id
        || app.value.object_version != 1
        || app.value.object_commit != record.commit_seq
        || app.value.commit_seq != record.commit_seq
        || app.value.revision != 1
        || app.value.metadata.denied
        || app.value.metadata.owner.as_deref() != Some(app.request_subject.as_str())
        || app.value.metadata.workspace != app.request_workspace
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
        || !body::valid(&record.tenant_id)
        || !body::valid(&object.id)
        || app
            .request_purpose
            .iter()
            .chain(app.request_workspace.iter())
            .any(|value| !body::valid(value))
        || app.proof.len() > cognivium_authenticated_map::MAXIMUM_PROOF_NODES
        || app.proof.iter().any(|node| node.len() > 22_000)
        || app.proof.iter().map(String::len).sum::<usize>() > 64 * 1024
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || record.idempotency_key.trim() != record.idempotency_key
        || record.idempotency_key.chars().any(char::is_control)
        || record.request_digest.as_deref() != Some(digest.as_str())
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.subject != app.request_subject
        || record.audit.action != "resource.create_labeled"
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.object_ids != [object.id.as_str(), label_id.as_str()]
        || record.outbox.as_ref().is_none_or(|event| {
            event.id.is_empty()
                || event.tenant_id != record.tenant_id
                || event.commit_seq != record.commit_seq
                || event.aggregate_id != object.id
                || event.event_type != "resource.changed"
                || event.created_at != record.committed_at
        })
        || match &record.operation {
            IntegrationOperation::CreateLabeledResource {
                security_outbox, ..
            } => {
                security_outbox.id.is_empty()
                    || security_outbox.hook.is_some()
                    || record
                        .outbox
                        .as_ref()
                        .is_some_and(|business| business.id == security_outbox.id)
                    || security_outbox.tenant_id != record.tenant_id
                    || security_outbox.commit_seq != record.commit_seq
                    || security_outbox.aggregate_id != label_id
                    || security_outbox.event_type != "security.labels.changed"
                    || security_outbox.created_at != record.committed_at
            }
            _ => true,
        }
    {
        return Err(corrupt_message("atomic creation durable envelope differs"));
    }
    body::canonical_created(&app.value)?;
    fingerprint(record)?;
    Ok(())
}

pub(in crate::engine) fn prepare_created_transition(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<PreparedLabelTransition> {
    validate_envelope(record)?;
    let (_, app) = parts(record)?;
    let ownership = reserve(memory)?;
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut nodes = Vec::new();
    for encoded in &app.proof {
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| corrupt_message("atomic creation proof encoding differs"))?;
        if URL_SAFE_NO_PAD.encode(&bytes) != *encoded {
            return Err(corrupt_message("atomic creation proof is not canonical"));
        }
        nodes.push(bytes);
    }
    let mut work = work(deadline);
    let proof = AuthenticatedProof::from_nodes(
        app.predecessor.labels_root,
        label_key(&record.tenant_id, &app.value.target)?,
        &nodes,
        memory,
        &mut work,
    )
    .map_err(map_error)?;
    if proof.value().is_some() {
        return Err(corrupt_message("atomic creation label already existed"));
    }
    let value = body::canonical_created(&app.value)?;
    let update = proof
        .prepare_update(&value, memory, &mut work)
        .map_err(map_error)?;
    Ok(PreparedLabelTransition::new(update, ownership))
}

pub(in crate::engine) fn append_created_nodes(
    record: &IntegrationRecord,
    authority: &dyn authority::AuthorityReadSnapshot,
    memory: &SharedMemoryBudget,
    mutations: &mut Vec<Mutation>,
) -> Result<()> {
    let (object, app) = parts(record)?;
    let deadline = Deadline::after(Duration::from_secs(30));
    match authority.object_identity(
        &record.tenant_id,
        app.value.target.kind,
        &object.id,
        deadline,
    ) {
        Err(Error::NotFound) => {}
        Ok(_) => {
            return Err(corrupt_message(
                "atomic creation identity existed in history",
            ));
        }
        Err(error) => return Err(error),
    }
    match authority.resource_version(&record.tenant_id, &object.id) {
        Err(Error::NotFound) => {}
        Ok(_) => return Err(corrupt_message("atomic creation resource already existed")),
        Err(error) => return Err(error),
    }
    let transition = prepare_created_transition(record, memory)?;
    let mut work = work(deadline);
    let nodes = cognivium_authenticated_map_storage::PreparedNodeBatch::new(
        &transition.update,
        memory,
        &mut work,
    )
    .map_err(map_error)?;
    mutations.extend(nodes.batch().mutations.iter().cloned());
    check_deadline(deadline)
}
