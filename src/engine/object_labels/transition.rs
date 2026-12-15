use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

pub(in crate::engine) struct PreparedLabelTransition {
    pub update: PreparedUpdate,
    _ownership: MemoryReservation,
}
impl PreparedLabelTransition {
    pub(super) fn new(update: PreparedUpdate, ownership: MemoryReservation) -> Self {
        Self {
            update,
            _ownership: ownership,
        }
    }
}
impl std::fmt::Debug for PreparedLabelTransition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedLabelTransition")
            .finish_non_exhaustive()
    }
}
pub(super) fn request(app: &ObjectLabelApplication) -> ObjectLabelUpdateRequest {
    ObjectLabelUpdateRequest {
        target: app.value.target.clone(),
        expected_object_version: app.value.object_version,
        expected_object_commit: app.value.object_commit,
        expected_revision: app.expected_revision,
        metadata: app.value.metadata.clone(),
        deadline_ms: app.deadline_ms,
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) fn request_digest(
    tenant: &str,
    subject: &str,
    request: &ObjectLabelUpdateRequest,
    identity_generation: u64,
    context: [u8; 32],
    scope: (&Option<String>, &Option<String>, &Option<String>),
    bootstrap: bool,
    constraints: &ObjectLabelConstraints,
) -> Result<String> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(
        &mut sink,
        &(
            "cognivium.object-label.request.v1",
            tenant,
            subject,
            request,
            identity_generation,
            context,
            scope,
            bootstrap,
            constraints,
        ),
    )?;
    Ok(blake3::Hash::from_bytes(sink.finish().0)
        .to_hex()
        .to_string())
}
pub(in crate::engine) fn fingerprint(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut sink, record)?;
    let (digest, size) = sink.finish();
    if size > MAX_RECORD_BYTES as u64 {
        return Err(corrupt_message("label record exceeds its bound"));
    }
    Ok(digest)
}
pub(in crate::engine) fn prepare_transition(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<PreparedLabelTransition> {
    let ownership = reserve(memory)?;
    let IntegrationOperation::UpdateObjectLabels { application: app } = &record.operation else {
        return Err(corrupt_message("not a label operation"));
    };
    body::validate_request(&request(app))?;
    // A durable operation's original request duration is body data, not a new
    // recovery timeout. The live coordinator retains its original absolute deadline.
    let deadline = Deadline::after(Duration::from_secs(30));
    let value = body::canonical(&app.value)?;
    let aggregate = identity(&record.tenant_id, &app.value.target)?;
    let expected_digest = request_digest(
        &record.tenant_id,
        &record.audit.subject,
        &request(app),
        app.identity_generation,
        app.context_digest,
        (
            &app.request_agent,
            &app.request_purpose,
            &app.request_workspace,
        ),
        app.bootstrap_authority,
        &app.constraints,
    )?;
    app.constraints.validate()?;
    if !app.constraints.permits_target(&app.value.target)
        || !app.constraints.permits_metadata(&app.value.metadata)
    {
        return Err(corrupt_message("label durable capability scope differs"));
    }
    if record.format_version != 1
        || app.value.tenant != record.tenant_id
        || app.value.commit_seq != record.commit_seq
        || record.commit_seq <= app.predecessor.commit_seq
        || app.predecessor.generation == 0
        || app.predecessor.digest == [0; 32]
        || app.predecessor.labels_root == [0; 32]
        || app.predecessor.commit_seq == 0
        || app.identity_generation == 0
        || app.context_digest == [0; 32]
        || app.policy_generation == 0
        || app.policy_digest == [0; 32]
        || !body::valid(&record.audit.subject)
        || !body::valid(&record.tenant_id)
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || record.idempotency_key.trim() != record.idempotency_key
        || record.idempotency_key.chars().any(char::is_control)
        || [
            &app.request_agent,
            &app.request_purpose,
            &app.request_workspace,
        ]
        .into_iter()
        .flatten()
        .any(|x| !body::valid(x))
        || record.request_digest.as_deref() != Some(expected_digest.as_str())
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.action != "security.labels.update"
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.object_ids != [aggregate.clone()]
        || record.outbox.as_ref().is_none_or(|o| {
            o.id.is_empty()
                || o.tenant_id != record.tenant_id
                || o.commit_seq != record.commit_seq
                || o.aggregate_id != aggregate
                || o.event_type != "security.labels.changed"
                || o.created_at != record.committed_at
        })
        || app.proof.len() > cognivium_authenticated_map::MAXIMUM_PROOF_NODES
        || app.proof.iter().any(|x| x.len() > 22_000)
        || app.proof.iter().map(String::len).sum::<usize>() > 64 * 1024
    {
        return Err(corrupt_message("trusted label durable envelope is invalid"));
    }
    fingerprint(record)?;
    let mut nodes = Vec::new();
    for encoded in &app.proof {
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| corrupt_message("label proof encoding is invalid"))?;
        if URL_SAFE_NO_PAD.encode(&bytes) != *encoded {
            return Err(corrupt_message("label proof encoding is not canonical"));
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
    let old = proof
        .value()
        .map(|bytes| body::decode(bytes, &record.tenant_id, &app.value.target))
        .transpose()?;
    if old
        .as_ref()
        .is_some_and(|v| !app.constraints.permits_metadata(&v.metadata))
    {
        return Err(corrupt_message(
            "label predecessor is outside durable capability scope",
        ));
    }
    if app.expected_revision != old.as_ref().map(|x| x.revision)
        || app.value.revision
            != old
                .as_ref()
                .map_or(0, |x| x.revision)
                .checked_add(1)
                .ok_or_else(|| corrupt_message("label revision exhausted"))?
        || old
            .as_ref()
            .is_some_and(|x| x.commit_seq >= record.commit_seq)
        || (old.is_none() && (!app.bootstrap_authority || app.request_workspace.is_some()))
        || app.request_workspace.as_ref().is_some_and(|w| {
            old.as_ref().and_then(|x| x.metadata.workspace.as_ref()) != Some(w)
                || app.value.metadata.workspace.as_ref() != Some(w)
        })
    {
        return Err(corrupt_message(
            "trusted label revision or scope predecessor differs",
        ));
    }
    let update = proof
        .prepare_update(&value, memory, &mut work)
        .map_err(map_error)?;
    Ok(PreparedLabelTransition::new(update, ownership))
}
pub(in crate::engine) fn append_nodes(
    record: &IntegrationRecord,
    authority: &dyn authority::AuthorityReadSnapshot,
    memory: &SharedMemoryBudget,
    mutations: &mut Vec<Mutation>,
) -> Result<()> {
    let IntegrationOperation::UpdateObjectLabels { application: app } = &record.operation else {
        return Err(corrupt_message("not a label projection"));
    };
    let deadline = Deadline::after(Duration::from_secs(30));
    let actual = authority.object_identity(
        &record.tenant_id,
        app.value.target.kind,
        &app.value.target.id,
        deadline,
    )?;
    if actual.version != app.value.object_version || actual.commit_seq != app.value.object_commit {
        return Err(corrupt_message(
            "label target does not match current kind identity",
        ));
    }
    let transition = prepare_transition(record, memory)?;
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
