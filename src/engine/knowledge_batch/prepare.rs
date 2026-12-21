use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn observations(
    db: &Database,
    tenant: &str,
    key: &str,
    request: ObservationBatchRequest,
    request_digest: String,
    seq: u64,
    now: i64,
    deadline: Deadline,
) -> Result<ObservationBatchPublication> {
    let mut records = Vec::new();
    let mut responses = Vec::new();
    let status = match request.disposition {
        ObservationBatchDisposition::Committed => ObservationStatus::Committed,
        ObservationBatchDisposition::ReviewRequired => ObservationStatus::ReviewRequired,
    };
    let head = seq - 1;
    let authority =
        authority::LocalAuthoritySnapshot::capture_before(&db.storage, head, head, deadline)?;
    for item in request.items {
        check(deadline)?;
        if reserved_key(&item.idempotency_key)
            || item
                .idempotency_key
                .starts_with(observation_quarantine::internal_idempotency_prefix())
        {
            return Err(Error::InvalidInput(
                "batch item uses a reserved ingest key".into(),
            ));
        }
        {
            let state = indexed_candidates::read_before(&db.state, deadline)?;
            if state
                .knowledge
                .idempotency
                .contains_key(&(tenant.into(), item.idempotency_key.clone()))
            {
                return Err(Error::Conflict("batch item key is already occupied".into()));
            }
            if item.input.context_hash.as_ref().is_some_and(|hash| {
                !state
                    .semantic
                    .contexts
                    .contains_key(&(tenant.into(), hash.clone()))
            }) {
                return Err(Error::InvalidInput(
                    "batch item context is not registered for its tenant".into(),
                ));
            }
        }
        learned_sparse::precomputed::validate_input(&db.config, &item.input)?;
        let mut violations = knowledge::validate_observation(&db.config, &item.input);
        let binding = artifact_evidence::append_ingest_violation(
            artifact_evidence::resolve_current_from_authority(
                &authority,
                head,
                tenant,
                &item.input.evidence,
            ),
            &mut violations,
        )?;
        if violations
            .iter()
            .any(|v| v.reason_code.starts_with("INVALID_") || v.reason_code.starts_with("LIMIT_"))
        {
            return Err(Error::InvalidInput(
                "batch item failed a native observation gate".into(),
            ));
        }
        if status == ObservationStatus::Committed
            && ((!db.config.accept_reviewed_batch_confidence
                && item.input.confidence < db.config.auto_promote_confidence)
                || item.input.evidence.trust < db.config.min_source_trust)
        {
            return Err(Error::Conflict(
                "batch requires review under the current promotion policy".into(),
            ));
        }
        let evidence = (status == ObservationStatus::Committed).then(|| Evidence {
            id: resource_id(tenant, "evidence"),
            tenant_id: tenant.into(),
            artifact_uri: item.input.evidence.artifact_uri.clone(),
            content_hash: item.input.evidence.content_hash.clone(),
            locator: item.input.evidence.locator.clone(),
            trust: item.input.evidence.trust,
            commit_seq: seq,
            artifact_ref: binding.clone(),
        });
        let observation_id = resource_id(tenant, "observation");
        let claim = evidence.as_ref().map(|e| Claim {
            id: resource_id(tenant, "claim"),
            tenant_id: tenant.into(),
            subject: item.input.subject.clone(),
            predicate: item.input.predicate.clone(),
            object: item.input.object.clone(),
            status: ClaimStatus::Verified,
            valid_from: item.input.valid_from,
            valid_to: item.input.valid_to,
            system_from: seq,
            system_to: None,
            evidence_ids: vec![e.id.clone()],
            confidence: item.input.confidence,
            text: item.input.text.clone(),
            embedding: item.input.embedding.clone(),
            observation_id: observation_id.clone(),
            attributes: item.input.attributes.clone(),
            superseded_by: None,
        });
        let audit = AuditEvent {
            hook: None,
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.into(),
            action: "knowledge.ingest".into(),
            subject: request.actor.clone(),
            object_ids: vec![observation_id.clone()],
            outcome: format!("{status:?}").to_lowercase(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = claim.as_ref().map(|c| OutboxEvent {
            hook: None,
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.into(),
            event_type: "claim.verified".into(),
            aggregate_id: c.id.clone(),
            commit_seq: seq,
            created_at: now,
        });
        responses.push(IngestResponse {
            status,
            external_observation_id: observation_id.clone(),
            claim_ids: claim.iter().map(|c| c.id.clone()).collect(),
            commit_seq: seq,
            violations: violations.clone(),
            trace_id: audit.id.clone(),
            idempotent_replay: false,
        });
        records.push(TransactionRecord {
            knowledge_promotion_hook: None,
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            observation: Observation {
                id: observation_id,
                tenant_id: tenant.into(),
                idempotency_key: item.idempotency_key,
                status,
                input: item.input,
                violations,
                created_at: now,
                commit_seq: seq,
                artifact_ref: binding,
                quarantine: observation_quarantine::quarantine_for_status(
                    db.config.observation_quarantine,
                    status,
                    now,
                )?,
            },
            evidence,
            claim,
            audit,
            outbox,
        });
    }
    Ok(ObservationBatchPublication {
        binding: request.binding,
        actor: request.actor,
        reason: request.reason,
        observations: records,
        resources: vec![],
        receipt: ObservationBatchReceipt {
            format_version: 1,
            tenant_id: tenant.into(),
            batch_key: key.into(),
            request_digest,
            projection_digest: String::new(),
            transaction_digest: String::new(),
            disposition: request.disposition,
            commit_seq: seq,
            items: responses,
            resources: vec![],
            idempotent_replay: false,
        },
    })
}

pub(super) fn resources(
    db: &Database,
    tenant: &str,
    requested: Vec<ObservationBatchResource>,
    seq: u64,
    audit_id: &str,
    deadline: Deadline,
) -> Result<(Vec<ObservationBatchProjection>, Vec<ManagedWriteResponse>)> {
    let state = indexed_candidates::read_before(&db.state, deadline)?;
    let mut keys = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut resources = Vec::new();
    let mut responses = Vec::new();
    for r in requested {
        check(deadline)?;
        validate_integration_identity(tenant, &r.idempotency_key)?;
        let id = r
            .request
            .id
            .as_deref()
            .ok_or_else(|| Error::InvalidInput("batch Resource requires fixed id".into()))?;
        if !keys.insert(r.idempotency_key.clone()) || !ids.insert(id.to_owned()) {
            return Err(Error::InvalidInput(
                "batch projection key or id is duplicated".into(),
            ));
        }
        if state
            .resource
            .integration_request_digests
            .contains_key(&(tenant.into(), r.idempotency_key.clone()))
        {
            return Err(Error::Conflict("batch projection key is occupied".into()));
        }
        r.request.payload.validate().map_err(resource_error)?;
        validate_resource_valid_time(&r.request.attributes)?;
        validate_resource_shapes(
            &state,
            tenant,
            id,
            &r.request.payload,
            &r.request.attributes,
        )?;
        validate_resource_references(&state, tenant, &r.request.payload)?;
        validate_entity_identity(&state, tenant, id, &r.request.payload)?;
        let existing = state.resource.resources.get(id);
        let expected_version = r.request.expected_version;
        let object = match existing {
            Some(old)
                if old.tenant_id == tenant
                    && !old.deleted
                    && old.system_to.is_none()
                    && matches!(old.payload, ResourcePayload::Resource { .. })
                    && expected_version == Some(old.version) =>
            {
                ResourceObject {
                    id: id.into(),
                    tenant_id: tenant.into(),
                    payload: r.request.payload,
                    attributes: r.request.attributes,
                    version: old
                        .version
                        .checked_add(1)
                        .ok_or_else(|| Error::Conflict("resource version overflow".into()))?,
                    system_from: seq,
                    system_to: None,
                    deleted: false,
                }
            }
            _ if expected_version.is_some() => {
                return Err(Error::Conflict("resource expected_version mismatch".into()));
            }
            Some(old)
                if old.tenant_id == tenant
                    && !old.deleted
                    && old.system_to.is_none()
                    && old.payload == r.request.payload
                    && old.attributes == r.request.attributes =>
            {
                old.clone()
            }
            Some(_) => {
                return Err(Error::Conflict(
                    "batch Resource is deleted, foreign or different".into(),
                ));
            }
            None => ResourceObject {
                id: id.into(),
                tenant_id: tenant.into(),
                payload: r.request.payload,
                attributes: r.request.attributes,
                version: 1,
                system_from: seq,
                system_to: None,
                deleted: false,
            },
        };
        let created = existing.is_none() || expected_version.is_some();
        let alias = state
            .resource
            .integration_idempotency
            .get(&(tenant.into(), r.idempotency_key.clone()));
        let response = match alias {
            Some(original)
                if !created
                    && original.id == object.id
                    && original.version == object.version
                    && original.commit_seq == object.system_from
                    && !original.trace_id.trim().is_empty()
                    && original.trace_id.len() <= MAX_IDENTIFIER_BYTES =>
            {
                let mut response = original.clone();
                response.idempotent_replay = true;
                response
            }
            Some(_) => {
                return Err(Error::Conflict(
                    "batch projection alias does not bind the exact Resource version".into(),
                ));
            }
            None => ManagedWriteResponse {
                id: object.id.clone(),
                version: object.version,
                commit_seq: object.system_from,
                trace_id: audit_id.into(),
                idempotent_replay: !created,
            },
        };
        responses.push(response);
        resources.push(ObservationBatchProjection {
            idempotency_key: r.idempotency_key,
            object,
            created,
            expected_version,
            alias_created: alias.is_none(),
        });
    }
    Ok((resources, responses))
}
