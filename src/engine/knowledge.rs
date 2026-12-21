use super::indexes::sparse_generation;
use super::*;

mod ingest_memory;
pub(in crate::engine) use ingest_memory::{OwnedKnowledgeRecord, prepare_owned_knowledge_ingest};
mod record_ownership;
pub(in crate::engine) use record_ownership::KnowledgeRecordOwnership;
mod promotion_equality;
mod promotion_memory;
pub(in crate::engine) use promotion_equality::PromotionEquality;
pub(in crate::engine) use promotion_memory::{
    KnowledgePromotionInput, prepare_owned_knowledge_promotion,
};

pub(in crate::engine) fn replay_knowledge_ingest(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<IngestResponse>> {
    validate_ingest_identity(tenant, idempotency_key)?;
    Ok(state
        .knowledge
        .idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        }))
}

pub(in crate::engine) fn prepare_knowledge_ingest(
    config: &DatabaseConfig,
    storage: &LocalStorage,
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    input: ObservationInput,
) -> Result<TransactionRecord> {
    validate_ingest_identity(tenant, idempotency_key)?;
    if state
        .knowledge
        .idempotency
        .contains_key(&(tenant.to_owned(), idempotency_key.to_owned()))
    {
        return Err(Error::Conflict(
            "committed knowledge request must use the replay path".into(),
        ));
    }

    learned_sparse::precomputed::validate_input(config, &input)?;
    let mut violations = validate_observation(config, &input);
    if let Some(context_hash) = &input.context_hash
        && !state
            .semantic
            .contexts
            .contains_key(&(tenant.to_owned(), context_hash.clone()))
    {
        violations.push(GateViolation {
            rule_id: "context.registered".into(),
            rule_version: 1,
            reason_code: "INVALID_CONTEXT_HASH".into(),
            message: "context hash is not registered for this tenant".into(),
        });
    }
    let artifact_ref = artifact_evidence::append_ingest_violation(
        artifact_evidence::resolve_current_at(storage, state.commit_seq, tenant, &input.evidence),
        &mut violations,
    )?;
    let rejected = violations.iter().any(|item| {
        item.reason_code.starts_with("INVALID_") || item.reason_code.starts_with("LIMIT_")
    });
    let requires_review = !rejected
        && (input.confidence < config.auto_promote_confidence
            || input.evidence.trust < config.min_source_trust);
    let status = if rejected {
        ObservationStatus::Rejected
    } else if requires_review {
        ObservationStatus::ReviewRequired
    } else {
        ObservationStatus::Committed
    };
    let now = now_millis();
    let quarantine =
        observation_quarantine::quarantine_for_status(config.observation_quarantine, status, now)?;
    let seq = state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
    let observation_id = resource_id(tenant, "observation");
    let evidence = matches!(status, ObservationStatus::Committed).then(|| Evidence {
        id: resource_id(tenant, "evidence"),
        tenant_id: tenant.to_owned(),
        artifact_uri: input.evidence.artifact_uri.clone(),
        content_hash: input.evidence.content_hash.clone(),
        locator: input.evidence.locator.clone(),
        trust: input.evidence.trust,
        commit_seq: seq,
        artifact_ref: artifact_ref.clone(),
    });
    let claim = evidence.as_ref().map(|evidence| Claim {
        id: resource_id(tenant, "claim"),
        tenant_id: tenant.to_owned(),
        subject: input.subject.clone(),
        predicate: input.predicate.clone(),
        object: input.object.clone(),
        status: ClaimStatus::Verified,
        valid_from: input.valid_from,
        valid_to: input.valid_to,
        system_from: seq,
        system_to: None,
        evidence_ids: vec![evidence.id.clone()],
        confidence: input.confidence,
        text: input.text.clone(),
        embedding: input.embedding.clone(),
        observation_id: observation_id.clone(),
        attributes: input.attributes.clone(),
        superseded_by: None,
    });
    let observation = Observation {
        id: observation_id.clone(),
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        status,
        input,
        violations,
        created_at: now,
        commit_seq: seq,
        artifact_ref,
        quarantine,
    };
    let audit = AuditEvent {
        id: resource_id(tenant, "audit"),
        tenant_id: tenant.to_owned(),
        action: "knowledge.ingest".into(),
        subject: "api-client".into(),
        object_ids: vec![observation_id],
        outcome: format!("{status:?}").to_lowercase(),
        timestamp: now,
        commit_seq: seq,
        hook: None,
    };
    let outbox = claim.as_ref().map(|claim| OutboxEvent {
        id: resource_id(tenant, "outbox"),
        tenant_id: tenant.to_owned(),
        event_type: "claim.verified".into(),
        aggregate_id: claim.id.clone(),
        commit_seq: seq,
        created_at: now,
        hook: None,
    });
    Ok(TransactionRecord {
        format_version: 1,
        commit_seq: seq,
        committed_at: now,
        knowledge_promotion_hook: None,
        observation,
        evidence,
        claim,
        audit,
        outbox,
    })
}

pub(in crate::engine) fn validate_ingest_identity(
    tenant: &str,
    idempotency_key: &str,
) -> Result<()> {
    if tenant.is_empty()
        || idempotency_key.is_empty()
        || idempotency_key.len() > 512
        || knowledge_batch::reserved_key(idempotency_key)
        || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
    {
        Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ))
    } else {
        Ok(())
    }
}

pub(in crate::engine) fn validate_promotion_request(
    tenant: &str,
    idempotency_key: &str,
    request: &PromotionRequest,
) -> Result<()> {
    validate_ingest_identity(tenant, idempotency_key)?;
    if request.reviewer.trim().is_empty() || request.reason.trim().is_empty() {
        return Err(Error::InvalidInput(
            "reviewer, reason and idempotency key are required".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) struct KnowledgePromotionAdmission {
    pub(in crate::engine) committed_at: TimestampMillis,
    pub(in crate::engine) gate: Option<cognivium_hook_ir::RuleStamp>,
    pub(in crate::engine) event: Option<OutboxHookRoute>,
}

#[cfg(test)]
pub(in crate::engine) fn prepare_knowledge_promotion_at(
    storage: &LocalStorage,
    head: u64,
    tenant: &str,
    observation_id: &str,
    idempotency_key: &str,
    request: &PromotionRequest,
    admission: KnowledgePromotionAdmission,
) -> Result<TransactionRecord> {
    prepare_knowledge_promotion_at_with_predecessor(
        storage,
        head,
        tenant,
        observation_id,
        idempotency_key,
        request,
        admission,
    )
    .map(|(record, _)| record)
}

#[cfg(test)]
fn prepare_knowledge_promotion_at_with_predecessor(
    storage: &LocalStorage,
    head: u64,
    tenant: &str,
    observation_id: &str,
    idempotency_key: &str,
    request: &PromotionRequest,
    admission: KnowledgePromotionAdmission,
) -> Result<(TransactionRecord, Observation)> {
    validate_promotion_request(tenant, idempotency_key, request)?;
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    prepare_knowledge_promotion_from_authority(
        authority.as_ref(),
        head,
        tenant,
        observation_id,
        idempotency_key,
        request,
        admission,
    )
}

#[cfg(test)]
fn prepare_knowledge_promotion_from_authority(
    authority: &dyn authority::AuthorityReadSnapshot,
    head: u64,
    tenant: &str,
    observation_id: &str,
    idempotency_key: &str,
    request: &PromotionRequest,
    admission: KnowledgePromotionAdmission,
) -> Result<(TransactionRecord, Observation)> {
    let predecessor = authority.observation(tenant, observation_id)?;
    prepare_knowledge_promotion_with_predecessor(
        authority,
        head,
        tenant,
        idempotency_key,
        request,
        admission,
        predecessor,
    )
}

fn prepare_knowledge_promotion_with_predecessor(
    authority: &dyn authority::AuthorityReadSnapshot,
    head: u64,
    tenant: &str,
    idempotency_key: &str,
    request: &PromotionRequest,
    admission: KnowledgePromotionAdmission,
    predecessor: Observation,
) -> Result<(TransactionRecord, Observation)> {
    let KnowledgePromotionAdmission {
        committed_at,
        gate: knowledge_promotion_hook,
        event: knowledge_event_hook,
    } = admission;
    let mut observation = predecessor.clone();
    if observation.commit_seq != request.expected_commit_seq {
        return Err(Error::Conflict(
            "observation changed after review began".into(),
        ));
    }
    if observation.status != ObservationStatus::ReviewRequired {
        return Err(Error::Conflict(
            "only review-required observations can be promoted".into(),
        ));
    }
    let artifact_ref = artifact_evidence::resolve_current_from_authority(
        authority,
        head,
        tenant,
        &observation.input.evidence,
    )?;
    artifact_evidence::validate_promotion_binding(&observation, artifact_ref.as_ref())?;

    let seq = head
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
    observation.status = ObservationStatus::Committed;
    observation.commit_seq = seq;
    observation.idempotency_key = idempotency_key.to_owned();
    observation.quarantine = None;
    let evidence = Evidence {
        id: resource_id(tenant, "evidence"),
        tenant_id: tenant.to_owned(),
        artifact_uri: observation.input.evidence.artifact_uri.clone(),
        content_hash: observation.input.evidence.content_hash.clone(),
        locator: observation.input.evidence.locator.clone(),
        trust: observation.input.evidence.trust,
        commit_seq: seq,
        artifact_ref,
    };
    let claim = Claim {
        id: resource_id(tenant, "claim"),
        tenant_id: tenant.to_owned(),
        subject: observation.input.subject.clone(),
        predicate: observation.input.predicate.clone(),
        object: observation.input.object.clone(),
        status: ClaimStatus::Verified,
        valid_from: observation.input.valid_from,
        valid_to: observation.input.valid_to,
        system_from: seq,
        system_to: None,
        evidence_ids: vec![evidence.id.clone()],
        confidence: observation.input.confidence,
        text: observation.input.text.clone(),
        embedding: observation.input.embedding.clone(),
        observation_id: observation.id.clone(),
        attributes: observation.input.attributes.clone(),
        superseded_by: None,
    };
    let audit = AuditEvent {
        id: resource_id(tenant, "audit"),
        tenant_id: tenant.to_owned(),
        action: "knowledge.promote".into(),
        subject: request.reviewer.clone(),
        object_ids: vec![observation.id.clone(), claim.id.clone()],
        outcome: format!("committed:{}", request.reason),
        timestamp: committed_at,
        commit_seq: seq,
        hook: None,
    };
    let outbox = OutboxEvent {
        id: resource_id(tenant, "outbox"),
        tenant_id: tenant.to_owned(),
        event_type: "claim.verified".into(),
        aggregate_id: claim.id.clone(),
        commit_seq: seq,
        created_at: committed_at,
        hook: knowledge_event_hook,
    };
    let record = TransactionRecord {
        format_version: if outbox.hook.is_some() {
            3
        } else if knowledge_promotion_hook.is_some() {
            2
        } else {
            1
        },
        commit_seq: seq,
        committed_at,
        knowledge_promotion_hook,
        observation,
        evidence: Some(evidence),
        claim: Some(claim),
        audit,
        outbox: Some(outbox),
    };
    Ok((record, predecessor))
}

pub(in crate::engine) fn replay_management(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagementResponse>> {
    validate_management_identity(tenant, idempotency_key)?;
    Ok(state
        .knowledge
        .management_idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        }))
}

pub(in crate::engine) fn validate_claim_transition_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ClaimTransitionRequest,
) -> Result<()> {
    validate_management_identity(tenant, idempotency_key)?;
    if request.actor.trim().is_empty() || request.reason.trim().is_empty() {
        return Err(Error::InvalidInput(
            "idempotency key, actor and reason are required".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) fn validate_management_identity(
    tenant: &str,
    idempotency_key: &str,
) -> Result<()> {
    if tenant.is_empty()
        || idempotency_key.is_empty()
        || idempotency_key.len() > 512
        || knowledge_batch::reserved_key(idempotency_key)
        || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
    {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) fn prepare_claim_transition(
    state: &State,
    tenant: &str,
    claim_id: &str,
    idempotency_key: &str,
    request: &ClaimTransitionRequest,
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    validate_claim_transition_request(tenant, idempotency_key, request)?;
    if state
        .knowledge
        .management_idempotency
        .contains_key(&(tenant.to_owned(), idempotency_key.to_owned()))
    {
        return Err(Error::Conflict(
            "committed claim transition must use the replay path".into(),
        ));
    }
    let claim = state
        .knowledge
        .claims
        .get(claim_id)
        .filter(|item| item.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    if claim.system_from != request.expected_system_from {
        return Err(Error::Conflict(
            "claim changed after the transition was prepared".into(),
        ));
    }
    if claim.system_to.is_some()
        || matches!(
            claim.status,
            ClaimStatus::Rejected | ClaimStatus::Superseded | ClaimStatus::Expired
        )
    {
        return Err(Error::Conflict("claim is already terminal".into()));
    }
    contradiction::ensure_claim_transition_is_unblocked(state, claim_id, request.new_status)?;
    claim_lifecycle::validate_transition(
        claim.status,
        request.new_status,
        request.superseded_by.as_deref(),
    )
    .map_err(|violation| {
        let message = violation.message(claim.status, request.new_status);
        if violation == claim_lifecycle::TransitionViolation::IllegalEdge {
            Error::Conflict(message)
        } else {
            Error::InvalidInput(message)
        }
    })?;
    if request.new_status == ClaimStatus::Superseded {
        let replacement = request
            .superseded_by
            .as_ref()
            .expect("validated superseded transition has replacement");
        let replacement = state.knowledge.claims.get(replacement).ok_or_else(|| {
            Error::InvalidInput("replacement claim must exist in the same tenant".into())
        })?;
        claim_lifecycle::validate_replacement(claim, replacement)
            .map_err(|violation| Error::InvalidInput(violation.message().into()))?;
    }

    let hook_rules::ManagementEventAdmission {
        committed_at,
        event,
    } = admission;
    let seq = state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
    let audit = AuditEvent {
        id: resource_id(tenant, "audit"),
        tenant_id: tenant.to_owned(),
        action: "claim.transition".into(),
        subject: request.actor.clone(),
        object_ids: vec![claim_id.to_owned()],
        outcome: format!("{:?}:{}", request.new_status, request.reason).to_lowercase(),
        timestamp: committed_at,
        commit_seq: seq,
        hook: None,
    };
    Ok(ManagementRecord {
        format_version: if event.is_some() { 2 } else { 1 },
        commit_seq: seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        operation: ManagementOperation::ClaimTransition {
            claim_id: claim_id.to_owned(),
            expected_system_from: request.expected_system_from,
            new_status: request.new_status,
            superseded_by: request.superseded_by.clone(),
            reason: request.reason.clone(),
        },
        audit,
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.transitioned".into(),
            aggregate_id: claim_id.to_owned(),
            commit_seq: seq,
            created_at: committed_at,
            hook: event,
        },
    })
}

impl Database {
    #[cfg(test)]
    pub(crate) fn test_knowledge_record(&self, sequence: u64) -> Result<TransactionRecord> {
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        let snapshot =
            authority::AuthorityRepository::capture_authority(&self.storage, head, sequence)?;
        let mut record = None;
        snapshot.visit_durable_record_bytes(
            CommitSeq(sequence),
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
            &mut |bytes| {
                if record.is_some() {
                    return Err(corrupt_message("duplicate knowledge test record"));
                }
                let durable: DurableRecord = serde_json::from_slice(bytes)?;
                let DurableRecord::Knowledge(value) = durable else {
                    return Err(corrupt_message("test record is not a knowledge record"));
                };
                record = Some(*value);
                Ok(())
            },
        )?;
        record.ok_or_else(|| corrupt_message("knowledge test record is missing"))
    }

    #[cfg(test)]
    pub(crate) fn test_management_record(&self, sequence: u64) -> Result<ManagementRecord> {
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        let snapshot =
            authority::AuthorityRepository::capture_authority(&self.storage, head, sequence)?;
        let mut record = None;
        snapshot.visit_durable_record_bytes(
            CommitSeq(sequence),
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
            &mut |bytes| {
                if record.is_some() {
                    return Err(corrupt_message("duplicate management test record"));
                }
                let durable: DurableRecord = serde_json::from_slice(bytes)?;
                let DurableRecord::Management(value) = durable else {
                    return Err(corrupt_message("test record is not a management record"));
                };
                record = Some(*value);
                Ok(())
            },
        )?;
        record.ok_or_else(|| corrupt_message("management test record is missing"))
    }

    #[cfg(test)]
    pub(crate) fn test_current_claim(&self, claim_id: &str) -> Result<Claim> {
        self.state
            .read()
            .map_err(lock_error)?
            .knowledge
            .claims
            .get(claim_id)
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(crate) fn test_current_observation(&self, observation_id: &str) -> Result<Observation> {
        let (head, tenant) = {
            let state = self.state.read().map_err(lock_error)?;
            let meta = state
                .knowledge
                .observations
                .get(observation_id)
                .ok_or(Error::NotFound)?;
            (state.commit_seq, meta.tenant_id.clone())
        };
        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        let cap = cognivium_wal::MAX_FRAME_PAYLOAD_BYTES;
        let mut work = ResourceBudget::new(1, cap as u64, Deadline::after(Duration::from_secs(30)));
        let (observation, _decoder) = authority.observation_bounded(
            &tenant,
            observation_id,
            cap,
            &mut work,
            self.resource_governor.retained_memory(),
        )?;
        Ok(observation)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_management_event_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        let state = self.state.read().map_err(lock_error)?;
        hook_rules::validate_management_outbox_route(&state, record)
    }

    pub fn ingest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
    ) -> Result<IngestResponse> {
        validate_ingest_identity(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        let owned = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = replay_knowledge_ingest(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            prepare_owned_knowledge_ingest(
                &self.config,
                &self.storage,
                &state,
                self.resource_governor.retained_memory(),
                tenant,
                idempotency_key,
                input,
            )?
        };
        let duplicate = owned.duplicate_record(self.resource_governor.retained_memory())?;
        // Each data value must drop before its owner, including early errors.
        let _duplicate_owner = duplicate.1;
        let durable = DurableRecord::Knowledge(Box::new(duplicate.0));
        let parts = owned.into_parts();
        let _ownership = parts.2;
        let prepared = parts.0;
        let seq = prepared.commit_seq;
        let prepared_storage = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared_storage, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record(&mut state, prepared)?;
        let response = state
            .knowledge
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable knowledge response is absent after apply".into(),
            })?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        match response.status {
            ObservationStatus::Committed => {
                self.metrics.ingested.fetch_add(1, Ordering::Relaxed);
            }
            ObservationStatus::ReviewRequired => {
                self.metrics.reviewed.fetch_add(1, Ordering::Relaxed);
            }
            ObservationStatus::Rejected => {
                self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
            }
            ObservationStatus::Expired => unreachable!("new observations cannot be expired"),
        }
        Ok(response)
    }

    pub fn promote(
        &self,
        tenant: &str,
        observation_id: &str,
        idempotency_key: &str,
        request: &PromotionRequest,
    ) -> Result<IngestResponse> {
        validate_promotion_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let now = now_millis();
        let head = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = replay_knowledge_ingest(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            state.commit_seq
        };
        let input = KnowledgePromotionInput {
            tenant,
            observation_id,
            idempotency_key,
            request,
            committed_at: now,
            deadline,
        };
        let source = promotion_memory::read_source(
            &self.storage,
            head,
            self.resource_governor.retained_memory(),
            &input,
        )?;
        let admission = {
            let state = self.state.read().map_err(lock_error)?;
            promotion_memory::select_admission(&state, &source, &input)?
        };
        let owned = promotion_memory::finish(
            source,
            self.resource_governor.retained_memory(),
            input,
            admission,
        )?;
        {
            let state = self.state.read().map_err(lock_error)?;
            owned.validate_promotion(&state)?;
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let duplicate = owned.duplicate_record(self.resource_governor.retained_memory())?;
        let _duplicate_owner = duplicate.1;
        let durable = DurableRecord::Knowledge(Box::new(duplicate.0));
        let parts = owned.into_parts();
        let ownership = parts.2;
        let prepared = parts.0;
        let seq = prepared.commit_seq;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let prepared_storage = self.prepare_storage_record_until(&durable, deadline)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared_storage, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record_with_knowledge_predecessor(&mut state, prepared, ownership.predecessor())?;
        let response = state
            .knowledge
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable promotion response is absent after apply".into(),
            })?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }

    pub fn retrieve(&self, tenant: &str, request: &RetrievalRequest) -> Result<EvidenceBundle> {
        let observation =
            self.observe_query(query_observation::Operation::Retrieval, Instant::now());
        let result = self.retrieve_inner(tenant, request);
        observation.complete(result.as_ref().map(|bundle| query_observation::Work {
            output: bundle.facts.len(),
            ..Default::default()
        }));
        result
    }

    fn retrieve_inner(&self, tenant: &str, request: &RetrievalRequest) -> Result<EvidenceBundle> {
        retrieval::validate_request(
            tenant,
            request,
            self.config.max_text_bytes,
            self.config.max_embedding_dimensions,
        )?;
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        let mut index_work = retrieval::IndexWorkBudget::new(request.max_index_work);
        let state = self.state.read().map_err(lock_error)?;
        let claim_index = self.claim_index.read().map_err(lock_error)?.clone();
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?.clone();
        let claim_graph_index = self.claim_graph_index.read().map_err(lock_error)?.clone();
        let claim_sparse_index = self.claim_sparse_index.read().map_err(lock_error)?.clone();
        let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
        let sparse_id = IndexId::parse("claim-sparse").map_err(index_error)?;
        let sparse_expected = state
            .catalog
            .index_catalog
            .active(&sparse_id)
            .map_err(index_error)?
            .is_some();
        let (sparse_channel, sparse_degradation) = if !sparse_expected {
            (None, None)
        } else if snapshot == state.commit_seq {
            match (
                self.learned_sparse_runtime.as_ref(),
                claim_sparse_index.as_deref(),
            ) {
                (Some(runtime), Some(index)) => match sparse_generation::query(
                    runtime,
                    index,
                    tenant,
                    &request.query,
                    request.max_candidates,
                    CommitSeq(snapshot),
                    &mut index_work,
                ) {
                    Ok(channel) => (
                        Some(retrieval::SparseRetrievalChannel {
                            ranked_ids: channel.ranked_ids,
                            generation: channel.generation,
                            watermark: channel.watermark,
                        }),
                        None,
                    ),
                    Err(error) => sparse_channel_unavailable(
                        request.mode,
                        format!("learned-sparse query failed: {error}"),
                    )?,
                },
                (Some(_), None) => sparse_channel_unavailable(
                    request.mode,
                    "learned-sparse channel has no healthy active generation".into(),
                )?,
                (None, _) => sparse_channel_unavailable(
                    request.mode,
                    "active learned-sparse channel has no compatible model runtime".into(),
                )?,
            }
        } else {
            sparse_channel_unavailable(
                request.mode,
                "learned-sparse channel does not support historical snapshots".into(),
            )?
        };
        // Preserve the old retrieval clock boundary after sparse preparation.
        let started = Instant::now();
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let head = state.commit_seq;
        let decision_epoch = state.object_policies.decision_epoch(tenant)?;
        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head, snapshot)?;
        drop(state);
        let memory = self
            .query_result_memory
            .bounded_child(self.config.resources.query_result_memory_hard_bytes)?;
        let mut result = retrieval_authority::RetrievalAuthority {
            head,
            requested: snapshot,
            authority: authority.as_ref(),
            indexes: retrieval::RetrievalIndexes {
                text: Some(claim_index.as_ref()),
                vector: Some(claim_vector_index.as_ref()),
                graph: Some(claim_graph_index.as_ref()),
            },
            sparse: sparse_channel.as_ref(),
            memory: &memory,
            deadline,
            started,
            diagnostics: false,
        }
        .retrieve(tenant, request, &mut index_work)?;
        if self
            .state
            .read()
            .map_err(lock_error)?
            .object_policies
            .decision_epoch(tenant)?
            != decision_epoch
        {
            return Err(Error::Forbidden);
        }
        if let Some(reason) = sparse_degradation {
            result.degradation.push(reason.clone());
            append_index_degradation_reason(&mut result.trace, &reason);
        }
        let queue = self.rebuild_queue.lock().map_err(lock_error)?;
        let mut reasons = [
            "claim-fulltext",
            "claim-vector",
            "claim-sparse",
            "claim-graph",
        ]
        .into_iter()
        .filter_map(|name| IndexId::parse(name).ok())
        .filter_map(|id| queue.get(&id).map(|item| item.reason_code.clone()))
        .collect::<Vec<_>>();
        reasons.sort();
        reasons.dedup();
        if !reasons.is_empty() {
            let reason = reasons.join(",");
            result
                .degradation
                .push(format!("persistent index degradation: {reason}"));
            append_index_degradation_reason(&mut result.trace, &reason);
        }
        Ok(result)
    }

    pub fn transition_claim(
        &self,
        tenant: &str,
        claim_id: &str,
        idempotency_key: &str,
        request: &ClaimTransitionRequest,
    ) -> Result<ManagementResponse> {
        validate_claim_transition_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let now = now_millis();
        let prepared = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let event = hook_rules::route_claim_transition_outbox(&state, tenant, deadline, now)?;
            let record = prepare_claim_transition(
                &state,
                tenant,
                claim_id,
                idempotency_key,
                request,
                hook_rules::ManagementEventAdmission {
                    committed_at: now,
                    event,
                },
            )?;
            hook_rules::validate_management_outbox_route(&state, &record)?;
            record
        };
        let seq = prepared.commit_seq;
        let durable = DurableRecord::Management(Box::new(prepared.clone()));
        let prepared_storage = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared_storage, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, prepared)?;
        let response = state
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable claim transition response is absent after apply".into(),
            })?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }
}

fn sparse_channel_unavailable(
    mode: RetrievalMode,
    reason: String,
) -> Result<(Option<retrieval::SparseRetrievalChannel>, Option<String>)> {
    if mode == RetrievalMode::Strict {
        Err(Error::CodedConflict {
            code: "RETRIEVAL_CHANNEL_UNAVAILABLE".into(),
            message: reason,
        })
    } else {
        Ok((None, Some(reason)))
    }
}

fn append_index_degradation_reason(trace: &mut RetrievalTrace, reason: &str) {
    match trace.index_degradation_reason.as_mut() {
        Some(existing) => {
            existing.push(',');
            existing.push_str(reason);
        }
        None => trace.index_degradation_reason = Some(reason.to_owned()),
    }
}

pub(super) fn validate_observation(
    config: &DatabaseConfig,
    input: &ObservationInput,
) -> Vec<GateViolation> {
    let mut violations = Vec::new();
    let mut add = |rule: &str, code: &str, message: &str| {
        violations.push(GateViolation {
            rule_id: rule.into(),
            rule_version: 1,
            reason_code: code.into(),
            message: message.into(),
        })
    };
    if input.subject.trim().is_empty() || input.subject.len() > 4096 {
        add(
            "schema.subject",
            "INVALID_SUBJECT",
            "subject must contain 1..4096 bytes",
        );
    }
    if input.predicate.trim().is_empty() || input.predicate.len() > 1024 {
        add(
            "schema.predicate",
            "INVALID_PREDICATE",
            "predicate must contain 1..1024 bytes",
        );
    }
    if input.text.len() > config.max_text_bytes {
        add(
            "limits.text",
            "LIMIT_TEXT_BYTES",
            "text exceeds configured byte limit",
        );
    }
    if input.evidence.artifact_uri.trim().is_empty()
        || input.evidence.content_hash.trim().is_empty()
        || input.evidence.locator.trim().is_empty()
    {
        add(
            "evidence.locator",
            "INVALID_EVIDENCE",
            "artifact URI, content hash and locator are required",
        );
    }
    if !input.confidence.is_finite() || !(0.0..=1.0).contains(&input.confidence) {
        add(
            "quality.confidence",
            "INVALID_CONFIDENCE",
            "confidence must be finite in [0,1]",
        );
    }
    if !input.evidence.trust.is_finite() || !(0.0..=1.0).contains(&input.evidence.trust) {
        add(
            "quality.trust",
            "INVALID_TRUST",
            "source trust must be finite in [0,1]",
        );
    }
    if input.valid_to.is_some_and(|end| end <= input.valid_from) {
        add(
            "temporal.interval",
            "INVALID_VALID_TIME",
            "valid_to must be greater than valid_from",
        );
    }
    if input.embedding.len() > config.max_embedding_dimensions {
        add(
            "limits.embedding",
            "LIMIT_VECTOR_DIMENSION",
            "embedding exceeds configured dimensions",
        );
    }
    if input.embedding.iter().any(|value| !value.is_finite()) {
        add(
            "vector.values",
            "INVALID_VECTOR",
            "embedding values must be finite",
        );
    }
    violations
}

#[cfg(test)]
mod learned_sparse_mode_tests {
    use super::*;

    #[test]
    fn unavailable_optional_channel_is_explicitly_strict_or_best_effort() {
        let strict =
            sparse_channel_unavailable(RetrievalMode::Strict, "fixture channel unavailable".into())
                .unwrap_err();
        assert!(matches!(
            strict,
            Error::CodedConflict { ref code, .. }
                if code == "RETRIEVAL_CHANNEL_UNAVAILABLE"
        ));

        let (channel, reason) = sparse_channel_unavailable(
            RetrievalMode::BestEffort,
            "fixture channel unavailable".into(),
        )
        .unwrap();
        assert!(channel.is_none());
        assert_eq!(reason.as_deref(), Some("fixture channel unavailable"));
    }
}
