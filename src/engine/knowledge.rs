use super::indexes::sparse_generation;
use super::*;

impl Database {
    pub fn ingest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
    ) -> Result<IngestResponse> {
        if tenant.is_empty()
            || idempotency_key.is_empty()
            || idempotency_key.len() > 512
            || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
        {
            return Err(Error::InvalidInput(
                "tenant and idempotency key are required; key max is 512 bytes".into(),
            ));
        }
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }

        let mut violations = validate_observation(&self.config, &input);
        if let Some(context_hash) = &input.context_hash
            && !self
                .state
                .read()
                .map_err(lock_error)?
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
            artifact_evidence::resolve_current(self, tenant, &input.evidence),
            &mut violations,
        )?;
        let rejected = violations.iter().any(|item| {
            item.reason_code.starts_with("INVALID_") || item.reason_code.starts_with("LIMIT_")
        });
        let requires_review = !rejected
            && (input.confidence < self.config.auto_promote_confidence
                || input.evidence.trust < self.config.min_source_trust);
        let status = if rejected {
            ObservationStatus::Rejected
        } else if requires_review {
            ObservationStatus::ReviewRequired
        } else {
            ObservationStatus::Committed
        };
        let now = now_millis();
        let quarantine = observation_quarantine::quarantine_for_status(
            self.config.observation_quarantine,
            status,
            now,
        )?;
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let observation_id = resource_id(tenant, "observation");
        let trace_id = Uuid::now_v7().to_string();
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
            violations: violations.clone(),
            created_at: now,
            commit_seq: seq,
            artifact_ref: artifact_ref.clone(),
            quarantine,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "knowledge.ingest".into(),
            subject: "api-client".into(),
            object_ids: vec![observation_id.clone()],
            outcome: format!("{status:?}").to_lowercase(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = claim.as_ref().map(|claim| OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.verified".into(),
            aggregate_id: claim.id.clone(),
            commit_seq: seq,
            created_at: now,
        });
        let response = IngestResponse {
            status,
            external_observation_id: observation_id,
            claim_ids: claim.iter().map(|item| item.id.clone()).collect(),
            commit_seq: seq,
            violations,
            trace_id,
            idempotent_replay: false,
        };
        let record = TransactionRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            observation,
            evidence,
            claim,
            audit,
            outbox,
        };

        let durable = DurableRecord::Knowledge(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        match status {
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
        if request.reviewer.trim().is_empty()
            || request.reason.trim().is_empty()
            || idempotency_key.is_empty()
            || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
        {
            return Err(Error::InvalidInput(
                "reviewer, reason and idempotency key are required".into(),
            ));
        }
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let state = self.state.read().map_err(lock_error)?;
        let authority = authority::AuthorityRepository::capture_authority(
            &self.storage,
            state.commit_seq,
            state.commit_seq,
        )?;
        drop(state);
        let mut observation = authority.observation(tenant, observation_id)?;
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
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        observation.status = ObservationStatus::Committed;
        observation.commit_seq = seq;
        observation.idempotency_key = idempotency_key.to_owned();
        observation.quarantine = None;
        let artifact_ref =
            artifact_evidence::resolve_current(self, tenant, &observation.input.evidence)?;
        artifact_evidence::validate_promotion_binding(&observation, artifact_ref.as_ref())?;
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
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.verified".into(),
            aggregate_id: claim.id.clone(),
            commit_seq: seq,
            created_at: now,
        };
        let response = IngestResponse {
            status: ObservationStatus::Committed,
            external_observation_id: observation.id.clone(),
            claim_ids: vec![claim.id.clone()],
            commit_seq: seq,
            violations: observation.violations.clone(),
            trace_id: audit.id.clone(),
            idempotent_replay: false,
        };
        let record = TransactionRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            observation,
            evidence: Some(evidence),
            claim: Some(claim),
            audit,
            outbox: Some(outbox),
        };
        let durable = DurableRecord::Knowledge(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }

    pub fn retrieve(&self, tenant: &str, request: &RetrievalRequest) -> Result<EvidenceBundle> {
        if request.query.trim().is_empty()
            || request.query.len() > self.config.max_text_bytes
            || request.query_vector.len() > self.config.max_embedding_dimensions
            || request.query_vector.iter().any(|value| !value.is_finite())
            || request.max_hops > 8
            || request.max_candidates == 0
            || request.max_candidates > 100_000
            || request.max_index_work == 0
            || request.max_index_work > RetrievalRequest::MAX_INDEX_WORK
            || request.max_evidence > 10_000
        {
            return Err(Error::InvalidInput(
                "retrieval budget is outside allowed bounds".into(),
            ));
        }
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
        let mut result = retrieval::retrieve(
            &state,
            claim_index.as_ref(),
            claim_vector_index.as_ref(),
            claim_graph_index.as_ref(),
            sparse_channel.as_ref(),
            tenant,
            request,
            &mut index_work,
        )?;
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
        if idempotency_key.is_empty()
            || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
            || request.actor.trim().is_empty()
            || request.reason.trim().is_empty()
        {
            return Err(Error::InvalidInput(
                "idempotency key, actor and reason are required".into(),
            ));
        }
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        {
            let state = self.state.read().map_err(lock_error)?;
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
            contradiction::ensure_claim_transition_is_unblocked(
                &state,
                claim_id,
                request.new_status,
            )?;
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
        }
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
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
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.transitioned".into(),
            aggregate_id: claim_id.to_owned(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::ClaimTransition {
                claim_id: claim_id.to_owned(),
                expected_system_from: request.expected_system_from,
                new_status: request.new_status,
                superseded_by: request.superseded_by.clone(),
                reason: request.reason.clone(),
            },
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: claim_id.to_owned(),
            trace_id: audit.id,
            idempotent_replay: false,
        })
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
