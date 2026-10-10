use super::*;

impl Database {
    pub fn upsert_resource(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.payload.validate().map_err(resource_error)?;
        validate_resource_valid_time(&request.attributes)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        validate_resource_references(&state, tenant, &request.payload)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, request.payload.type_name()));
        validate_resource_shapes(&state, tenant, &id, request)?;
        if state
            .resource
            .resources
            .get(&id)
            .is_some_and(|item| item.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
            .resource
            .resources
            .get(&id)
            .filter(|item| item.tenant_id == tenant);
        let version = match (existing, request.expected_version) {
            (None, None) => 1,
            (Some(item), Some(expected)) if !item.deleted && item.version == expected => {
                expected + 1
            }
            (None, Some(_)) => return Err(Error::NotFound),
            _ => return Err(Error::Conflict("resource expected_version mismatch".into())),
        };
        validate_entity_identity(&state, tenant, &id, &request.payload)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let object = ResourceObject {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            payload: request.payload.clone(),
            attributes: request.attributes.clone(),
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertResource { object },
            "resource.upsert",
            "resource.changed",
            &id,
            version,
        )
    }

    pub fn delete_resource(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .resource
            .resources
            .get(id)
            .filter(|item| item.tenant_id == tenant && !item.deleted)
            .cloned()
            .ok_or(Error::NotFound)?;
        if current.version != request.expected_version {
            return Err(Error::Conflict("resource expected_version mismatch".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let object = ResourceObject {
            version: current.version + 1,
            system_from: seq,
            system_to: None,
            deleted: true,
            ..current
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::DeleteResource { object },
            "resource.delete",
            "resource.deleted",
            id,
            request.expected_version + 1,
        )
    }

    pub fn resource(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<ResourceObject> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let authority = authority::AuthorityRepository::capture_authority(
            &self.storage,
            state.commit_seq,
            snapshot,
        )?;
        drop(state);
        authority.resource(tenant, id)
    }

    pub fn search_resources(
        &self,
        tenant: &str,
        request: &ResourceSearchRequest,
    ) -> Result<Vec<ResourceObject>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let limit = request.limit.clamp(1, 10_000);
        let query = resource_query(tenant, snapshot, limit, &request.filter)?;
        let candidate_ids = if snapshot == state.commit_seq {
            let mut budget = ResourceBudget::new(
                limit.saturating_mul(4).max(100),
                8 * 1024 * 1024,
                Deadline::after(Duration::from_millis(100)),
            );
            self.resource_index
                .read()
                .map_err(lock_error)?
                .search(&query, &mut budget)
                .ok()
                .map(|candidates| {
                    candidates
                        .ids
                        .iter()
                        .map(|id| id.as_str().to_owned())
                        .collect::<std::collections::BTreeSet<_>>()
                })
        } else {
            None
        };
        let authority = authority::AuthorityRepository::capture_authority(
            &self.storage,
            state.commit_seq,
            snapshot,
        )?;
        drop(state);
        let mut values = if let Some(ids) = candidate_ids {
            let mut objects = Vec::new();
            for id in ids {
                match authority.resource(tenant, &id) {
                    Ok(object) if resource_matches(&object, &request.filter) => {
                        objects.push(object)
                    }
                    Ok(_) | Err(Error::NotFound) => {}
                    Err(error) => return Err(error),
                }
                if objects.len() == limit {
                    break;
                }
            }
            objects
        } else {
            authority.resources(tenant, limit, &mut |object| {
                resource_matches(object, &request.filter)
            })?
        };
        values.sort_by(|left, right| left.id.cmp(&right.id));
        values.truncate(limit);
        Ok(values)
    }

    pub fn register_provenance(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        if state.resource.provenance.values().any(|item| {
            item.tenant_id == tenant
                && item.kind == request.kind
                && item.external_id == request.external_id
                && item.version == request.version
        }) {
            return Err(Error::Conflict(
                "provenance kind/external_id/version already exists".into(),
            ));
        }
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "provenance"));
        if state.resource.provenance.contains_key(&id) {
            return Err(Error::Conflict("provenance ID already exists".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let reference = ExternalProvenanceRef {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            kind: request.kind.clone(),
            external_id: request.external_id.clone(),
            version: request.version.clone(),
            digest: request.digest.clone(),
            uri: request.uri.clone(),
            producer_system: request.producer_system.clone(),
            commit_seq: seq,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::RegisterProvenance { reference },
            "provenance.register",
            "provenance.registered",
            &id,
            1,
        )
    }

    pub fn record_execution(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        for id in &request.external_provenance_ids {
            if state
                .resource
                .provenance
                .get(id)
                .is_none_or(|item| item.tenant_id != tenant)
            {
                return Err(Error::InvalidInput(
                    "execution provenance reference does not exist in tenant".into(),
                ));
            }
        }
        if request
            .knowledge_snapshot
            .is_some_and(|snapshot| snapshot > state.commit_seq)
        {
            return Err(Error::InvalidInput(
                "execution knowledge snapshot is newer than durable head".into(),
            ));
        }
        if state
            .resource
            .receipts
            .values()
            .any(|item| item.tenant_id == tenant && item.invocation_id == request.invocation_id)
        {
            return Err(Error::Conflict("invocation ID already exists".into()));
        }
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "execution"));
        if state.resource.receipts.contains_key(&id) {
            return Err(Error::Conflict(
                "execution receipt ID already exists".into(),
            ));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let receipt = ExecutionReceipt {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            invocation_id: request.invocation_id.clone(),
            producer_system: request.producer_system.clone(),
            started_at: request.started_at,
            finished_at: request.finished_at,
            input_digest: request.input_digest.clone(),
            output_digest: request.output_digest.clone(),
            external_provenance_ids: request.external_provenance_ids.clone(),
            knowledge_snapshot: request.knowledge_snapshot,
            status: request.status.clone(),
            signature: request.signature.clone(),
            commit_seq: seq,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::RecordExecution { receipt },
            "execution.record",
            "execution.recorded",
            &id,
            1,
        )
    }

    pub fn provenance_ref(&self, tenant: &str, id: &str) -> Result<ExternalProvenanceRef> {
        self.state
            .read()
            .map_err(lock_error)?
            .resource
            .provenance
            .get(id)
            .filter(|item| item.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn execution_receipt(&self, tenant: &str, id: &str) -> Result<ExecutionReceipt> {
        self.state
            .read()
            .map_err(lock_error)?
            .resource
            .receipts
            .get(id)
            .filter(|item| item.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn outbox_for_consumer(
        &self,
        tenant: &str,
        consumer: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<Vec<OutboxEvent>> {
        if consumer.trim().is_empty() || consumer.len() > 512 {
            return Err(Error::InvalidInput(
                "consumer must contain 1..512 bytes".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let cursor = state
            .delivery
            .outbox_cursors
            .get(&(tenant.to_owned(), consumer.to_owned()))
            .map_or(0, |item| item.acknowledged_seq);
        let start = after_seq.map_or(cursor, |requested| requested.max(cursor));
        Ok(state
            .delivery
            .outbox
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > start)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn ack_outbox(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OutboxAckRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        if request.consumer.trim().is_empty() || request.consumer.len() > 512 {
            return Err(Error::InvalidInput(
                "consumer must contain 1..512 bytes".into(),
            ));
        }
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .delivery
            .outbox_cursors
            .get(&(tenant.to_owned(), request.consumer.clone()))
            .map_or(0, |item| item.acknowledged_seq);
        if request.acknowledged_seq < current || request.acknowledged_seq > state.commit_seq {
            return Err(Error::Conflict(
                "outbox acknowledgement must be monotonic and not exceed durable head".into(),
            ));
        }
        drop(state);
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::AckOutbox {
                consumer: request.consumer.clone(),
                acknowledged_seq: request.acknowledged_seq,
            },
            "outbox.ack",
            "",
            &format!("outbox-cursor:{}", request.consumer),
            request.acknowledged_seq,
        )
    }

    pub(super) fn integration_replay(
        &self,
        tenant: &str,
        idempotency_key: &str,
    ) -> Result<Option<ManagedWriteResponse>> {
        Ok(self
            .state
            .read()
            .map_err(lock_error)?
            .resource
            .integration_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .map(|mut response| {
                response.idempotent_replay = true;
                response
            }))
    }

    pub(super) fn integration_replay_for_request(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request_digest: &str,
    ) -> Result<Option<ManagedWriteResponse>> {
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.to_owned(), idempotency_key.to_owned());
        let Some(response) = state.resource.integration_idempotency.get(&key) else {
            if state
                .resource
                .integration_request_digests
                .contains_key(&key)
            {
                return Err(corrupt_message(
                    "integration request digest has no idempotency response",
                ));
            }
            return Ok(None);
        };
        let stored = state
            .resource
            .integration_request_digests
            .get(&key)
            .ok_or_else(|| {
                Error::Conflict(
                    "idempotency key belongs to an operation without an exact request digest"
                        .into(),
                )
            })?;
        if stored != request_digest {
            return Err(Error::Conflict(
                "idempotency key was used with a different request".into(),
            ));
        }
        let mut response = response.clone();
        response.idempotent_replay = true;
        Ok(Some(response))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
    ) -> Result<ManagedWriteResponse> {
        self.commit_integration_as(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            tenant,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_with_request_digest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request_digest: String,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
    ) -> Result<ManagedWriteResponse> {
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            tenant,
            Some(request_digest),
            None,
        )
        .map(|(response, _)| response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_with_reclamation_receipt(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request_digest: String,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            tenant,
            Some(request_digest),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_as(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        audit_subject: &str,
    ) -> Result<ManagedWriteResponse> {
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            audit_subject,
            None,
            None,
        )
        .map(|(response, _)| response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_as_with_request_digest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        audit_subject: &str,
        request_digest: Option<String>,
        deadline: Option<Deadline>,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        self.commit_integration_with_participant(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            audit_subject,
            request_digest,
            deadline,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_with_participant(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        audit_subject: &str,
        request_digest: Option<String>,
        deadline: Option<Deadline>,
        participant: Option<&mut dyn integration_participant::IntegrationCommitParticipant>,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        self.commit_integration_with_resources(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            audit_subject,
            request_digest,
            deadline,
            participant,
            None,
        )
    }

    /// Existing durable coordinator with an optional caller-owned reclamation
    /// ledger. No independent WAL/audit/Storage implementation for terminal APIs.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_with_resources(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        audit_subject: &str,
        request_digest: Option<String>,
        deadline: Option<Deadline>,
        mut participant: Option<&mut dyn integration_participant::IntegrationCommitParticipant>,
        reclamation_work: Option<&mut ResourceBudget>,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        verification::check_deadline(deadline)?;
        if audit_subject.trim() != audit_subject
            || audit_subject.is_empty()
            || audit_subject.len() > 512
            || audit_subject.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(Error::InvalidInput(
                "audit subject must contain 1..=512 canonical bytes".into(),
            ));
        }
        if request_digest.as_deref().is_some_and(|digest| {
            digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            return Err(Error::InvalidInput(
                "integration request digest must be 64 lowercase hexadecimal characters".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        let retention_admission = retention_catalog_admission::prepare(
            &state.catalog.retention_catalog,
            &operation,
            seq,
        )?;
        drop(state);
        let reclamation = match reclamation_work {
            Some(work) => Some(artifact_reclamation::ReclamationBatch::prepare(
                self, &operation, seq, work,
            )?),
            None => artifact_reclamation::ReclamationBatch::prepare_default(self, &operation, seq)?,
        };
        let now = now_millis();
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.to_owned(),
            subject: audit_subject.to_owned(),
            object_ids: vec![aggregate_id.to_owned()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = (!event_type.is_empty()).then(|| OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.to_owned(),
            aggregate_id: aggregate_id.to_owned(),
            commit_seq: seq,
            created_at: now,
        });
        let record = IntegrationRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest,
            operation,
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        if let Some(participant) = participant.as_deref_mut() {
            participant.prepare(self, &durable)?;
        }
        let prepared = self.prepare_storage_record(&durable)?;
        #[cfg(test)]
        self.pause_integration_storage_prepared()?;
        if let Some(batch) = &reclamation {
            batch.check_ready()?;
        }
        // Last cancellation boundary. Once WAL starts, finish/fence the durable
        // operation instead of abandoning apply because the deadline elapsed.
        verification::check_deadline(deadline)?;
        let mut participant_guard =
            integration_participant::ParticipantCommitGuard::new(self, participant.is_some());
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        if let Err(error) = apply_integration_record_with_retention_admission(
            &mut state,
            record,
            retention_admission,
        ) {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(error);
        }
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = if let Some(participant) = participant {
            participant
                .synchronize(self, &durable)
                .map_err(|_| Error::RecoveryRequired {
                    code: "RETENTION_SWITCH_INSTALL".into(),
                    message: "durable retention switch requires runtime recovery".into(),
                })?;
            if index_sync_failed {
                return Err(Error::RecoveryRequired {
                    code: "RETENTION_SWITCH_INDEX_SYNC".into(),
                    message: "durable retention switch requires recovery after index synchronization failure".into(),
                });
            }
            participant_guard.complete();
            false
        } else {
            !self.synchronize_retention_after_commit(&durable, seq)
        };
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        #[cfg(test)]
        if reclamation.is_some() {
            self.pause_reclamation_committed()?;
        }
        let report = reclamation.map_or_else(ArtifactReconcileReport::default, |batch| {
            batch.finish(
                self,
                !index_sync_failed && !retention_sync_failed && self.is_ready(),
            )
        });
        Ok((
            ManagedWriteResponse {
                id: aggregate_id.to_owned(),
                version,
                commit_seq: seq,
                trace_id: audit.id,
                idempotent_replay: false,
            },
            report,
        ))
    }
}

pub(super) fn validate_integration_identity(tenant: &str, idempotency_key: &str) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.trim().is_empty() || idempotency_key.len() > 512
    {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ));
    }
    if idempotency_key.starts_with(memory_ttl::internal_ttl_idempotency_prefix())
        || idempotency_key.starts_with(artifact_retention::internal_retention_idempotency_prefix())
    {
        return Err(Error::InvalidInput(
            "idempotency key uses a reserved internal namespace".into(),
        ));
    }
    Ok(())
}

fn validate_resource_valid_time(attributes: &BTreeMap<String, serde_json::Value>) -> Result<()> {
    let valid_from = match attributes.get("valid_from") {
        None | Some(serde_json::Value::Null) => i64::MIN,
        Some(value) => value.as_i64().ok_or_else(|| {
            Error::InvalidInput("valid_from must be a signed 64-bit integer or null".into())
        })?,
    };
    let valid_to = match attributes.get("valid_to") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(value.as_i64().ok_or_else(|| {
            Error::InvalidInput("valid_to must be a signed 64-bit integer or null".into())
        })?),
    };
    if valid_to.is_some_and(|end| end <= valid_from) {
        return Err(Error::InvalidInput(
            "valid_to must be greater than valid_from".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_resource_references(
    state: &State,
    tenant: &str,
    payload: &ResourcePayload,
) -> Result<()> {
    if let ResourcePayload::Chunk { artifact_id, .. } = payload {
        let valid = state
            .resource
            .resources
            .get(artifact_id)
            .is_some_and(|item| {
                item.tenant_id == tenant
                    && !item.deleted
                    && matches!(item.payload, ResourcePayload::Artifact { .. })
            });
        if !valid {
            return Err(Error::InvalidInput(
                "chunk artifact does not exist in tenant".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_entity_identity(
    state: &State,
    tenant: &str,
    id: &str,
    payload: &ResourcePayload,
) -> Result<()> {
    if let ResourcePayload::Entity { canonical_id, .. } = payload
        && state.resource.resources.values().any(|item| {
            item.id != id
                && item.tenant_id == tenant
                && !item.deleted
                && matches!(
                    &item.payload,
                    ResourcePayload::Entity {
                        canonical_id: existing,
                        ..
                    } if existing == canonical_id
                )
        })
    {
        return Err(Error::Conflict(
            "entity canonical_id already exists in tenant".into(),
        ));
    }
    Ok(())
}
