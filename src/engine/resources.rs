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
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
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
            .resources
            .get(&id)
            .is_some_and(|item| item.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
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
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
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
        let authority =
            authority::AuthoritySnapshot::capture(&self.storage, state.commit_seq, snapshot)?;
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
        let authority =
            authority::AuthoritySnapshot::capture(&self.storage, state.commit_seq, snapshot)?;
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
            authority.resources(tenant, limit, |object| {
                resource_matches(object, &request.filter)
            })?
        };
        values.sort_by(|left, right| left.id.cmp(&right.id));
        values.truncate(limit);
        Ok(values)
    }

    pub fn upsert_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        for provenance_id in &request.provenance_ids {
            if state
                .provenance
                .get(provenance_id)
                .is_none_or(|item| item.tenant_id != tenant)
            {
                return Err(Error::InvalidInput(
                    "memory provenance reference does not exist in tenant".into(),
                ));
            }
        }
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "memory"));
        if state
            .memories
            .get(&id)
            .is_some_and(|item| item.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
            .memories
            .get(&id)
            .filter(|item| item.tenant_id == tenant);
        let version = match (existing, request.expected_version) {
            (None, None) => 1,
            (Some(item), Some(expected)) if !item.deleted && item.version == expected => {
                expected + 1
            }
            (None, Some(_)) => return Err(Error::NotFound),
            _ => return Err(Error::Conflict("memory expected_version mismatch".into())),
        };
        let seq = next_sequence(&state)?;
        drop(state);
        let memory = MemoryRecord {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            kind: request.kind,
            agent_id: request.agent_id.clone(),
            content: request.content.clone(),
            text: request.text.clone(),
            source_digest: request.source_digest.clone(),
            provenance_ids: request.provenance_ids.clone(),
            expires_at: request.expires_at,
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertMemory { memory },
            "memory.upsert",
            "memory.changed",
            &id,
            version,
        )
    }

    pub fn memories(&self, tenant: &str, agent_id: Option<&str>) -> Result<Vec<MemoryRecord>> {
        let now = now_millis();
        let state = self.state.read().map_err(lock_error)?;
        let mut values: Vec<_> = state
            .memories
            .values()
            .filter(|item| {
                item.tenant_id == tenant
                    && !item.deleted
                    && item.expires_at.is_none_or(|expiry| now < expiry)
                    && agent_id.is_none_or(|expected| item.agent_id == expected)
            })
            .cloned()
            .collect();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(values)
    }

    pub fn delete_memory(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .memories
            .get(id)
            .filter(|item| item.tenant_id == tenant && !item.deleted)
            .cloned()
            .ok_or(Error::NotFound)?;
        if current.version != request.expected_version {
            return Err(Error::Conflict("memory expected_version mismatch".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let memory = MemoryRecord {
            version: current.version + 1,
            system_from: seq,
            system_to: None,
            deleted: true,
            ..current
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::DeleteMemory { memory },
            "memory.delete",
            "memory.deleted",
            id,
            request.expected_version + 1,
        )
    }

    pub fn register_provenance(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        if state.provenance.values().any(|item| {
            item.tenant_id == tenant
                && item.kind == request.kind
                && item.external_id == request.external_id
                && item.version == request.version
        }) {
            return Err(Error::Conflict(
                "provenance kind/external_id/version already exists".into(),
            ));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let id = resource_id(tenant, "provenance");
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
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        for id in &request.external_provenance_ids {
            if state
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
            .receipts
            .values()
            .any(|item| item.tenant_id == tenant && item.invocation_id == request.invocation_id)
        {
            return Err(Error::Conflict("invocation ID already exists".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let id = resource_id(tenant, "execution");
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
            .outbox_cursors
            .get(&(tenant.to_owned(), consumer.to_owned()))
            .map_or(0, |item| item.acknowledged_seq);
        let start = after_seq.map_or(cursor, |requested| requested.max(cursor));
        Ok(state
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
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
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
            .integration_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .map(|mut response| {
                response.idempotent_replay = true;
                response
            }))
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
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis();
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.to_owned(),
            subject: tenant.to_owned(),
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
            operation,
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_integration_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagedWriteResponse {
            id: aggregate_id.to_owned(),
            version,
            commit_seq: seq,
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }
}

pub(super) fn validate_integration_identity(tenant: &str, idempotency_key: &str) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.trim().is_empty() || idempotency_key.len() > 512
    {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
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
        let valid = state.resources.get(artifact_id).is_some_and(|item| {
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
        && state.resources.values().any(|item| {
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
