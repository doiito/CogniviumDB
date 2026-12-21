use super::object_policy::ControlQueryBinding;
use super::*;

pub(super) const AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN: &str =
    "cognivium.http.resource-write.v1";
pub(super) const AUTHENTICATED_RESOURCE_DELETE_DIGEST_DOMAIN: &str =
    "cognivium.http.resource-delete.v1";

#[derive(Clone, Copy)]
pub(crate) struct AuthenticatedWriteIdentity<'a> {
    pub subject: &'a str,
    pub policy_generation: u64,
    pub context_digest: &'a [u8; 32],
    pub purpose: Option<&'a str>,
    pub workspace: Option<&'a str>,
    pub object_security: Option<&'a Arc<ObjectSecurityAnchorControl>>,
    pub verifier: &'a dyn QueryIdentityVerifier,
    pub deadline: Deadline,
}

impl Database {
    #[cfg(test)]
    pub(crate) fn test_integration_record(&self, sequence: u64) -> Result<IntegrationRecord> {
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        // Durable WAL records are point-read from the current authority view;
        // the requested record sequence is independently bounded below.
        let snapshot =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        let mut record = None;
        snapshot.visit_durable_record_bytes(
            CommitSeq(sequence),
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
            &mut |bytes| {
                if record.is_some() {
                    return Err(corrupt_message("duplicate integration test record"));
                }
                let durable: DurableRecord = serde_json::from_slice(bytes)?;
                let DurableRecord::Integration(value) = durable else {
                    return Err(corrupt_message("test record is not an integration record"));
                };
                record = Some(*value);
                Ok(())
            },
        )?;
        record.ok_or_else(|| corrupt_message("integration test record is missing"))
    }

    #[cfg(test)]
    pub(crate) fn test_validate_event_hook_record(&self, record: &IntegrationRecord) -> Result<()> {
        let state = self.state.read().map_err(lock_error)?;
        hook_rules::validate_business_outbox_route(&state, record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_consolidation_envelope(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        memory_consolidation::validate_consolidation_envelope(record, &record.audit.subject)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_memory_feedback_envelope(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        memory_feedback::validate_feedback_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_memory_feedback_adjudication_envelope(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        memory_feedback_adjudication::validate_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_provenance_execution_envelope(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        provenance_execution::validate_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_semantic_document_envelope(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        encrypted_semantic::validate_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_trigger_audit_record(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        let state = self.state.read().map_err(lock_error)?;
        hook_rules::validate_trigger_audit(&state, record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_resource_hook_record(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        let state = self.state.read().map_err(lock_error)?;
        hook_rules::validate_record_stamp(&state, record)
    }

    #[cfg(test)]
    pub(crate) fn test_transfer_resource_write_admission(
        &self,
        target: &Database,
        record: &IntegrationRecord,
    ) -> Result<()> {
        let admission = self
            .state
            .read()
            .map_err(lock_error)?
            .object_policies
            .prepare_resource_write(record)?;
        target
            .state
            .read()
            .map_err(lock_error)?
            .object_policies
            .verify_resource_write(admission, record)
    }

    #[cfg(test)]
    pub(crate) fn test_prepare_resource_write_without_capacity(
        &self,
        record: &IntegrationRecord,
    ) -> Result<()> {
        let memory = self.resource_governor.retained_memory();
        let usage = memory.usage();
        let held = memory
            .reserve(usage.limit - usage.used)
            .map_err(|_| corrupt_message("resource-write capacity test could not fill parent"))?;
        let result = self
            .state
            .read()
            .map_err(lock_error)?
            .object_policies
            .prepare_resource_write(record)
            .map(drop);
        drop(held);
        result
    }

    pub(crate) fn retain_write_identity(&self) -> Result<cognivium_common::MemoryReservation> {
        self.resource_governor
            .retained_memory()
            .reserve(64 * 1024)
            .map_err(|_| Error::Backpressure {
                code: "WRITE_IDENTITY_BUDGET".into(),
                message: "write identity memory unavailable".into(),
            })
    }

    fn enforce_native_resource_write_fence(
        &self,
        tenant: &str,
        has_security_binding: bool,
    ) -> Result<()> {
        if !has_security_binding
            && self
                .state
                .read()
                .map_err(lock_error)?
                .object_policies
                .governs_resource_writes(tenant)?
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    fn existing_write_object(
        &self,
        tenant: &str,
        id: &str,
        requested: Option<&ResourcePayload>,
    ) -> Result<ResourceObject> {
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .resource
            .resources
            .get(id)
            .filter(|object| object.tenant_id == tenant)
            .ok_or(Error::Forbidden)?;
        let target = ObjectLabelTarget::for_resource(id, &current.payload);
        if requested
            .is_some_and(|payload| ObjectLabelTarget::for_resource(id, payload).kind != target.kind)
        {
            return Err(Error::Forbidden);
        }
        Ok(current.clone())
    }

    fn prepare_current_resource_write(
        &self,
        tenant: &str,
        current: &ResourceObject,
        identity: AuthenticatedWriteIdentity<'_>,
        binding: &ControlQueryBinding,
        request_reason: Option<&str>,
    ) -> Result<ResourceWriteAuthorization> {
        let policy = self
            .load_current_object_policy(tenant, identity.deadline)?
            .ok_or(Error::Forbidden)?;
        let authorization = self.authorize_existing_resource_write(
            tenant,
            current,
            &policy,
            identity,
            request_reason,
        )?;
        binding.verify(self, identity.deadline)?;
        identity.verifier.verify(identity.deadline)?;
        Ok(authorization)
    }

    pub fn upsert_resource(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.upsert_resource_with_identity(tenant, idempotency_key, request, tenant, None, None)
    }

    /// The HTTP extractor owns this identity. A business request cannot supply
    /// the audit subject or turn its attributes into trusted object labels.
    pub(crate) fn upsert_resource_authenticated(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
        identity: AuthenticatedWriteIdentity<'_>,
    ) -> Result<ManagedWriteResponse> {
        let digest = authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
            tenant,
            identity.subject,
            identity.policy_generation,
            identity.context_digest,
            request,
        )?;
        self.upsert_resource_with_identity(
            tenant,
            idempotency_key,
            request,
            identity.subject,
            Some(digest),
            Some(identity),
        )
    }

    fn upsert_resource_with_identity(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
        audit_subject: &str,
        request_digest: Option<String>,
        identity: Option<AuthenticatedWriteIdentity<'_>>,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.payload.validate().map_err(resource_error)?;
        validate_resource_valid_time(&request.attributes)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(identity) = identity {
            identity.verifier.verify(identity.deadline)?;
        }
        let binding = identity
            .and_then(|identity| identity.object_security.map(|control| (identity, control)))
            .map(|(identity, control)| control.query_binding(self, tenant, identity.deadline))
            .transpose()?;
        self.enforce_native_resource_write_fence(tenant, binding.is_some())?;
        let replay = match request_digest.as_deref() {
            Some(digest) => self.integration_replay_for_request(tenant, idempotency_key, digest)?,
            None => self.integration_replay(tenant, idempotency_key)?,
        };
        if let Some(response) = replay {
            if let (Some(identity), Some(binding)) = (identity, binding.as_ref()) {
                let current =
                    self.existing_write_object(tenant, &response.id, Some(&request.payload))?;
                self.prepare_current_resource_write(tenant, &current, identity, binding, None)?;
            }
            return Ok(response);
        }
        let authorization = if let (Some(identity), Some(binding), Some(id)) =
            (identity, binding.as_ref(), request.id.as_deref())
        {
            let current = {
                let state = self.state.read().map_err(lock_error)?;
                state
                    .resource
                    .resources
                    .get(id)
                    .map(|object| {
                        if object.tenant_id != tenant {
                            return Err(Error::Forbidden);
                        }
                        Ok(object.clone())
                    })
                    .transpose()?
            };
            if let Some(current) = current {
                let target = ObjectLabelTarget::for_resource(id, &current.payload);
                if ObjectLabelTarget::for_resource(id, &request.payload).kind != target.kind {
                    return Err(Error::Forbidden);
                }
                Some(
                    self.prepare_current_resource_write(tenant, &current, identity, binding, None)?,
                )
            } else {
                None
            }
        } else {
            None
        };
        let state = self.state.read().map_err(lock_error)?;
        let requested_existing = request
            .id
            .as_deref()
            .and_then(|id| state.resource.resources.get(id));
        if requested_existing.is_some_and(|item| item.tenant_id != tenant) {
            return Err(Error::NotFound);
        }
        let effect = hook_rules::select_resource_write_effect(
            &state,
            hook_rules::ResourceIdSelection {
                tenant,
                audit_subject,
                payload: &request.payload,
                request_id_implicit: request.id.is_none(),
                existing: requested_existing.is_some(),
                identity_verifier: identity.map(|identity| identity.verifier),
                deadline: identity.map(|identity| identity.deadline),
                now: now_millis(),
            },
        )?;
        let id = request
            .id
            .clone()
            .or(effect.derived_id)
            .unwrap_or_else(|| resource_id(tenant, request.payload.type_name()));
        let (effective_payload, resource_list_transformation) = match effect.list_field {
            Some(field) => {
                let (payload, proof) = resource_hook_transform::prepare(&request.payload, field)?;
                (payload, Some(proof))
            }
            None => (request.payload.clone(), None),
        };
        validate_resource_references(&state, tenant, &effective_payload)?;
        validate_resource_shapes(&state, tenant, &id, &effective_payload, &request.attributes)?;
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
        validate_entity_identity(&state, tenant, &id, &effective_payload)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let object = ResourceObject {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            payload: effective_payload,
            attributes: request.attributes.clone(),
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        let (operation, action) = if version == 1 && binding.is_some() {
            let identity = identity.expect("binding requires authenticated identity");
            let policy = self
                .load_current_object_policy(tenant, identity.deadline)?
                .ok_or(Error::Forbidden)?;
            let target = ObjectLabelTarget::for_resource(&id, &object.payload);
            let mut application = self.prepare_created_label_application(
                tenant,
                &target,
                &policy,
                identity,
                request.id.is_none(),
            )?;
            application.resource_list_transformation = resource_list_transformation;
            policy.verify_current(self)?;
            (
                IntegrationOperation::CreateLabeledResource {
                    object,
                    application: Box::new(application),
                    security_outbox: OutboxEvent {
                        id: String::new(),
                        tenant_id: String::new(),
                        event_type: String::new(),
                        aggregate_id: String::new(),
                        commit_seq: 0,
                        created_at: 0,
                        hook: None,
                    },
                },
                "resource.create_labeled",
            )
        } else if let Some(mut authorization) = authorization {
            authorization.resource_list_transformation = resource_list_transformation;
            (
                IntegrationOperation::WriteAuthorizedResource {
                    object,
                    authorization: Box::new(authorization),
                },
                "resource.upsert",
            )
        } else {
            (
                IntegrationOperation::UpsertResource { object },
                "resource.upsert",
            )
        };
        self.commit_integration_with_resources(
            tenant,
            idempotency_key,
            operation,
            action,
            "resource.changed",
            &id,
            version,
            audit_subject,
            request_digest,
            identity.map(|identity| identity.deadline),
            None,
            None,
            binding.as_ref(),
            identity.map(|identity| identity.verifier),
        )
        .map(|(response, _)| response)
    }

    pub fn delete_resource(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.delete_resource_with_identity(tenant, id, idempotency_key, request, tenant, None, None)
    }

    pub(crate) fn delete_resource_authenticated(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
        identity: AuthenticatedWriteIdentity<'_>,
    ) -> Result<ManagedWriteResponse> {
        let digest = authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_DELETE_DIGEST_DOMAIN,
            tenant,
            identity.subject,
            identity.policy_generation,
            identity.context_digest,
            &(id, request),
        )?;
        self.delete_resource_with_identity(
            tenant,
            id,
            idempotency_key,
            request,
            identity.subject,
            Some(digest),
            Some(identity),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn delete_resource_with_identity(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
        audit_subject: &str,
        request_digest: Option<String>,
        identity: Option<AuthenticatedWriteIdentity<'_>>,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(identity) = identity {
            identity.verifier.verify(identity.deadline)?;
        }
        let binding = identity
            .and_then(|identity| identity.object_security.map(|control| (identity, control)))
            .map(|(identity, control)| control.query_binding(self, tenant, identity.deadline))
            .transpose()?;
        self.enforce_native_resource_write_fence(tenant, binding.is_some())?;
        let replay = match request_digest.as_deref() {
            Some(digest) => self.integration_replay_for_request(tenant, idempotency_key, digest)?,
            None => self.integration_replay(tenant, idempotency_key)?,
        };
        if let Some(response) = replay {
            if let (Some(identity), Some(binding)) = (identity, binding.as_ref()) {
                if response.id != id {
                    return Err(Error::Forbidden);
                }
                let current = self.existing_write_object(tenant, id, None)?;
                self.prepare_current_resource_write(
                    tenant,
                    &current,
                    identity,
                    binding,
                    Some(&request.reason),
                )?;
            }
            return Ok(response);
        }
        let authorization = if let (Some(identity), Some(binding)) = (identity, binding.as_ref()) {
            let current = self.existing_write_object(tenant, id, None)?;
            Some(self.prepare_current_resource_write(
                tenant,
                &current,
                identity,
                binding,
                Some(&request.reason),
            )?)
        } else {
            None
        };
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
        let operation = match authorization {
            Some(authorization) => IntegrationOperation::WriteAuthorizedResource {
                object,
                authorization: Box::new(authorization),
            },
            None => IntegrationOperation::DeleteResource { object },
        };
        self.commit_integration_with_resources(
            tenant,
            idempotency_key,
            operation,
            "resource.delete",
            "resource.deleted",
            id,
            request.expected_version + 1,
            audit_subject,
            request_digest,
            identity.map(|identity| identity.deadline),
            None,
            None,
            binding.as_ref(),
            identity.map(|identity| identity.verifier),
        )
        .map(|(response, _)| response)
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
        let prepared = provenance_execution::prepare_provenance_request(
            tenant,
            idempotency_key,
            request,
            None,
        )?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        if let Some(response) = provenance_execution::replay_provenance(
            &state,
            tenant,
            idempotency_key,
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        let seq = next_sequence(&state)?;
        let plan = provenance_execution::plan_provenance(&state, tenant, request, prepared, seq)?;
        let operation = plan.operation().clone();
        let id = plan.id().to_owned();
        let request_digest = plan.request_digest().to_owned();
        drop(state);
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            "provenance.register",
            "provenance.registered",
            &id,
            1,
            tenant,
            Some(request_digest),
            Some(deadline),
        )
        .map(|(response, _)| response)
    }

    pub fn record_execution(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        let prepared = provenance_execution::prepare_execution_request(
            tenant,
            idempotency_key,
            request,
            None,
        )?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        if let Some(response) = provenance_execution::replay_execution(
            &state,
            tenant,
            idempotency_key,
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        let seq = next_sequence(&state)?;
        let plan = provenance_execution::plan_execution(&state, tenant, request, prepared, seq)?;
        let operation = plan.operation().clone();
        let id = plan.id().to_owned();
        let request_digest = plan.request_digest().to_owned();
        drop(state);
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            operation,
            "execution.record",
            "execution.recorded",
            &id,
            1,
            tenant,
            Some(request_digest),
            Some(deadline),
        )
        .map(|(response, _)| response)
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
        outbox_page::page(&state.delivery.outbox, tenant, start, limit)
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
    pub(super) fn commit_semantic_integration(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        deadline: Deadline,
        admission: semantic_write_memory::SemanticOperationAdmission,
    ) -> Result<ManagedWriteResponse> {
        self.commit_integration_with_resources_and_gate(
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            tenant,
            None,
            Some(deadline),
            None,
            None,
            None,
            None,
            None,
            Some(admission),
        )
        .map(|(response, _)| response)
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
            None,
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
        participant: Option<&mut dyn integration_participant::IntegrationCommitParticipant>,
        reclamation_work: Option<&mut ResourceBudget>,
        source_binding: Option<&ControlQueryBinding>,
        identity_verifier: Option<&dyn QueryIdentityVerifier>,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        self.commit_integration_with_resources_and_gate(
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
            reclamation_work,
            source_binding,
            identity_verifier,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_integration_with_resources_and_gate(
        &self,
        tenant: &str,
        idempotency_key: &str,
        mut operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
        audit_subject: &str,
        request_digest: Option<String>,
        deadline: Option<Deadline>,
        mut participant: Option<&mut dyn integration_participant::IntegrationCommitParticipant>,
        reclamation_work: Option<&mut ResourceBudget>,
        source_binding: Option<&ControlQueryBinding>,
        identity_verifier: Option<&dyn QueryIdentityVerifier>,
        final_gate: Option<&dyn Fn() -> Result<()>>,
        semantic_operation_admission: Option<semantic_write_memory::SemanticOperationAdmission>,
    ) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
        verification::check_deadline(deadline)?;
        let query_audit = matches!(operation, IntegrationOperation::RecordQueryAudit { .. });
        semantic_write_memory::validate_operation_admission(
            &operation,
            semantic_operation_admission.as_ref(),
        )?;
        if query_audit && final_gate.is_none() {
            return Err(Error::Forbidden);
        }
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
        let hook_stamp = {
            let state = self.state.read().map_err(lock_error)?;
            hook_rules::check_resource_write(
                &state,
                &operation,
                tenant,
                audit_subject,
                identity_verifier,
                deadline,
                now,
            )?
        };
        let mut audit = AuditEvent {
            id: if query_audit {
                idempotency_key.to_owned()
            } else {
                resource_id(tenant, "audit")
            },
            tenant_id: tenant.to_owned(),
            action: action.to_owned(),
            subject: audit_subject.to_owned(),
            object_ids: if query_audit {
                Vec::new()
            } else {
                vec![aggregate_id.to_owned()]
            },
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
            hook: None,
        };
        audit.hook = {
            let state = self.state.read().map_err(lock_error)?;
            hook_rules::tag_resource_audit(&state, &operation, &audit, identity_verifier, deadline)?
        };
        let mut outbox = (!event_type.is_empty()).then(|| OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.to_owned(),
            aggregate_id: aggregate_id.to_owned(),
            commit_seq: seq,
            created_at: now,
            hook: None,
        });
        let event_hook = match outbox.as_ref() {
            Some(business) => {
                let state = self.state.read().map_err(lock_error)?;
                hook_rules::route_business_outbox(
                    &state,
                    &operation,
                    business,
                    tenant,
                    audit_subject,
                    identity_verifier,
                    deadline,
                )?
            }
            None => None,
        };
        if let Some(outbox) = &mut outbox {
            outbox.hook = event_hook;
        }
        let format_eight = matches!(
            operation,
            IntegrationOperation::UpsertMemory { .. } | IntegrationOperation::DeleteMemory { .. }
        ) && outbox
            .as_ref()
            .and_then(|business| business.hook.as_ref())
            .is_some();
        let format_nine = matches!(operation, IntegrationOperation::ConsolidateMemory { .. })
            && outbox
                .as_ref()
                .and_then(|business| business.hook.as_ref())
                .is_some();
        let format_ten = matches!(operation, IntegrationOperation::RecordMemoryFeedback { .. })
            && outbox
                .as_ref()
                .and_then(|business| business.hook.as_ref())
                .is_some();
        let format_eleven = matches!(
            operation,
            IntegrationOperation::AdjudicateMemoryFeedback { .. }
        ) && outbox
            .as_ref()
            .and_then(|business| business.hook.as_ref())
            .is_some();
        let format_twelve = matches!(
            operation,
            IntegrationOperation::RegisterProvenance { .. }
                | IntegrationOperation::RecordExecution { .. }
        ) && outbox
            .as_ref()
            .and_then(|business| business.hook.as_ref())
            .is_some();
        let format_thirteen = matches!(
            operation,
            IntegrationOperation::UpsertSemanticDocument { .. }
        ) && outbox
            .as_ref()
            .and_then(|business| business.hook.as_ref())
            .is_some();
        let format_two = matches!(
            operation,
            IntegrationOperation::CreateLabeledResource { .. }
                | IntegrationOperation::WriteAuthorizedResource { .. }
        );
        let format_six = match &operation {
            IntegrationOperation::CreateLabeledResource { application, .. } => {
                application.resource_list_transformation.is_some()
            }
            IntegrationOperation::WriteAuthorizedResource { authorization, .. } => {
                authorization.resource_list_transformation.is_some()
            }
            _ => false,
        };
        if let IntegrationOperation::CreateLabeledResource {
            application,
            security_outbox,
            ..
        } = &mut operation
        {
            let label_id = object_labels::identity(tenant, &application.value.target)?;
            audit.object_ids.push(label_id.clone());
            *security_outbox = OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.to_owned(),
                event_type: "security.labels.changed".into(),
                aggregate_id: label_id,
                commit_seq: seq,
                created_at: now,
                hook: None,
            };
        }
        if let IntegrationOperation::AdjudicateMemoryFeedback { adjudication } = &operation {
            if audit.object_ids.as_slice() != [adjudication.feedback_id.as_str()] {
                return Err(Error::InvalidInput(
                    "feedback adjudication aggregate must be its feedback ID".into(),
                ));
            }
            audit.object_ids.push(adjudication.id.clone());
        }
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: if operation.requires_encrypted_retention_record_format() {
                ENCRYPTED_RETENTION_RECORD_FORMAT
            } else if query_audit {
                4
            } else if matches!(operation, IntegrationOperation::PublishHookRule { .. }) {
                3
            } else if matches!(operation, IntegrationOperation::RotateHookTrust { .. }) {
                14
            } else if format_six {
                6
            } else if format_two {
                2
            } else if format_eight {
                8
            } else if format_nine {
                9
            } else if format_ten {
                10
            } else if format_eleven {
                11
            } else if format_twelve {
                12
            } else if format_thirteen {
                13
            } else {
                1
            },
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest,
            hook_stamp,
            operation,
            audit: audit.clone(),
            outbox,
        };
        #[cfg(test)]
        if semantic_operation_admission.is_some() {
            self.pause_semantic_operation_prepared()?;
        }
        let semantic_payload_admission = semantic_operation_admission
            .as_ref()
            .map(|admission| {
                admission.validate(&record.operation)?;
                semantic_write_memory::prepare_durable_payload_admission(
                    &record,
                    self.resource_governor.retained_memory(),
                )
            })
            .transpose()?;
        #[cfg(test)]
        if semantic_payload_admission.is_some() {
            self.pause_semantic_payload_prepared()?;
        }
        let semantic_document_admission = {
            let state = self.state.read().map_err(lock_error)?;
            persistence::prepare_semantic_document_state_admission(&state, &record)?
        };
        let projection_rows_admission = {
            let state = self.state.read().map_err(lock_error)?;
            persistence::prepare_projection_rows_delta_admission(&state, &record)?
        };
        let memory_state_admission = {
            let state = self.state.read().map_err(lock_error)?;
            persistence::prepare_memory_state_admissions(&state, &record)?
        };
        let resource_catalog_admission = {
            let state = self.state.read().map_err(lock_error)?;
            persistence::prepare_resource_catalog_admission(&state, &record)?
        };
        let policy_admission = if record.operation.is_security_transaction() {
            let state = self.state.read().map_err(lock_error)?;
            object_policy::prepare_admission(&state.object_policies, &record)?
        } else {
            None
        };
        let hook_admission = {
            let state = self.state.read().map_err(lock_error)?;
            hook_rules::prepare_change(&state, &record)?
        };
        let hook_trust_admission = {
            let state = self.state.read().map_err(lock_error)?;
            hook_trust::prepare_online(&state, &record)?
        };
        #[cfg(feature = "fault-injection")]
        let hook_commit_fault_target = hook_commit_faults::target_for_record(
            &record,
            hook_admission.is_some(),
            hook_trust_admission.is_some(),
        );
        let resource_write_admission = if matches!(
            record.operation,
            IntegrationOperation::WriteAuthorizedResource { .. }
        ) {
            let state = self.state.read().map_err(lock_error)?;
            Some(state.object_policies.prepare_resource_write(&record)?)
        } else {
            None
        };
        let neutral_transition = policy_admission
            .as_ref()
            .and_then(|admission| admission.neutral_transition(&record));
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        if let Some(admission) = &semantic_payload_admission {
            admission.validate(&record)?;
        }
        if let Some(participant) = participant.as_deref_mut() {
            participant.prepare(self, &durable)?;
        }
        let history_link = policy_admission
            .as_ref()
            .map(|a| a.history_link(tenant))
            .transpose()?;
        let prepared = self.prepare_storage_record_context(&durable, history_link, deadline)?;
        #[cfg(test)]
        self.pause_integration_storage_prepared()?;
        if let Some(batch) = &reclamation {
            batch.check_ready()?;
        }
        // Last cancellation boundary. Once WAL starts, finish/fence the durable
        // operation instead of abandoning apply because the deadline elapsed.
        verification::check_deadline(deadline)?;
        if let Some(verifier) = identity_verifier {
            let original = deadline.ok_or_else(|| {
                Error::InvalidInput("write identity requires an absolute deadline".into())
            })?;
            verifier.verify(original)?;
        }
        if let Some(binding) = source_binding {
            let original = deadline.ok_or_else(|| {
                Error::InvalidInput("source binding requires an absolute deadline".into())
            })?;
            binding.verify(self, original)?;
            if let Some(verifier) = identity_verifier {
                verifier.verify(original)?;
            }
        }
        let neutral_extension = match (source_binding, neutral_transition) {
            (Some(binding), Some((previous, next))) => {
                let original = deadline.ok_or_else(|| {
                    Error::InvalidInput(
                        "neutral source extension requires an absolute deadline".into(),
                    )
                })?;
                Some(binding.prepare_neutral_extension(self, previous, next, original)?)
            }
            _ => None,
        };
        #[cfg(test)]
        if neutral_extension.is_some() {
            self.pause_neutral_extension_staged()?;
        }
        if let Some(gate) = final_gate {
            gate()?;
            verification::check_deadline(deadline)?;
        }
        let mut participant_guard =
            integration_participant::ParticipantCommitGuard::new(self, participant.is_some());
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, HookCommitFaultPoint::BeforeWal)?;
        }
        self.append_wal_record(&durable)?;
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, HookCommitFaultPoint::AfterWal)?;
        }
        self.publish_prepared_record(prepared, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        if let Err(error) = apply_integration_record_with_admissions(
            &mut state,
            record,
            IntegrationApplyAdmissions {
                retention: retention_admission,
                policy: policy_admission,
                resource_write: resource_write_admission,
                hook: hook_admission,
                hook_trust: hook_trust_admission,
                semantic_document: semantic_document_admission,
                projection_rows: projection_rows_admission,
                memory_state: memory_state_admission,
                resource_catalog: resource_catalog_admission,
                batch_admissions: None,
                consolidation_prevalidated: false,
            },
        ) {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(error);
        }
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, HookCommitFaultPoint::AfterState)?;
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
            participant_guard.complete(seq);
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
        #[cfg(test)]
        if neutral_extension.is_some() {
            self.pause_neutral_extension_committed()?;
        }
        if let Some(extension) = neutral_extension
            && extension.confirm(self).is_err()
        {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(Error::RecoveryRequired {
                code: "OBJECT_SECURITY_NEUTRAL_CONFIRM".into(),
                message:
                    "durable resource creation requires recovery after security proof confirmation"
                        .into(),
            });
        }
        drop(semantic_payload_admission);
        drop(semantic_operation_admission);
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

pub(super) fn authenticated_resource_request_digest<T: serde::Serialize>(
    domain: &str,
    tenant: &str,
    subject: &str,
    policy_generation: u64,
    context_digest: &[u8; 32],
    request: &T,
) -> Result<String> {
    authenticated_resource_request_digest_with_size(
        domain,
        tenant,
        subject,
        policy_generation,
        context_digest,
        request,
    )
    .map(|(digest, _)| digest)
}

pub(in crate::engine) fn authenticated_resource_request_digest_with_size<T: serde::Serialize>(
    domain: &str,
    tenant: &str,
    subject: &str,
    policy_generation: u64,
    context_digest: &[u8; 32],
    request: &T,
) -> Result<(String, usize)> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(
        &mut sink,
        &(
            domain,
            tenant,
            subject,
            policy_generation,
            context_digest,
            request,
        ),
    )?;
    let (digest, bytes) = sink.finish();
    let bytes = usize::try_from(bytes)
        .map_err(|_| Error::InvalidInput("authenticated request size is not addressable".into()))?;
    Ok((blake3::Hash::from_bytes(digest).to_hex().to_string(), bytes))
}

pub(super) fn validate_integration_identity(tenant: &str, idempotency_key: &str) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.trim().is_empty() || idempotency_key.len() > 512
    {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ));
    }
    if knowledge_batch::reserved_key(idempotency_key)
        || idempotency_key.starts_with(memory_ttl::internal_ttl_idempotency_prefix())
        || idempotency_key.starts_with(artifact_retention::internal_retention_idempotency_prefix())
    {
        return Err(Error::InvalidInput(
            "idempotency key uses a reserved internal namespace".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) fn validate_resource_valid_time(
    attributes: &BTreeMap<String, serde_json::Value>,
) -> Result<()> {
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
