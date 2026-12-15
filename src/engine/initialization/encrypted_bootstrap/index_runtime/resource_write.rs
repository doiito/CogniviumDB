//! Typed authenticated Resource planning for the encrypted owner.

#[cfg(test)]
mod ownership_probe;

use std::sync::Arc;

use crate::engine::encrypted_resource_write::control::EncryptedResourceWriteContext;
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_policy::ObjectKind;

use super::{EncryptedDatabaseRuntime, Inner, common_ready_head_locked, require_commit_owners};
use crate::engine::{
    EncryptedResourceWriteCapability, Error, ObjectLabelTarget, ObjectPolicyLease,
    QueryIdentityVerifier, Result, authority, hook_rules, instance::DatabaseInstance,
    next_sequence, now_millis, object_labels, object_policy, resource_hook_transform, resource_id,
    resources, semantic,
};
use crate::model::{
    AtomicCreateApplication, AuditEvent, IntegrationOperation, IntegrationRecord, OutboxEvent,
    ResourceObject, ResourceWriteAuthorization,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn upsert_resource_authenticated(
        &self,
        capability: &EncryptedResourceWriteCapability,
        prepared: crate::engine::encrypted_resource_write::PreparedEncryptedResourceUpsert,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
        source: &EncryptedResourceWriteContext<'_>,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let inner = self.lock_resource_write()?;
        common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        capability.verify_owner(instance, memory)?;
        let deadline = capability.deadline();
        let tenant = capability.tenant();
        let state = &inner.replayed.state;
        source.verify(state, deadline)?;
        let storage = &inner.replayed.storage;
        let policy = current_policy(storage, state, instance, memory, tenant, deadline)?;

        let replay_candidate = state
            .resource
            .integration_idempotency
            .get(&(tenant.to_owned(), prepared.idempotency_key.clone()))
            .cloned();
        if let Some(response) = &replay_candidate {
            let current = state
                .resource
                .resources
                .get(&response.id)
                .filter(|object| object.tenant_id == tenant)
                .ok_or(Error::Forbidden)?;
            if prepared
                .request
                .id
                .as_deref()
                .is_some_and(|requested| requested != response.id)
                || ObjectLabelTarget::for_resource(&response.id, &prepared.request.payload).kind
                    != ObjectLabelTarget::for_resource(&response.id, &current.payload).kind
            {
                return Err(Error::Forbidden);
            }
            authorize_existing(
                storage, state, instance, memory, tenant, current, &policy, capability, None,
            )?;
        }
        if let Some(response) = inner.coordinator.replay_for_request(
            state,
            tenant,
            &prepared.idempotency_key,
            &prepared.request_digest,
        )? {
            capability.verify_owner(instance, memory)?;
            source.verify(state, deadline)?;
            return Ok(response);
        }

        let requested_existing = prepared
            .request
            .id
            .as_deref()
            .and_then(|id| state.resource.resources.get(id));
        let planning = object_labels::reserve_write_planning(memory)?;
        if requested_existing.is_some_and(|object| object.tenant_id != tenant) {
            return Err(Error::NotFound);
        }
        let existing_authorization = if let (Some(id), Some(current)) =
            (prepared.request.id.as_deref(), requested_existing)
        {
            let requested = ObjectLabelTarget::for_resource(id, &prepared.request.payload);
            let existing = ObjectLabelTarget::for_resource(id, &current.payload);
            if requested.kind != existing.kind {
                return Err(Error::Forbidden);
            }
            Some(authorize_existing(
                storage, state, instance, memory, tenant, current, &policy, capability, None,
            )?)
        } else {
            None
        };

        let effect = hook_rules::select_resource_write_effect(
            state,
            hook_rules::ResourceIdSelection {
                tenant,
                audit_subject: capability.subject(),
                payload: &prepared.request.payload,
                request_id_implicit: prepared.request.id.is_none(),
                existing: requested_existing.is_some(),
                identity_verifier: Some(capability),
                deadline: Some(deadline),
                now: now_millis(),
            },
        )?;
        let id = prepared
            .request
            .id
            .clone()
            .or(effect.derived_id)
            .unwrap_or_else(|| resource_id(tenant, prepared.request.payload.type_name()));
        let (effective_payload, resource_list_transformation) = match effect.list_field {
            Some(field) => {
                let (payload, proof) =
                    resource_hook_transform::prepare(&prepared.request.payload, field)?;
                (payload, Some(proof))
            }
            None => (prepared.request.payload.clone(), None),
        };
        resources::validate_resource_references(state, tenant, &effective_payload)?;
        semantic::validate_resource_shapes(
            state,
            tenant,
            &id,
            &effective_payload,
            &prepared.request.attributes,
        )?;
        if state
            .resource
            .resources
            .get(&id)
            .is_some_and(|object| object.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
            .resource
            .resources
            .get(&id)
            .filter(|object| object.tenant_id == tenant);
        if prepared.request.id.is_none() && existing.is_some() {
            return Err(Error::Conflict(
                "implicit Resource identity already exists".into(),
            ));
        }
        let version = match (existing, prepared.request.expected_version) {
            (None, None) => 1,
            (Some(current), Some(expected)) if !current.deleted && current.version == expected => {
                expected
                    .checked_add(1)
                    .ok_or_else(|| Error::Conflict("resource version exhausted".into()))?
            }
            (None, Some(_)) => return Err(Error::NotFound),
            _ => return Err(Error::Conflict("resource expected_version mismatch".into())),
        };
        resources::validate_entity_identity(state, tenant, &id, &effective_payload)?;
        let seq = next_sequence(state)?;
        let object = ResourceObject {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            payload: effective_payload,
            attributes: prepared.request.attributes.clone(),
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        let (operation, action) = match existing {
            None => {
                let mut application = prepare_created(
                    storage,
                    state,
                    instance,
                    memory,
                    tenant,
                    &object,
                    &policy,
                    capability,
                    prepared.request.id.is_none(),
                )?;
                application.resource_list_transformation = resource_list_transformation;
                (
                    IntegrationOperation::CreateLabeledResource {
                        object,
                        application: Box::new(application),
                        security_outbox: empty_outbox(),
                    },
                    "resource.create_labeled",
                )
            }
            Some(_) => {
                let mut authorization = existing_authorization.ok_or_else(|| {
                    Error::Conflict(
                        "existing Resource lacks current authenticated authorization".into(),
                    )
                })?;
                authorization.resource_list_transformation = resource_list_transformation;
                (
                    IntegrationOperation::WriteAuthorizedResource {
                        object,
                        authorization: Box::new(authorization),
                    },
                    "resource.upsert",
                )
            }
        };
        let record = build_record(
            state,
            capability,
            &prepared.idempotency_key,
            &prepared.request_digest,
            operation,
            action,
            "resource.changed",
            &id,
            version,
        )?;
        self.commit_resource_plan(
            inner, capability, source, record, planning, instance, memory,
        )
    }

    pub(in crate::engine) fn delete_resource_authenticated(
        &self,
        capability: &EncryptedResourceWriteCapability,
        prepared: crate::engine::encrypted_resource_write::PreparedEncryptedResourceDelete,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
        source: &EncryptedResourceWriteContext<'_>,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let inner = self.lock_resource_write()?;
        common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        capability.verify_owner(instance, memory)?;
        let deadline = capability.deadline();
        let tenant = capability.tenant();
        let state = &inner.replayed.state;
        source.verify(state, deadline)?;
        let storage = &inner.replayed.storage;
        let policy = current_policy(storage, state, instance, memory, tenant, deadline)?;

        let replay_candidate = state
            .resource
            .integration_idempotency
            .get(&(tenant.to_owned(), prepared.idempotency_key.clone()))
            .cloned();
        if let Some(response) = &replay_candidate {
            if response.id != prepared.id {
                return Err(Error::Forbidden);
            }
            let current = state
                .resource
                .resources
                .get(&prepared.id)
                .filter(|object| object.tenant_id == tenant)
                .ok_or(Error::Forbidden)?;
            authorize_existing(
                storage,
                state,
                instance,
                memory,
                tenant,
                current,
                &policy,
                capability,
                Some(&prepared.request.reason),
            )?;
        }
        if let Some(response) = inner.coordinator.replay_for_request(
            state,
            tenant,
            &prepared.idempotency_key,
            &prepared.request_digest,
        )? {
            capability.verify_owner(instance, memory)?;
            source.verify(state, deadline)?;
            return Ok(response);
        }

        let planning = object_labels::reserve_write_planning(memory)?;
        let current = state
            .resource
            .resources
            .get(&prepared.id)
            .filter(|object| object.tenant_id == tenant && !object.deleted)
            .cloned()
            .ok_or(Error::NotFound)?;
        if current.version != prepared.request.expected_version {
            return Err(Error::Conflict("resource expected_version mismatch".into()));
        }
        let authorization = authorize_existing(
            storage,
            state,
            instance,
            memory,
            tenant,
            &current,
            &policy,
            capability,
            Some(&prepared.request.reason),
        )?;
        let version = current
            .version
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("resource version exhausted".into()))?;
        let object = ResourceObject {
            version,
            system_from: next_sequence(state)?,
            system_to: None,
            deleted: true,
            ..current
        };
        let record = build_record(
            state,
            capability,
            &prepared.idempotency_key,
            &prepared.request_digest,
            IntegrationOperation::WriteAuthorizedResource {
                object,
                authorization: Box::new(authorization),
            },
            "resource.delete",
            "resource.deleted",
            &prepared.id,
            version,
        )?;
        self.commit_resource_plan(
            inner, capability, source, record, planning, instance, memory,
        )
    }

    pub(in crate::engine) fn resource_commit_receipt(
        &self,
        capability: &EncryptedResourceWriteCapability,
        binding: crate::engine::encrypted_resource_write::PreparedEncryptedResourceReceiptBinding,
        response: cognivium_resource_api::ManagedWriteResponse,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
        source: &EncryptedResourceWriteContext<'_>,
    ) -> Result<crate::engine::EncryptedResourceCommitReceipt> {
        let inner = self.lock_resource_write()?;
        common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        capability.verify_owner(instance, memory)?;
        let deadline = capability.deadline();
        let tenant = capability.tenant();
        let state = &inner.replayed.state;
        source.verify_receipt(state, deadline)?;
        let storage = &inner.replayed.storage;
        let policy = current_policy(storage, state, instance, memory, tenant, deadline)?;

        let candidate = state
            .resource
            .integration_idempotency
            .get(&(tenant.to_owned(), binding.idempotency_key.clone()))
            .cloned()
            .ok_or_else(|| {
                crate::engine::corrupt_message(
                    "encrypted Resource receipt lacks its idempotency response",
                )
            })?;
        if candidate.id != response.id
            || candidate.version != response.version
            || candidate.commit_seq != response.commit_seq
            || binding
                .requested_id
                .as_deref()
                .is_some_and(|requested| requested != response.id)
        {
            return Err(Error::Forbidden);
        }
        let current = state
            .resource
            .resources
            .get(&response.id)
            .filter(|object| object.tenant_id == tenant)
            .ok_or(Error::Forbidden)?;
        if ObjectLabelTarget::for_resource(&current.id, &current.payload).kind
            != binding.requested_kind
        {
            return Err(Error::Forbidden);
        }
        authorize_existing(
            storage, state, instance, memory, tenant, current, &policy, capability, None,
        )?;
        let replay = inner
            .coordinator
            .replay_for_request(
                state,
                tenant,
                &binding.idempotency_key,
                &binding.request_digest,
            )?
            .ok_or_else(|| {
                crate::engine::corrupt_message("encrypted Resource receipt replay disappeared")
            })?;
        if replay.id != response.id
            || replay.version != response.version
            || replay.commit_seq != response.commit_seq
        {
            return Err(crate::engine::corrupt_message(
                "encrypted Resource receipt response changed",
            ));
        }
        let record = crate::engine::encrypted_commit_receipt::load_integration_record(
            storage,
            state,
            response.commit_seq,
            deadline,
        )?;
        source.verify_receipt(state, deadline)?;
        crate::engine::encrypted_commit_receipt::resource_receipt(
            record,
            response,
            tenant,
            &binding.idempotency_key,
            &binding.request_digest,
            memory,
        )
    }
}

fn current_policy(
    storage: &cognivium_storage_local::LocalStorage,
    state: &crate::engine::State,
    instance: &Arc<DatabaseInstance>,
    memory: &SharedMemoryBudget,
    tenant: &str,
    deadline: Deadline,
) -> Result<ObjectPolicyLease> {
    let policy = object_policy::load_encrypted_object_policy(
        storage,
        state,
        instance.clone(),
        memory,
        tenant,
        deadline,
    )?
    .ok_or(Error::Forbidden)?;
    policy.verify_owner(instance, memory)?;
    policy.verify_current_state(state)?;
    Ok(policy)
}

#[allow(clippy::too_many_arguments)]
fn authorize_existing(
    storage: &cognivium_storage_local::LocalStorage,
    state: &crate::engine::State,
    instance: &Arc<DatabaseInstance>,
    memory: &SharedMemoryBudget,
    tenant: &str,
    current: &ResourceObject,
    policy: &ObjectPolicyLease,
    capability: &EncryptedResourceWriteCapability,
    request_reason: Option<&str>,
) -> Result<ResourceWriteAuthorization> {
    capability.verify_owner(instance, memory)?;
    let target = ObjectLabelTarget::for_resource(&current.id, &current.payload);
    if !matches!(
        target.kind,
        ObjectKind::Resource | ObjectKind::Entity | ObjectKind::Artifact | ObjectKind::Chunk
    ) {
        return Err(Error::Forbidden);
    }
    let security = state
        .object_policies
        .security_state(tenant)?
        .ok_or(Error::Forbidden)?;
    if policy.security_receipt() != security {
        return Err(Error::Forbidden);
    }
    let (proof, labels) = object_labels::load_at(
        storage,
        memory,
        tenant,
        &target,
        state.commit_seq,
        security,
        capability.deadline(),
    )?;
    let labels = labels.ok_or(Error::Forbidden)?;
    capability.authorize_metadata(&target, &labels.metadata)?;
    let authorization = object_labels::resource_write_authorization(
        tenant,
        current,
        policy,
        capability.identity(),
        request_reason,
        target,
        security,
        &proof,
        &labels,
    )?;
    policy.verify_owner(instance, memory)?;
    policy.verify_current_state(state)?;
    capability.verify_owner(instance, memory)?;
    Ok(authorization)
}

#[allow(clippy::too_many_arguments)]
fn prepare_created(
    storage: &cognivium_storage_local::LocalStorage,
    state: &crate::engine::State,
    instance: &Arc<DatabaseInstance>,
    memory: &SharedMemoryBudget,
    tenant: &str,
    object: &ResourceObject,
    policy: &ObjectPolicyLease,
    capability: &EncryptedResourceWriteCapability,
    request_id_implicit: bool,
) -> Result<AtomicCreateApplication> {
    capability.verify_owner(instance, memory)?;
    let target = ObjectLabelTarget::for_resource(&object.id, &object.payload);
    let metadata = policy.authorize_created_resource(
        tenant,
        capability.subject(),
        capability.identity().purpose,
        capability.identity().workspace,
        &target,
        capability.deadline(),
    )?;
    capability.authorize_metadata(&target, &metadata)?;
    let security = state
        .object_policies
        .security_state(tenant)?
        .ok_or(Error::Forbidden)?;
    if policy.security_receipt() != security {
        return Err(Error::Conflict(
            "creation policy and encrypted security heads differ".into(),
        ));
    }
    let authority = authority::AuthorityRepository::capture_authority(
        storage,
        state.commit_seq,
        state.commit_seq,
    )?;
    match authority.object_identity(tenant, target.kind, &target.id, capability.deadline()) {
        Err(Error::NotFound) => {}
        Ok(_) => {
            return Err(Error::Conflict(
                "creation identity existed in history".into(),
            ));
        }
        Err(error) => return Err(error),
    }
    match authority.resource_version(tenant, &target.id) {
        Err(Error::NotFound) => {}
        Ok(_) => return Err(Error::Conflict("creation resource already existed".into())),
        Err(error) => return Err(error),
    }
    let (proof, old) = object_labels::load_at(
        storage,
        memory,
        tenant,
        &target,
        state.commit_seq,
        security,
        capability.deadline(),
    )?;
    if old.is_some() {
        return Err(Error::Conflict("creation label already existed".into()));
    }
    let application = object_labels::created_application(
        tenant,
        &target,
        policy,
        capability.identity(),
        request_id_implicit,
        metadata,
        security,
        &proof,
        object.system_from,
    )?;
    policy.verify_owner(instance, memory)?;
    policy.verify_current_state(state)?;
    capability.verify_owner(instance, memory)?;
    Ok(application)
}

#[allow(clippy::too_many_arguments)]
fn build_record(
    state: &crate::engine::State,
    capability: &EncryptedResourceWriteCapability,
    idempotency_key: &str,
    request_digest: &str,
    mut operation: IntegrationOperation,
    action: &str,
    event_type: &str,
    aggregate_id: &str,
    version: u64,
) -> Result<IntegrationRecord> {
    let tenant = capability.tenant();
    let deadline = capability.deadline();
    let commit_seq = next_sequence(state)?;
    let committed_at = now_millis();
    let hook_stamp = hook_rules::check_resource_write(
        state,
        &operation,
        tenant,
        capability.subject(),
        Some(capability),
        Some(deadline),
        committed_at,
    )?;
    let mut audit = AuditEvent {
        id: resource_id(tenant, "audit"),
        tenant_id: tenant.to_owned(),
        action: action.to_owned(),
        subject: capability.subject().to_owned(),
        object_ids: vec![aggregate_id.to_owned()],
        outcome: "committed".into(),
        timestamp: committed_at,
        commit_seq,
        hook: None,
    };
    audit.hook = hook_rules::tag_resource_audit(
        state,
        &operation,
        &audit,
        Some(capability),
        Some(deadline),
    )?;
    let mut outbox = OutboxEvent {
        id: resource_id(tenant, "outbox"),
        tenant_id: tenant.to_owned(),
        event_type: event_type.to_owned(),
        aggregate_id: aggregate_id.to_owned(),
        commit_seq,
        created_at: committed_at,
        hook: None,
    };
    outbox.hook = hook_rules::route_business_outbox(
        state,
        &operation,
        &outbox,
        tenant,
        capability.subject(),
        Some(capability),
        Some(deadline),
    )?;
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
            commit_seq,
            created_at: committed_at,
            hook: None,
        };
    }
    let record = IntegrationRecord {
        decoded_memory: None,
        format_version: if format_six { 6 } else { 2 },
        commit_seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: Some(request_digest.to_owned()),
        hook_stamp,
        operation,
        audit,
        outbox: Some(outbox),
    };
    capability.verify(deadline)?;
    let response_version = match &record.operation {
        IntegrationOperation::CreateLabeledResource { object, .. }
        | IntegrationOperation::WriteAuthorizedResource { object, .. } => object.version,
        _ => version,
    };
    if response_version != version {
        return Err(Error::Conflict(
            "authenticated Resource version changed during planning".into(),
        ));
    }
    Ok(record)
}

fn commit_prepared(
    inner: &mut Inner,
    capability: &EncryptedResourceWriteCapability,
    source: &EncryptedResourceWriteContext<'_>,
    prepared: crate::engine::encrypted_index_commit::PreparedResourceCommit,
    deadline: Deadline,
) -> Result<cognivium_resource_api::ManagedWriteResponse> {
    let Inner {
        active,
        coordinator,
        replayed,
        ..
    } = inner;
    coordinator.commit_prepared_authenticated_resource(
        &mut *replayed.wal.access()?,
        &replayed.storage,
        &mut replayed.state,
        active,
        prepared,
        capability,
        source,
        deadline,
    )
}

fn empty_outbox() -> OutboxEvent {
    OutboxEvent {
        id: String::new(),
        tenant_id: String::new(),
        event_type: String::new(),
        aggregate_id: String::new(),
        commit_seq: 0,
        created_at: 0,
        hook: None,
    }
}

impl EncryptedDatabaseRuntime {
    #[allow(clippy::too_many_arguments)]
    fn commit_resource_plan<'a>(
        &'a self,
        inner: std::sync::MutexGuard<'a, Inner>,
        capability: &EncryptedResourceWriteCapability,
        source: &EncryptedResourceWriteContext<'_>,
        record: IntegrationRecord,
        planning: cognivium_common::MemoryReservation,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let deadline = capability.deadline();
        let prepared = inner.coordinator.prepare_authenticated_resource(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &inner.transaction_memory,
            record,
            planning,
            deadline,
        )?;
        let (inner, prepared, pressure_error) =
            self.continue_storage_pressure(inner, prepared, || self.lock_resource_write())?;
        if let Some(error) = pressure_error {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        capability.verify_owner(instance, memory)?;
        source.verify(&inner.replayed.state, deadline)?;
        let request = inner
            .replayed
            .wal
            .access()?
            .capture_append_rotation(prepared.payload_bytes())
            .map_err(crate::wal::map_error)?;
        let Some(request) = request else {
            return self.finish_storage_commit(inner, |inner| {
                commit_prepared(inner, capability, source, prepared, deadline)
            });
        };
        let expected_head = prepared.original_head();
        let prepared = prepared.detach_storage(&inner.replayed.storage)?;
        drop(inner);
        // Neither the Engine transaction mutex nor the Storage publication
        // permit is retained while external providers prepare/authenticate.
        let ready = request
            .prepare_until(deadline)
            .and_then(|prepared| prepared.authenticate_parent_until(deadline))
            .map_err(|error| {
                if matches!(
                    error.code.as_str(),
                    "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED"
                ) && deadline.check().is_err()
                {
                    Error::DeadlineExceeded
                } else {
                    crate::wal::map_error(error)
                }
            })?;
        let inner = self.lock_resource_write()?;
        let head = common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        capability.verify_owner(instance, memory)?;
        source.verify(&inner.replayed.state, deadline)?;
        if head != expected_head {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_RESOURCE_PLAN_STALE".into(),
                message: "encrypted Resource original commit parent changed".into(),
            });
        }
        let prepared = prepared.reattach_storage(&inner.replayed.storage, ready)?;
        self.finish_storage_commit(inner, |inner| {
            commit_prepared(inner, capability, source, prepared, deadline)
        })
    }

    fn lock_resource_write(&self) -> Result<std::sync::MutexGuard<'_, Inner>> {
        match self.inner.try_lock() {
            Ok(inner) => Ok(inner),
            Err(std::sync::TryLockError::WouldBlock) => Err(Error::Backpressure {
                code: "ENCRYPTED_RESOURCE_WRITE_BUSY".into(),
                message: "encrypted Resource transaction unavailable".into(),
            }),
            Err(std::sync::TryLockError::Poisoned(_)) => Err(Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted database runtime requires authenticated reopen".into(),
            }),
        }
    }
}
