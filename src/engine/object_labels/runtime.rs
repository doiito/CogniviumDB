use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

pub struct ObjectLabelLease {
    value: StoredObjectLabels,
    security: ObjectSecurityState,
    memory: SharedMemoryBudget,
    instance: Arc<instance::DatabaseInstance>,
    deadline: Deadline,
    _ownership: MemoryReservation,
    _proof: AuthenticatedProof,
}
impl std::fmt::Debug for ObjectLabelLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectLabelLease")
            .field("revision", &self.value.revision)
            .finish_non_exhaustive()
    }
}
impl ObjectLabelLease {
    pub fn labels<'a>(&'a self, db: &Database) -> Result<&'a StoredObjectLabels> {
        check_deadline(self.deadline)?;
        if !Arc::ptr_eq(&self.instance, &db.instance)
            || !self
                .memory
                .shares_account(db.resource_governor.retained_memory())
        {
            return Err(Error::Conflict(
                "label lease belongs to another database".into(),
            ));
        }
        if !db.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "label source is unavailable".into(),
            });
        }
        let state = db.state.try_read().map_err(|_| Error::Backpressure {
            code: "OBJECT_LABEL_READ_BUSY".into(),
            message: "label security state is busy".into(),
        })?;
        if state.object_policies.security_state(&self.value.tenant)? != Some(self.security) {
            return Err(Error::Conflict(
                "label security state changed before publication".into(),
            ));
        }
        Ok(&self.value)
    }
    pub fn security_state(&self, db: &Database) -> Result<ObjectSecurityState> {
        self.labels(db)?;
        Ok(self.security)
    }
}

pub(super) fn captured(
    db: &Database,
    tenant: &str,
    deadline: Deadline,
) -> Result<(u64, ObjectSecurityState)> {
    check_deadline(deadline)?;
    if !db.is_ready() {
        return Err(Error::RecoveryRequired {
            code: "DATABASE_RECOVERY_REQUIRED".into(),
            message: "label source is unavailable".into(),
        });
    }
    let state = db.state.try_read().map_err(|_| Error::Backpressure {
        code: "OBJECT_LABEL_READ_BUSY".into(),
        message: "label security state is busy".into(),
    })?;
    Ok((
        state.commit_seq,
        state
            .object_policies
            .security_state(tenant)?
            .ok_or(Error::Forbidden)?,
    ))
}
pub(super) fn load(
    db: &Database,
    tenant: &str,
    target: &ObjectLabelTarget,
    head: u64,
    security: ObjectSecurityState,
    deadline: Deadline,
) -> Result<(AuthenticatedProof, Option<StoredObjectLabels>)> {
    load_at(
        &db.storage,
        db.resource_governor.retained_memory(),
        tenant,
        target,
        head,
        security,
        deadline,
    )
}

pub(in crate::engine) fn load_at(
    storage: &LocalStorage,
    memory: &SharedMemoryBudget,
    tenant: &str,
    target: &ObjectLabelTarget,
    head: u64,
    security: ObjectSecurityState,
    deadline: Deadline,
) -> Result<(AuthenticatedProof, Option<StoredObjectLabels>)> {
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    let source = cognivium_authenticated_map_storage::SnapshotNodeSource::new(
        snapshot.as_ref(),
        CommitSeq(head),
        None,
    );
    let mut work = work(deadline);
    let proof = AuthenticatedProof::load(
        security.labels_root(),
        label_key(tenant, target)?,
        &source,
        memory,
        &mut work,
    )
    .map_err(map_error)?;
    let old = proof
        .value()
        .map(|x| body::decode(x, tenant, target))
        .transpose()?;
    Ok((proof, old))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn created_application(
    tenant: &str,
    target: &ObjectLabelTarget,
    policy: &ObjectPolicyLease,
    identity: AuthenticatedWriteIdentity<'_>,
    request_id_implicit: bool,
    metadata: ObjectLabelMetadata,
    security: ObjectSecurityState,
    proof: &AuthenticatedProof,
    seq: u64,
) -> Result<AtomicCreateApplication> {
    let value = StoredObjectLabels {
        format_version: 1,
        tenant: tenant.to_owned(),
        target: target.clone(),
        object_version: 1,
        object_commit: seq,
        revision: 1,
        commit_seq: seq,
        metadata,
    };
    body::canonical_created(&value)?;
    Ok(AtomicCreateApplication {
        decode_owner: None,
        value,
        predecessor: security.predecessor(),
        proof: proof
            .nodes()
            .iter()
            .map(|node| URL_SAFE_NO_PAD.encode(node))
            .collect(),
        policy_generation: policy.generation(),
        policy_digest: policy.digest(),
        identity_generation: identity.policy_generation,
        context_digest: *identity.context_digest,
        request_subject: identity.subject.to_owned(),
        request_purpose: identity.purpose.map(str::to_owned),
        request_workspace: identity.workspace.map(str::to_owned),
        request_id_implicit,
        resource_list_transformation: None,
        deadline_ms: 30_000,
    })
}

impl Database {
    pub(in crate::engine) fn prepare_created_label_application(
        &self,
        tenant: &str,
        target: &ObjectLabelTarget,
        policy: &ObjectPolicyLease,
        identity: AuthenticatedWriteIdentity<'_>,
        request_id_implicit: bool,
    ) -> Result<AtomicCreateApplication> {
        let deadline = identity.deadline;
        let _ownership = reserve(self.resource_governor.retained_memory())?;
        let metadata = policy.authorize_created_resource(
            tenant,
            identity.subject,
            identity.purpose,
            identity.workspace,
            target,
            deadline,
        )?;
        let current = policy.security_state(self)?;
        let (head, security) = captured(self, tenant, deadline)?;
        if current != security {
            return Err(Error::Conflict(
                "creation policy and native security heads differ".into(),
            ));
        }
        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        match authority.object_identity(tenant, target.kind, &target.id, deadline) {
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
        let (proof, old) = load(self, tenant, target, head, security, deadline)?;
        if old.is_some() {
            return Err(Error::Conflict("creation label already existed".into()));
        }
        let seq = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let application = created_application(
            tenant,
            target,
            policy,
            identity,
            request_id_implicit,
            metadata,
            security,
            &proof,
            seq,
        )?;
        policy.verify_current(self)?;
        check_deadline(deadline)?;
        Ok(application)
    }

    pub fn update_object_labels(
        &self,
        principal: &ObjectLabelPrincipal,
        idempotency_key: &str,
        request: &ObjectLabelUpdateRequest,
    ) -> Result<ObjectLabelWriteResponse> {
        let deadline = principal.deadline(body::validate_request(request)?)?;
        validate_integration_identity(&principal.tenant, idempotency_key)?;
        if !principal.capabilities.manage
            || !principal.constraints.permits_target(&request.target)
            || !principal.constraints.permits_metadata(&request.metadata)
        {
            return Err(Error::Forbidden);
        }
        if idempotency_key.len() > 512
            || idempotency_key.trim() != idempotency_key
            || idempotency_key.chars().any(char::is_control)
        {
            return Err(Error::InvalidInput(
                "label idempotency key is invalid".into(),
            ));
        }
        if principal
            .workspace
            .as_ref()
            .is_some_and(|w| request.metadata.workspace.as_ref() != Some(w))
        {
            return Err(Error::Forbidden);
        }
        let _ownership = reserve(self.resource_governor.retained_memory())?;
        let _guard = self.try_lock_commit()?;
        let policy = self
            .load_current_object_policy(&principal.tenant, deadline)?
            .ok_or(Error::Forbidden)?;
        let (head, security) = captured(self, &principal.tenant, deadline)?;
        let (proof, old) = load(
            self,
            &principal.tenant,
            &request.target,
            head,
            security,
            deadline,
        )?;
        principal.authorize(
            &policy,
            &request.target,
            old.as_ref(),
            MANAGE_ACTION,
            deadline,
        )?;
        let digest = transition::request_digest(
            &principal.tenant,
            &principal.subject,
            request,
            principal.identity_generation,
            principal.context_digest,
            (&principal.agent, &principal.purpose, &principal.workspace),
            principal.bootstrap,
            &principal.constraints,
        )?;
        // Current authorization precedes an old receipt; latest implicit roots
        // are deliberately absent from the stable request digest.
        if let Some(result) =
            self.integration_replay_for_request(&principal.tenant, idempotency_key, &digest)?
        {
            return Ok(ObjectLabelWriteResponse {
                result,
                activation: ObjectLabelActivation::DurableStaged,
            });
        }
        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        let actual = authority.object_identity(
            &principal.tenant,
            request.target.kind,
            &request.target.id,
            deadline,
        )?;
        if (actual.version, actual.commit_seq)
            != (
                request.expected_object_version,
                request.expected_object_commit,
            )
            || request.expected_revision != old.as_ref().map(|x| x.revision)
        {
            return Err(Error::Conflict(
                "label object or revision CAS differs".into(),
            ));
        }
        let revision = old
            .as_ref()
            .map_or(0, |x| x.revision)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("label revision exhausted".into()))?;
        let value = StoredObjectLabels {
            format_version: 1,
            tenant: principal.tenant.clone(),
            target: request.target.clone(),
            object_version: actual.version,
            object_commit: actual.commit_seq,
            revision,
            commit_seq: head
                .checked_add(1)
                .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?,
            metadata: request.metadata.clone(),
        };
        body::canonical(&value)?;
        let application = ObjectLabelApplication {
            decode_owner: None,
            value,
            expected_revision: request.expected_revision,
            predecessor: security.predecessor(),
            proof: proof
                .nodes()
                .iter()
                .map(|x| URL_SAFE_NO_PAD.encode(x))
                .collect(),
            policy_generation: policy.generation(),
            policy_digest: policy.digest(),
            constraints: principal.constraints.clone(),
            identity_generation: principal.identity_generation,
            context_digest: principal.context_digest,
            request_agent: principal.agent.clone(),
            request_purpose: principal.purpose.clone(),
            request_workspace: principal.workspace.clone(),
            bootstrap_authority: principal.bootstrap,
            deadline_ms: request.deadline_ms,
        };
        policy.verify_current(self)?;
        check_deadline(deadline)?;
        let id = identity(&principal.tenant, &request.target)?;
        let result = self
            .commit_integration_with_resources(
                &principal.tenant,
                idempotency_key,
                IntegrationOperation::UpdateObjectLabels {
                    application: Box::new(application),
                },
                "security.labels.update",
                "security.labels.changed",
                &id,
                revision,
                &principal.subject,
                Some(digest),
                Some(deadline),
                None,
                None,
                None,
                None,
            )?
            .0;
        Ok(ObjectLabelWriteResponse {
            result,
            activation: ObjectLabelActivation::DurableStaged,
        })
    }
    pub fn current_object_labels(
        &self,
        principal: &ObjectLabelPrincipal,
        target: &ObjectLabelTarget,
        deadline_ms: u64,
    ) -> Result<ObjectLabelLease> {
        let deadline = principal.deadline(object_policy::deadline(deadline_ms)?)?;
        body::validate_target(target)?;
        if !principal.capabilities.read || !principal.constraints.permits_target(target) {
            return Err(Error::Forbidden);
        }
        let ownership = reserve(self.resource_governor.retained_memory())?;
        let policy = self
            .load_current_object_policy(&principal.tenant, deadline)?
            .ok_or(Error::Forbidden)?;
        let (head, security) = captured(self, &principal.tenant, deadline)?;
        let (proof, old) = load(self, &principal.tenant, target, head, security, deadline)?;
        principal.authorize(&policy, target, old.as_ref(), READ_ACTION, deadline)?;
        let value = old.ok_or(Error::NotFound)?;
        let lease = ObjectLabelLease {
            value,
            security,
            memory: self.resource_governor.retained_memory().clone(),
            instance: self.instance.clone(),
            deadline,
            _ownership: ownership,
            _proof: proof,
        };
        finish_read(self, &policy, lease, deadline)
    }
}

// Both leases must still describe this database at publication. Checking only
// the label security head would permit an old policy paired with a new root.
pub(super) fn finish_read(
    db: &Database,
    policy: &ObjectPolicyLease,
    lease: ObjectLabelLease,
    deadline: Deadline,
) -> Result<ObjectLabelLease> {
    policy.verify_current(db)?;
    lease.labels(db)?;
    check_deadline(deadline)?;
    Ok(lease)
}
