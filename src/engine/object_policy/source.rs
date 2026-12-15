use super::*;
use cognivium_common::MemoryReservation;
use cognivium_policy::{
    EvaluationBudget, ObjectKind, PolicySnapshot, PreparedObjectAuthorization, RequestContext,
    ResourceView,
};

/// The lease owns all logical decoder/source/compiled allocations. It records
/// the current admission generation; it does not authorize future requests.
pub struct ObjectPolicyLease {
    publication: Box<ObjectPolicyPublication>,
    snapshot: PolicySnapshot,
    pub(super) commit_seq: u64,
    security: ObjectSecurityState,
    _ownership: MemoryReservation,
    source_memory: cognivium_common::SharedMemoryBudget,
    instance: Arc<instance::DatabaseInstance>,
}

/// A current policy lease bound to one authenticated encrypted database owner.
/// It cannot be used to validate a plaintext `Database` or another reopen.
pub struct EncryptedObjectPolicyLease {
    inner: ObjectPolicyLease,
}

impl std::fmt::Debug for ObjectPolicyLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectPolicyLease")
            .field("generation", &self.snapshot.generation())
            .field("commit_seq", &self.commit_seq)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for EncryptedObjectPolicyLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedObjectPolicyLease")
            .field("generation", &self.inner.generation())
            .field("commit_seq", &self.inner.commit_seq())
            .finish_non_exhaustive()
    }
}

impl ObjectPolicyLease {
    pub(in crate::engine) fn authorize_created_resource(
        &self,
        tenant: &str,
        subject: &str,
        purpose: Option<&str>,
        workspace: Option<&str>,
        target: &ObjectLabelTarget,
        deadline: Deadline,
    ) -> Result<ObjectLabelMetadata> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let defaults = self
            .snapshot
            .derive_create_labels(subject, workspace)
            .map_err(policy_error)?;
        let metadata = ObjectLabelMetadata {
            workspace: defaults.workspace().map(str::to_owned),
            owner: Some(defaults.owner().to_owned()),
            classification: Some(defaults.classification().to_owned()),
            source: Some(defaults.source().to_owned()),
            labels: defaults.labels().clone(),
            denied: false,
        };
        self.authorize_resource_write(
            tenant, subject, purpose, workspace, target, &metadata, deadline,
        )?;
        Ok(metadata)
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn authorize_resource_write(
        &self,
        tenant: &str,
        subject: &str,
        purpose: Option<&str>,
        workspace: Option<&str>,
        target: &ObjectLabelTarget,
        metadata: &ObjectLabelMetadata,
        deadline: Deadline,
    ) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if self.tenant() != tenant || metadata.denied || metadata.workspace.as_deref() != workspace
        {
            return Err(Error::Forbidden);
        }
        let capabilities = BTreeSet::from(["resource.write".to_owned()]);
        let request = RequestContext {
            tenant,
            subject,
            agent: None,
            purpose,
            workspace,
            action: "resource.write",
            capabilities: &capabilities,
            policy_generation: self.snapshot.generation(),
        };
        let resource = ResourceView {
            tenant,
            id: &target.id,
            kind: target.kind,
            workspace: metadata.workspace.as_deref(),
            owner: metadata.owner.as_deref(),
            classification: metadata.classification.as_deref(),
            source: metadata.source.as_deref(),
            labels: &metadata.labels,
        };
        let mut budget = EvaluationBudget::new(65_536, Instant::now() + deadline.remaining());
        self.authorize_data(&request, &resource, &mut budget)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    pub(in crate::engine) fn authorize_data(
        &self,
        request: &RequestContext<'_>,
        resource: &ResourceView<'_>,
        budget: &mut EvaluationBudget,
    ) -> Result<()> {
        if request.action.starts_with("security.") {
            return Err(Error::Forbidden);
        }
        self.snapshot
            .authorize(request, resource, budget)
            .map_err(policy_error)?
            .authorize_entire_object(budget)
            .map_err(policy_error)
    }
    pub(in crate::engine) fn prepare_data_authorization<'policy, 'request>(
        &'policy self,
        request: &RequestContext<'request>,
        budget: &mut EvaluationBudget,
    ) -> Result<PreparedObjectAuthorization<'policy, 'request>> {
        if request.action.starts_with("security.") {
            return Err(Error::Forbidden);
        }
        self.snapshot
            .prepare_object_authorization(request, budget)
            .map_err(policy_error)
    }
    pub(in crate::engine) fn authorize_data_fields(
        &self,
        request: &RequestContext<'_>,
        resource: &ResourceView<'_>,
        fields: &[&str],
        budget: &mut EvaluationBudget,
    ) -> Result<()> {
        if request.action.starts_with("security.") {
            return Err(Error::Forbidden);
        }
        let grant = self
            .snapshot
            .authorize(request, resource, budget)
            .map_err(policy_error)?;
        for field in fields {
            grant.authorize_field(field, budget).map_err(policy_error)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn authorize_relationship_data(
        &self,
        request: &RequestContext<'_>,
        relationship: &cognivium_policy::RelationshipView<'_>,
        source: &ResourceView<'_>,
        target: &ResourceView<'_>,
        fields: Option<&[&str]>,
        budget: &mut EvaluationBudget,
    ) -> Result<()> {
        if request.action.starts_with("security.") {
            return Err(Error::Forbidden);
        }
        let grant = self
            .snapshot
            .authorize_relationship(request, relationship, source, target, budget)
            .map_err(policy_error)?;
        if let Some(fields) = fields {
            for field in fields {
                grant.authorize_field(field, budget).map_err(policy_error)?;
            }
        } else {
            grant
                .authorize_entire_object(budget)
                .map_err(policy_error)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn authorize_label_management(
        &self,
        request: &RequestContext<'_>,
        resource: &ResourceView<'_>,
        deadline: Deadline,
    ) -> Result<()> {
        if !matches!(
            request.action,
            "security.labels.manage" | "security.labels.read"
        ) {
            return Err(Error::Forbidden);
        }
        let mut budget = EvaluationBudget::new(65_536, Instant::now() + deadline.remaining());
        self.snapshot
            .authorize(request, resource, &mut budget)
            .map_err(policy_error)?
            .authorize_entire_object(&mut budget)
            .map_err(policy_error)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    pub(super) fn tenant(&self) -> &str {
        self.snapshot.tenant()
    }
    pub(in crate::engine) fn verify_owner(
        &self,
        instance: &Arc<instance::DatabaseInstance>,
        memory: &cognivium_common::SharedMemoryBudget,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.instance, instance) || !self.source_memory.shares_account(memory) {
            return Err(Error::CodedConflict {
                code: "OBJECT_POLICY_DATABASE_MISMATCH".into(),
                message: "object-policy lease belongs to another database instance".into(),
            });
        }
        Ok(())
    }

    pub(in crate::engine) fn verify_current_state(&self, state: &State) -> Result<()> {
        self.verify_captured_state(
            state.object_policies.watermark(self.snapshot.tenant())?,
            state
                .object_policies
                .security_state(self.snapshot.tenant())?,
        )
    }

    pub(super) fn verify_captured_state(
        &self,
        current: Option<super::catalog::Watermark>,
        security: Option<ObjectSecurityState>,
    ) -> Result<()> {
        if current.is_none_or(|w| {
            w.generation != self.generation()
                || w.commit_seq != self.commit_seq
                || w.digest != self.digest()
        }) {
            return Err(Error::CodedConflict {
                code: "OBJECT_POLICY_GENERATION_CHANGED".into(),
                message: "object-policy generation changed before result publication".into(),
            });
        }
        if security != Some(self.security) {
            return Err(Error::CodedConflict {
                code: "OBJECT_SECURITY_GENERATION_CHANGED".into(),
                message: "object-security state changed before result publication".into(),
            });
        }
        Ok(())
    }

    pub(in crate::engine) fn verify_current(&self, database: &Database) -> Result<()> {
        self.verify_owner(
            &database.instance,
            database.resource_governor.retained_memory(),
        )?;
        if !database.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "object-policy source is unavailable".into(),
            });
        }
        let state = database.object_policy_state()?;
        self.verify_current_state(&state)
    }
    pub fn generation(&self) -> u64 {
        self.snapshot.generation()
    }
    pub fn commit_seq(&self) -> u64 {
        self.commit_seq
    }
    pub fn digest(&self) -> [u8; 32] {
        self.snapshot.digest()
    }
    pub fn document(&self) -> &str {
        &self.publication.document
    }

    pub(in crate::engine) fn security_receipt(&self) -> ObjectSecurityState {
        self.security
    }

    /// Current management receipt for a trusted operator. It grants no data
    /// capability and is fenced against the complete security head.
    pub fn security_state(&self, database: &Database) -> Result<ObjectSecurityState> {
        self.verify_current(database)?;
        Ok(self.security)
    }

    pub(in crate::engine) fn authorize_management(
        &self,
        principal: &ObjectPolicyPrincipal,
        deadline: Deadline,
    ) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let capabilities = BTreeSet::from([MANAGE_ACTION.to_owned()]);
        let labels = BTreeMap::new();
        let id = identity(&principal.tenant);
        let request = RequestContext {
            tenant: &principal.tenant,
            subject: &principal.subject,
            agent: principal.agent.as_deref(),
            purpose: principal.purpose.as_deref(),
            workspace: principal.workspace.as_deref(),
            action: MANAGE_ACTION,
            capabilities: &capabilities,
            policy_generation: self.snapshot.generation(),
        };
        let resource = ResourceView {
            tenant: &principal.tenant,
            id: &id,
            kind: ObjectKind::SecurityPolicy,
            workspace: None,
            owner: None,
            classification: Some("security-policy"),
            source: Some("database-authority"),
            labels: &labels,
        };
        let mut budget = EvaluationBudget::new(65_536, Instant::now() + deadline.remaining());
        self.snapshot
            .authorize(&request, &resource, &mut budget)
            .map_err(policy_error)?
            .authorize_entire_object(&mut budget)
            .map_err(policy_error)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
}

impl EncryptedObjectPolicyLease {
    pub(in crate::engine) fn new(inner: ObjectPolicyLease) -> Self {
        Self { inner }
    }

    pub fn generation(&self) -> u64 {
        self.inner.generation()
    }

    pub fn commit_seq(&self) -> u64 {
        self.inner.commit_seq()
    }

    pub fn digest(&self) -> [u8; 32] {
        self.inner.digest()
    }

    pub fn document(&self) -> &str {
        self.inner.document()
    }

    pub fn security_state(&self, database: &EncryptedDatabase) -> Result<ObjectSecurityState> {
        database.verify_object_policy_lease(&self.inner)?;
        Ok(self.inner.security)
    }
}

impl Database {
    #[cfg(test)]
    pub(crate) fn test_hold_object_policy_state_write(
        &self,
        acquired: std::sync::mpsc::SyncSender<()>,
        duration: Duration,
    ) {
        let _state = self.state.write().unwrap();
        acquired.send(()).unwrap();
        std::thread::sleep(duration);
    }

    pub(in crate::engine) fn object_policy_state(
        &self,
    ) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state.try_read().map_err(|e| match e {
            std::sync::TryLockError::WouldBlock => Error::Backpressure {
                code: "OBJECT_POLICY_READ_BUSY".into(),
                message: "object-policy state is busy".into(),
            },
            std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "object-policy state is poisoned".into(),
            },
        })
    }
    pub(in crate::engine) fn load_current_object_policy(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<Option<ObjectPolicyLease>> {
        self.load_object_policy_with_budget(tenant, deadline, None)
    }
    pub(super) fn load_object_policy_with_budget(
        &self,
        tenant: &str,
        deadline: Deadline,
        work: Option<&mut ResourceBudget>,
    ) -> Result<Option<ObjectPolicyLease>> {
        self.load_object_policy_for_query(
            tenant,
            deadline,
            work,
            self.resource_governor.retained_memory(),
        )
    }
    pub(in crate::engine) fn load_object_policy_for_query(
        &self,
        tenant: &str,
        deadline: Deadline,
        work: Option<&mut ResourceBudget>,
        memory: &cognivium_common::SharedMemoryBudget,
    ) -> Result<Option<ObjectPolicyLease>> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !self.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "object-policy source is unavailable".into(),
            });
        }
        let (head, mark, security) = {
            let state = self.object_policy_state()?;
            (
                state.commit_seq,
                state.object_policies.watermark(tenant)?,
                state.object_policies.security_state(tenant)?,
            )
        };
        load_object_policy_at(
            &self.storage,
            self.instance.clone(),
            self.resource_governor.retained_memory(),
            memory,
            tenant,
            deadline,
            work,
            head,
            mark,
            security,
        )
    }

    pub fn current_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        deadline_ms: u64,
    ) -> Result<ObjectPolicyLease> {
        let deadline = deadline(deadline_ms)?;
        let lease = self
            .load_current_object_policy(&principal.tenant, deadline)?
            .ok_or_else(|| {
                if principal.bootstrap && principal.workspace.is_none() {
                    Error::NotFound
                } else {
                    Error::Forbidden
                }
            })?;
        lease.authorize_management(principal, deadline)?;
        lease.verify_current(self)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(lease)
    }
}

#[allow(clippy::too_many_arguments)]
fn load_object_policy_at(
    storage: &LocalStorage,
    instance: Arc<instance::DatabaseInstance>,
    owner_memory: &cognivium_common::SharedMemoryBudget,
    allocation_memory: &cognivium_common::SharedMemoryBudget,
    tenant: &str,
    deadline: Deadline,
    work: Option<&mut ResourceBudget>,
    head: u64,
    mark: Option<super::catalog::Watermark>,
    security: Option<ObjectSecurityState>,
) -> Result<Option<ObjectPolicyLease>> {
    let Some(mark) = mark else { return Ok(None) };
    if let Some(work) = work {
        work.consume_candidates(1).map_err(succession::work_error)?;
        work.consume_io(mark.record_bytes as u64)
            .map_err(succession::work_error)?;
    }
    let security =
        security.ok_or_else(|| corrupt_message("object-policy source lacks its security head"))?;
    let ownership = validation::reserve(allocation_memory, mark.source_bytes)?;
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    decode_policy_source(
        authority.as_ref(),
        instance,
        owner_memory,
        tenant,
        deadline,
        mark,
        security,
        ownership,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_captured_object_policy(
    authority: &dyn authority::AuthorityReadSnapshot,
    instance: Arc<instance::DatabaseInstance>,
    memory: &cognivium_common::SharedMemoryBudget,
    tenant: &str,
    deadline: Deadline,
    work: Option<&mut ResourceBudget>,
    mark: Option<super::catalog::Watermark>,
    security: Option<ObjectSecurityState>,
) -> Result<Option<ObjectPolicyLease>> {
    let Some(mark) = mark else { return Ok(None) };
    if let Some(work) = work {
        work.consume_candidates(1).map_err(succession::work_error)?;
        work.consume_io(mark.record_bytes as u64)
            .map_err(succession::work_error)?;
    }
    let security =
        security.ok_or_else(|| corrupt_message("object-policy source lacks its security head"))?;
    let ownership = validation::reserve(memory, mark.source_bytes)?;
    decode_policy_source(
        authority, instance, memory, tenant, deadline, mark, security, ownership,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_policy_source(
    authority: &dyn authority::AuthorityReadSnapshot,
    instance: Arc<instance::DatabaseInstance>,
    owner_memory: &cognivium_common::SharedMemoryBudget,
    tenant: &str,
    deadline: Deadline,
    mark: super::catalog::Watermark,
    security: ObjectSecurityState,
    ownership: MemoryReservation,
) -> Result<Option<ObjectPolicyLease>> {
    let mut result = None;
    authority.visit_durable_record_bytes(
        CommitSeq(mark.commit_seq),
        mark.record_bytes,
        deadline,
        &mut |bytes| {
            if result.is_some() {
                return Err(corrupt_message(
                    "object-policy source returned duplicate records",
                ));
            }
            result = Some(decode_bound_record(bytes, mark)?);
            Ok(())
        },
    )?;
    let Some(record) = result else {
        return Err(corrupt_message(
            "object-policy source is not an integration record",
        ));
    };
    if record.tenant_id != tenant || record.commit_seq != mark.commit_seq {
        return Err(corrupt_message("object-policy source identity differs"));
    }
    let publication = record
        .operation
        .policy_publication()
        .ok_or_else(|| corrupt_message("object-policy source has a different operation"))?;
    let snapshot = PolicySnapshot::from_json(publication.document.as_bytes())
        .map_err(|_| corrupt_message("object-policy source fails compilation"))?;
    if validation::validate_envelope(&record, &snapshot)? != mark {
        return Err(corrupt_message(
            "object-policy source disagrees with its current locator",
        ));
    }
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let publication = record
        .operation
        .into_policy_publication()
        .expect("validated policy operation");
    Ok(Some(ObjectPolicyLease {
        publication,
        snapshot,
        commit_seq: mark.commit_seq,
        security,
        _ownership: ownership,
        source_memory: owner_memory.clone(),
        instance,
    }))
}

pub(in crate::engine) fn load_encrypted_object_policy(
    storage: &LocalStorage,
    state: &State,
    instance: Arc<instance::DatabaseInstance>,
    memory: &cognivium_common::SharedMemoryBudget,
    tenant: &str,
    deadline: Deadline,
) -> Result<Option<ObjectPolicyLease>> {
    load_object_policy_at(
        storage,
        instance,
        memory,
        memory,
        tenant,
        deadline,
        None,
        state.commit_seq,
        state.object_policies.watermark(tenant)?,
        state.object_policies.security_state(tenant)?,
    )
}

pub(super) fn decode_bound_record(
    bytes: &[u8],
    mark: super::catalog::Watermark,
) -> Result<IntegrationRecord> {
    if bytes.len() != mark.record_bytes
        || *blake3::hash(bytes).as_bytes() != mark.record_fingerprint
    {
        return Err(corrupt_message(
            "object-policy raw authority fingerprint differs from its locator",
        ));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| corrupt_message("object-policy authority record cannot be decoded"))
}
