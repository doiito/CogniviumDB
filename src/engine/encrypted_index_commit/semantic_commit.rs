//! Typed native semantic preparations; original owners and bindings survive keys.
use super::*;
use std::marker::PhantomData;

#[cfg(test)]
mod drop_probe;
#[cfg(test)]
pub(in crate::engine) use drop_probe::{SemanticDropProbe, SemanticDropScope};

pub(in crate::engine) struct SemanticContract<K>(PhantomData<K>);
pub(in crate::engine) struct SemanticDocument;
pub(in crate::engine) struct SemanticManagement;
type PreparedSemantic<K, O> = PreparedCommit<SemanticContract<K>, Deadline, O>;
pub(in crate::engine) type PreparedSemanticManagementCommit<O> =
    PreparedSemantic<SemanticManagement, O>;
pub(in crate::engine) type PreparedSemanticDocumentCommit<O> =
    PreparedSemantic<SemanticDocument, O>;

pub(in crate::engine) struct OwnedSemanticRecord<R, O> {
    record: R,
    deadline: Deadline,
    planning: O,
}
impl<R, O> OwnedSemanticRecord<R, O> {
    pub(in crate::engine) fn new(record: R, deadline: Deadline, planning: O) -> Self {
        Self {
            record,
            deadline,
            planning,
        }
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_semantic_document(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            IntegrationRecord,
            semantic_write_memory::SemanticOperationAdmission,
        >,
    ) -> Result<PreparedSemanticDocumentCommit<semantic_write_memory::SemanticOperationAdmission>>
    {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        encrypted_semantic::validate_envelope(&record)?;
        semantic_write_memory::validate_operation_admission(
            &record.operation,
            Some(&operation_admission),
        )?;
        hook_rules::validate_record_stamp(state, &record)?;
        hook_rules::validate_business_outbox_route(state, &record)?;
        hook_rules::validate_trigger_audit(state, &record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Integration(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_context_registration(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            context_registration_memory::ContextOperationAdmission,
        >,
    ) -> Result<
        PreparedSemanticManagementCommit<context_registration_memory::ContextOperationAdmission>,
    > {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_context_registration_envelope_fields(&record)?;
        operation_admission.validate(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        hook_rules::validate_management_outbox_route(state, &record)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(record));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.context_catalog.is_none() {
            return Err(corrupt(
                "encrypted Context registration is missing its catalog owner",
            ));
        }
        admission.context_prevalidated = true;
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_shape_set_registration(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            shape_set_registration_memory::ShapeSetOperationAdmission,
        >,
    ) -> Result<PreparedSemanticManagementCommit<MemoryReservation>> {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_shape_set_registration_envelope_fields(&record)?;
        operation_admission.validate(&record)?;
        hook_rules::validate_management_outbox_route(state, &record)?;
        let parts = operation_admission.into_compiled_and_record_owner();
        let planning = parts.1;
        let admitted_record = record;
        let compiled = parts.0;
        let tenant = admitted_record.tenant_id.clone();
        let idempotency_key = admitted_record.idempotency_key.clone();
        let shape_set_catalog = state
            .semantic
            .prepare_shape_set_catalog_admission(&admitted_record, compiled)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(admitted_record));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.shape_set_catalog.is_some() || admission.shape_set_prevalidated {
            return Err(corrupt(
                "encrypted ShapeSet registration duplicated its catalog owner",
            ));
        }
        admission.shape_set_catalog = Some(shape_set_catalog);
        admission.shape_set_prevalidated = true;
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            planning,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_ontology_registration(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            ontology_registration_memory::OntologyOperationAdmission,
        >,
    ) -> Result<PreparedSemanticManagementCommit<MemoryReservation>> {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_ontology_registration_envelope_fields(&record)?;
        operation_admission.validate(&record)?;
        hook_rules::validate_management_outbox_route(state, &record)?;
        let parts = operation_admission.into_compiled_and_record_owner();
        let planning = parts.1;
        let admitted_record = record;
        let compiled = parts.0;
        let tenant = admitted_record.tenant_id.clone();
        let idempotency_key = admitted_record.idempotency_key.clone();
        let ontology_catalog = state
            .semantic
            .prepare_ontology_catalog_admission(&admitted_record, compiled)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(admitted_record));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.ontology_catalog.is_some() || admission.ontology_prevalidated {
            return Err(corrupt(
                "encrypted Ontology registration duplicated its catalog owner",
            ));
        }
        admission.ontology_catalog = Some(ontology_catalog);
        admission.ontology_prevalidated = true;
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            planning,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_projection_set_registration(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            projection_set_registration_memory::ProjectionSetOperationAdmission,
        >,
    ) -> Result<PreparedSemanticManagementCommit<MemoryReservation>> {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_projection_set_registration_envelope_fields(&record)?;
        operation_admission.validate(&record)?;
        hook_rules::validate_management_outbox_route(state, &record)?;
        let parts = operation_admission.into_compiled_and_record_owner();
        let planning = parts.1;
        let admitted_record = record;
        let compiled = parts.0;
        let tenant = admitted_record.tenant_id.clone();
        let idempotency_key = admitted_record.idempotency_key.clone();
        let projection_set_catalog = state
            .semantic
            .prepare_projection_set_catalog_admission(&admitted_record, compiled)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(admitted_record));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.projection_set_catalog.is_some() || admission.projection_set_prevalidated {
            return Err(corrupt(
                "encrypted ProjectionSet registration duplicated its catalog owner",
            ));
        }
        admission.projection_set_catalog = Some(projection_set_catalog);
        admission.projection_set_prevalidated = true;
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            planning,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_shape_set_activation(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            shape_set_activation_memory::ShapeSetActivationAdmission,
        >,
    ) -> Result<
        PreparedSemanticManagementCommit<shape_set_activation_memory::ShapeSetActivationAdmission>,
    > {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_shape_set_activation_envelope(&record)?;
        operation_admission.validate(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        hook_rules::validate_management_outbox_route(state, &record)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.shape_set_active_catalog.is_none() {
            return Err(corrupt(
                "encrypted ShapeSet activation is missing its active catalog owner",
            ));
        }
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_ontology_activation(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            ontology_activation_memory::OntologyActivationAdmission,
        >,
    ) -> Result<
        PreparedSemanticManagementCommit<ontology_activation_memory::OntologyActivationAdmission>,
    > {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_ontology_activation_envelope(&record)?;
        operation_admission.validate(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        hook_rules::validate_management_outbox_route(state, &record)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.ontology_active_catalog.is_none() {
            return Err(corrupt(
                "encrypted Ontology activation is missing its active catalog owner",
            ));
        }
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_projection_set_activation(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            projection_set_activation_memory::ProjectionSetActivationAdmission,
        >,
    ) -> Result<
        PreparedSemanticManagementCommit<
            projection_set_activation_memory::ProjectionSetActivationAdmission,
        >,
    > {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        semantic::validate_projection_set_activation_envelope(&record)?;
        operation_admission.validate(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        hook_rules::validate_management_outbox_route(state, &record)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        if admission.projection_set_active_catalog.is_none() {
            return Err(corrupt(
                "encrypted ProjectionSet activation is missing its active catalog owner",
            ));
        }
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_projection_build(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        memory: &SharedMemoryBudget,
        owned: OwnedSemanticRecord<
            ManagementRecord,
            crate::engine::semantic_projection_build::ProjectionRecordMemory,
        >,
        proof_memory_bytes: usize,
    ) -> Result<
        PreparedSemanticManagementCommit<
            crate::engine::semantic_projection_build::ProjectionRecordMemory,
        >,
    > {
        let operation_admission = owned.planning;
        let record = owned.record;
        let deadline = owned.deadline;
        self.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        validate_projection_set_build_envelope(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        hook_rules::validate_management_outbox_route(state, &record)?;
        let (projection_set_id, generation, rows, failure_count) = match &record.operation {
            ManagementOperation::BuildProjectionSet {
                projection_set_id,
                generation,
                rows,
                failure_count,
                ..
            } => (
                projection_set_id,
                *generation,
                rows.as_slice(),
                *failure_count,
            ),
            _ => unreachable!("validated ProjectionSet build operation"),
        };
        let rows_admission = if failure_count == 0 && !rows.is_empty() {
            state.semantic.prepare_projection_rows_admission(
                &tenant,
                projection_set_id,
                generation,
                rows,
            )?
        } else {
            None
        };
        let proof_memory = memory
            .reserve(proof_memory_bytes)
            .map_err(|error| Error::Backpressure {
                code: "PROJECTION_MEMORY".into(),
                message: format!(
                    "encrypted ProjectionSet apply-proof memory is exhausted: {}",
                    error.message
                ),
            })?
            .into_prepaid_budget();
        let proof = prepare_projection_build_apply_proof(state, &record, deadline, &proof_memory)?;
        drop(proof_memory);
        let storage_payload = reserve_projection_durable_payload(&proof, 1, memory)?;
        storage_payload.validate(&proof, 1)?;
        deadline.check().map_err(semantic_error)?;
        let durable = DurableRecord::Management(Box::new(record));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        admission.projection = Some(ProjectionCommitAdmission {
            rows: rows_admission,
            proof,
            _storage_payload: storage_payload,
        });
        deadline.check().map_err(semantic_error)?;
        Ok(self.finish_semantic_preparation(
            admission,
            durable,
            tenant,
            idempotency_key,
            deadline,
            operation_admission,
        ))
    }
    #[allow(clippy::too_many_arguments)]
    fn finish_semantic_preparation<K, O>(
        &self,
        mut admission: Admission,
        record: DurableRecord,
        tenant: String,
        idempotency_key: String,
        deadline: Deadline,
        planning: O,
    ) -> PreparedSemantic<K, O> {
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: PhantomData,
            _planning: planning,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_prepared_semantic_document<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedSemanticDocumentCommit<O>,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.finish_semantic(
            wal,
            storage,
            state,
            active,
            prepared,
            fault,
            Self::integration_response,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_prepared_semantic_management<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedSemanticManagementCommit<O>,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        let DurableRecord::Management(record) = &prepared.record else {
            return Err(corrupt(
                "semantic management ticket carries another record type",
            ));
        };
        let (code, message) = match &record.operation {
            ManagementOperation::RegisterContext { .. } => (
                "ENCRYPTED_CONTEXT_RESPONSE_MISSING",
                "durable encrypted Context response is absent after apply",
            ),
            ManagementOperation::RegisterShapeSet { .. } => (
                "ENCRYPTED_SHAPE_SET_RESPONSE_MISSING",
                "durable encrypted ShapeSet response is absent after apply",
            ),
            ManagementOperation::RegisterOntology { .. } => (
                "ENCRYPTED_ONTOLOGY_RESPONSE_MISSING",
                "durable encrypted Ontology response is absent after apply",
            ),
            ManagementOperation::RegisterProjectionSet { .. } => (
                "ENCRYPTED_PROJECTION_SET_RESPONSE_MISSING",
                "durable encrypted ProjectionSet response is absent after apply",
            ),
            ManagementOperation::ActivateShapeSet { .. } => (
                "ENCRYPTED_SHAPE_SET_ACTIVATION_RESPONSE_MISSING",
                "durable encrypted ShapeSet activation response is absent after apply",
            ),
            ManagementOperation::ActivateOntology { .. } => (
                "ENCRYPTED_ONTOLOGY_ACTIVATION_RESPONSE_MISSING",
                "durable encrypted Ontology activation response is absent after apply",
            ),
            ManagementOperation::ActivateProjectionSet { .. } => (
                "ENCRYPTED_PROJECTION_SET_ACTIVATION_RESPONSE_MISSING",
                "durable encrypted ProjectionSet activation response is absent after apply",
            ),
            ManagementOperation::BuildProjectionSet { .. } => (
                "ENCRYPTED_PROJECTION_BUILD_RESPONSE_MISSING",
                "durable encrypted ProjectionSet build response is absent after apply",
            ),
            _ => return Err(corrupt("semantic management ticket has another operation")),
        };
        self.finish_semantic(
            wal,
            storage,
            state,
            active,
            prepared,
            fault,
            |this, state, tenant, key| {
                state
                    .knowledge
                    .management_idempotency
                    .get(&(tenant, key))
                    .cloned()
                    .ok_or_else(|| this.fence(code, message))
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_semantic<K, O, R>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedSemantic<K, O>,
        fault: CommitFault,
        response: impl FnOnce(&mut Self, &State, String, String) -> Result<R>,
    ) -> Result<R> {
        self.require_healthy()?;
        let persisted = matches!(prepared.admission.wal_append, WalAppend::Persisted(_));
        // Keep the original document/management final for already durable
        // records, including completion after the caller's original endpoint.
        if !persisted {
            prepared.deadline.check().map_err(semantic_error)?;
        }
        let expected = prepared.original_head();
        if state.commit_seq != expected
            || wal.head()
                != if persisted {
                    prepared.admission.commit_seq
                } else {
                    expected
                }
            || storage.head().map_err(storage_error)?.0 != expected
        {
            if persisted {
                return Err(self.fence(
                    "ENCRYPTED_SEMANTIC_APPLY_PARENT",
                    "durable semantic parent changed before logical publication",
                ));
            }
            return Err(Error::Backpressure {
                code: "ENCRYPTED_SEMANTIC_PLAN_STALE".into(),
                message: "encrypted semantic original commit parent changed".into(),
            });
        }
        let _planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        self.commit_admission(wal, storage, state, admission, record, fault)?;
        self.synchronize_active(state, active, commit_seq)?;
        response(self, state, tenant, idempotency_key)
    }
}

impl<K, O> PreparedSemantic<K, O> {
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
    ) -> Result<()> {
        self.persist_wal_admission(
            wal,
            "semantic candidate is not admitted for original WAL I/O",
        )
    }
}
