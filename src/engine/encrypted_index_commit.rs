//! Shared durable commit boundary for the private encrypted database profile.
//!
//! Index operations add Catalog/artifact validation around this record-neutral
//! WAL, Storage and State tail; Knowledge commits use the same owner. The
//! production encrypted profile is not exposed yet.

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use cognivium_index_artifact_local::{
    EncryptedArtifactPhysicalBinding, PreparedEncryptedArtifactReencryption,
};
#[cfg(test)]
use cognivium_index_artifact_local::{
    EncryptedLocalArtifactStore, PreparedEncryptedArtifactPublication,
};
use cognivium_index_catalog::{IndexGenerationArtifactRebinding, LifecycleState, Reclamation};
#[cfg(test)]
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_resource_api::ManagedWriteResponse;
use cognivium_storage_api::{CommitReceipt, PreparedWrite};
use cognivium_storage_local::LocalStorage;
use cognivium_types::CommitSeq;
use cognivium_wal::EncryptedWalRuntime;
use std::sync::Arc;

#[cfg(test)]
use super::initialization::encrypted_index_artifact_error;

use super::{
    Error, Result, State,
    authority::AuthorityRepository,
    claim_batch_transition, context_registration_memory, contradiction, encrypted_memory,
    encrypted_semantic, history_admission, hook_rules, hook_trust,
    indexes::{
        encrypted_active::{EncryptedActiveIndexSet, PreparedActiveRebinding, PreparedActiveSwap},
        index_error, semantic_error, validate_index_admin, validate_index_generation,
    },
    initialization::validate_encrypted_index_artifact_binding,
    memory_consolidation, memory_consolidation_memory, memory_feedback,
    memory_feedback_adjudication, memory_ttl, observation_quarantine, ontology_activation_memory,
    ontology_registration_memory,
    persistence::{
        IntegrationApplyAdmissions, ManagementApplyAdmissions,
        apply_durable_record_with_replay_memory, apply_integration_record_with_admissions,
        apply_management_record_with_admissions, owned_storage_record_batch_until,
        prepare_memory_state_admissions, prepare_projection_rows_delta_admission,
        prepare_resource_catalog_admission, prepare_semantic_document_state_admission,
        validate_record_recovery_memory,
    },
    projection_set_activation_memory, projection_set_registration_memory, provenance_execution,
    semantic,
    semantic_projection_build::{
        ProjectionBuildApplyProof, ProjectionDurablePayloadAdmission,
        prepare_projection_build_apply_proof, reserve_projection_durable_payload,
        validate_projection_set_build_envelope,
    },
    semantic_write_memory, shape_set_activation_memory, shape_set_registration_memory,
    state::HistoryDirectoryAdmission,
    state::{
        ContextCatalogAdmission, MemoryStateAdmission, OntologyActiveCatalogAdmission,
        OntologyCatalogAdmission, ProjectionRowsAdmission, ProjectionRowsDeltaAdmission,
        ProjectionSetActiveCatalogAdmission, ProjectionSetCatalogAdmission,
        ResourceCatalogAdmission, SemanticDocumentStateAdmission, ShapeSetActiveCatalogAdmission,
        ShapeSetCatalogAdmission,
    },
    storage_error, wal,
};
#[cfg(test)]
use crate::model::TransactionRecord;
use crate::model::{
    DurableRecord, IngestResponse, IntegrationOperation, IntegrationRecord, ManagementOperation,
    ManagementRecord, ManagementResponse, MemoryTtlReapResponse,
};

mod business;
pub(in crate::engine) use business::{
    OwnedBusinessRecord, PreparedManagedBusinessCommit, PreparedTtlBusinessCommit,
};
mod governance;
mod index_plan;
pub(in crate::engine) use index_plan::{IndexCommitEnvelope, IndexCommitOwner};
mod index_publication;
#[cfg(test)]
pub(in crate::engine) use index_publication::PreparedIndexPublicationCommit;
pub(in crate::engine) use index_publication::PublicationFault;
mod index_rebinding;
mod index_reclamation;
#[cfg(test)]
pub(in crate::engine) use index_rebinding::PreparedIndexRebindingCommit;
#[cfg(test)]
pub(in crate::engine) use index_reclamation::PreparedIndexReclamationCommit;
pub(in crate::engine) use index_reclamation::ReclamationFault;
mod index_transition;
pub(in crate::engine) use index_rebinding::RebindingFault;
mod knowledge;
pub(in crate::engine) use governance::PreparedGovernanceCommit;
#[cfg(test)]
pub(in crate::engine) use governance::{GovernanceClockProbe, GovernanceClockScope};
#[cfg(test)]
pub(in crate::engine) use governance::{GovernanceDropProbe, GovernanceDropScope};
mod prepared;
pub(in crate::engine) use prepared::PreparedCommit;
#[cfg(unix)]
mod retention_generation;
#[cfg(unix)]
mod retention_registration;
#[cfg(unix)]
pub(in crate::engine) use retention_generation::PreparedRetentionGenerationCommit;
#[cfg(unix)]
pub(in crate::engine) use retention_registration::RetentionRegistrationPlanning;
#[cfg(all(test, feature = "fault-injection"))]
mod prepared_clock_probe;
#[cfg(all(test, feature = "fault-injection"))]
pub(in crate::engine) use prepared_clock_probe::{PreparedClockProbe, PreparedClockScope};
mod semantic_commit;
pub(in crate::engine) use semantic_commit::{
    OwnedSemanticRecord, PreparedSemanticDocumentCommit, PreparedSemanticManagementCommit,
};
#[cfg(test)]
pub(in crate::engine) use semantic_commit::{SemanticDropProbe, SemanticDropScope};
mod security;
pub(in crate::engine) use prepared::{
    PreparedKnowledgeCommit, PreparedResourceCommit, PreparedSecurityCommit,
};
mod storage;
use storage::PreparedStorage;
mod retention_delta;
mod retention_existing_switch;
mod retention_first_activation;
mod retention_switch_visibility;
use retention_delta::{PendingRetention, RetentionAdmission, RetentionBinding};
pub(in crate::engine) use retention_existing_switch::ExistingSwitchPlanning;
pub(in crate::engine) use retention_first_activation::FirstActivationPlanning;
pub(in crate::engine) use retention_switch_visibility::RetentionSwitchVisibility;
pub(in crate::engine) use retention_switch_visibility::RetentionSwitchVisibilityPermit;
pub(in crate::engine) use retention_switch_visibility::{
    OriginalRetentionSwitchAppend, RetentionSwitchEpoch,
};
mod wal_append;
use wal_append::WalAppend;
#[cfg(unix)]
pub(in crate::engine) use wal_append::append_root_bound_payload;

#[derive(Debug, Default)]
pub(in crate::engine) struct EncryptedCommitCoordinator {
    fenced: bool,
    retention: Option<RetentionBinding>,
    retention_pending: Option<PendingRetention>,
    retention_switch_visibility: Option<Arc<RetentionSwitchVisibility>>,
    #[cfg(feature = "fault-injection")]
    index_reencryption_faults:
        Option<super::index_reencryption_faults::IndexReencryptionCommitFaultController>,
    #[cfg(feature = "fault-injection")]
    hook_trust_commit_faults: Option<super::HookTrustCommitFaultController>,
    #[cfg(feature = "fault-injection")]
    hook_rule_commit_faults: Option<super::HookRuleCommitFaultController>,
    #[cfg(feature = "fault-injection")]
    hooked_resource_commit_faults: Option<super::HookedResourceCommitFaultController>,
}

struct Admission {
    payload: Vec<u8>,
    _payload_memory: MemoryReservation,
    storage: PreparedStorage,
    wal_append: WalAppend,
    history: Option<HistoryDirectoryAdmission>,
    observation: Option<super::state::ObservationAdmission>,
    evidence: Option<super::state::EvidenceAdmission>,
    commit_seq: u64,
    projection: Option<ProjectionCommitAdmission>,
    context_catalog: Option<ContextCatalogAdmission>,
    context_prevalidated: bool,
    shape_set_catalog: Option<ShapeSetCatalogAdmission>,
    shape_set_prevalidated: bool,
    shape_set_active_catalog: Option<ShapeSetActiveCatalogAdmission>,
    ontology_catalog: Option<OntologyCatalogAdmission>,
    ontology_prevalidated: bool,
    ontology_active_catalog: Option<OntologyActiveCatalogAdmission>,
    projection_set_catalog: Option<ProjectionSetCatalogAdmission>,
    projection_set_prevalidated: bool,
    projection_set_active_catalog: Option<ProjectionSetActiveCatalogAdmission>,
    semantic_document: Option<SemanticDocumentStateAdmission>,
    semantic_projection: Option<ProjectionRowsDeltaAdmission>,
    memory_state: Option<Vec<MemoryStateAdmission>>,
    resource_catalog: Option<ResourceCatalogAdmission>,
    consolidation_prevalidated: bool,
    hook: Option<cognivium_hook_ir::PreparedChange>,
    hook_trust: Option<cognivium_hook_ir::PreparedTrustTransition>,
    security: security::DurableAdmission,
    retention_delta: Option<RetentionAdmission>,
}

struct CommitApplyContext<'a> {
    record: DurableRecord,
    knowledge_predecessor: Option<&'a crate::model::Observation>,
    retention: Option<&'a mut Option<super::retention_catalog_admission::CatalogAdmission>>,
}

struct ProjectionCommitAdmission {
    rows: Option<ProjectionRowsAdmission>,
    proof: ProjectionBuildApplyProof,
    _storage_payload: ProjectionDurablePayloadAdmission,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum CommitFault {
    None,
    IndexReencryption,
    #[cfg(test)]
    AfterArtifactHandoff,
    #[cfg(test)]
    AfterWalAppend,
    #[cfg(test)]
    AfterStateApply,
}

impl EncryptedCommitCoordinator {
    #[cfg(feature = "fault-injection")]
    pub(in crate::engine) fn with_index_reencryption_faults(
        mut self,
        faults: Option<super::index_reencryption_faults::IndexReencryptionCommitFaultController>,
    ) -> Self {
        self.index_reencryption_faults = faults;
        self
    }

    #[cfg(feature = "fault-injection")]
    pub(in crate::engine) fn with_hook_commit_faults(
        mut self,
        trust: Option<super::HookTrustCommitFaultController>,
        rule: Option<super::HookRuleCommitFaultController>,
        resource: Option<super::HookedResourceCommitFaultController>,
    ) -> Self {
        self.hook_trust_commit_faults = trust;
        self.hook_rule_commit_faults = rule;
        self.hooked_resource_commit_faults = resource;
        self
    }

    #[cfg(feature = "fault-injection")]
    fn hit_index_reencryption_fault(
        &mut self,
        point: super::index_reencryption_faults::IndexReencryptionCommitFaultPoint,
        code: &'static str,
    ) -> Result<()> {
        let Some(controller) = self.index_reencryption_faults.clone() else {
            return Ok(());
        };
        controller.hit(point).map_err(|error| {
            self.fence(
                code,
                format!("injected encrypted Index reencryption boundary failure: {error}"),
            )
        })
    }

    #[cfg(feature = "fault-injection")]
    fn hit_hook_commit_fault(
        &mut self,
        target: super::hook_commit_faults::HookCommitFaultTarget,
        point: super::HookCommitFaultPoint,
    ) -> Result<()> {
        let controller = match target {
            super::hook_commit_faults::HookCommitFaultTarget::TrustTransition => {
                self.hook_trust_commit_faults.clone()
            }
            super::hook_commit_faults::HookCommitFaultTarget::RulePublication => {
                self.hook_rule_commit_faults.clone()
            }
            super::hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite => {
                self.hooked_resource_commit_faults.clone()
            }
        };
        let Some(controller) = controller else {
            return Ok(());
        };
        controller.hit(point).map_err(|_| {
            let (code, message) = match target {
                super::hook_commit_faults::HookCommitFaultTarget::TrustTransition => (
                    "ENCRYPTED_HOOK_TRUST_COMMIT_FAULT",
                    "encrypted Hook trust commit hit an injected fault",
                ),
                super::hook_commit_faults::HookCommitFaultTarget::RulePublication => (
                    "ENCRYPTED_HOOK_RULE_COMMIT_FAULT",
                    "encrypted Hook rule commit hit an injected fault",
                ),
                super::hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite => (
                    "ENCRYPTED_HOOKED_RESOURCE_COMMIT_FAULT",
                    "encrypted Hooked Resource commit hit an injected fault",
                ),
            };
            if point == super::HookCommitFaultPoint::BeforeWal {
                Error::RecoveryRequired {
                    code: code.into(),
                    message: message.into(),
                }
            } else {
                self.fence(code, message)
            }
        })
    }

    pub(in crate::engine) fn replay_for_request(
        &self,
        state: &State,
        tenant: &str,
        idempotency_key: &str,
        request_digest: &str,
    ) -> Result<Option<ManagedWriteResponse>> {
        self.require_healthy()?;
        super::resources::validate_integration_identity(tenant, idempotency_key)?;
        validate_request_digest(request_digest)?;
        let key = (tenant.to_owned(), idempotency_key.to_owned());
        let Some(response) = state.resource.integration_idempotency.get(&key) else {
            if state
                .resource
                .integration_request_digests
                .contains_key(&key)
            {
                return Err(corrupt(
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

    #[cfg(test)]
    pub(in crate::engine) fn commit(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        memory: &SharedMemoryBudget,
        publication: PreparedEncryptedArtifactPublication<'_>,
        record: DurableRecord,
    ) -> Result<ManagedWriteResponse> {
        self.commit_inner(
            wal_owner,
            storage,
            state,
            memory,
            publication,
            record,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn commit_inner(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        memory: &SharedMemoryBudget,
        publication: PreparedEncryptedArtifactPublication<'_>,
        record: DurableRecord,
        _fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let (tenant, idempotency_key) = {
            let integration = integration_record(&record)?;
            (
                integration.tenant_id.clone(),
                integration.idempotency_key.clone(),
            )
        };
        let admission = match self
            .prepare_record(wal_owner, storage, state, memory, &record, |integration| {
                let generation = match &integration.operation {
                    IntegrationOperation::PublishIndexGeneration { generation } => generation,
                    _ => {
                        return Err(Error::InvalidInput(
                            "encrypted index transaction requires a publication record".into(),
                        ));
                    }
                };
                validate_index_generation(generation)?;
                state
                    .catalog
                    .index_catalog
                    .validate_publish_ready(generation)
                    .map_err(index_error)?;
                let artifact = generation.artifact.as_ref().ok_or_else(|| {
                    Error::InvalidInput("encrypted index generation has no artifact binding".into())
                })?;
                if artifact.encrypted_manifest_digest()
                    != Some(publication.receipt().encrypted_manifest_digest())
                {
                    return Err(corrupt(
                        "encrypted index receipt outer digest differs from durable record",
                    ));
                }
                validate_encrypted_index_artifact_binding(
                    publication.receipt().logical_body(),
                    publication.receipt().logical_manifest_digest(),
                    generation,
                    artifact,
                )
            })
            .and_then(|mut admission| {
                // This direct cfg(test) adapter has no external Engine phase.
                // Resolve its original pressure before disarming publication
                // cleanup; every refusal still takes the quarantine branch.
                if admission.storage.needs_pressure() {
                    admission.storage.resume_pressure(storage, None)?;
                }
                Ok(admission)
            }) {
            Ok(admission) => admission,
            Err(error) => {
                publication
                    .quarantine("encrypted index transaction rejected before catalog WAL")
                    .map_err(encrypted_index_artifact_error)?;
                return Err(error);
            }
        };

        // No fallible admission may be inserted between this handoff and WAL.
        publication.begin_catalog_commit();
        #[cfg(test)]
        if _fault == CommitFault::AfterArtifactHandoff {
            return Err(self.fence(
                "ENCRYPTED_INDEX_WAL_BOUNDARY",
                "injected failure after artifact handoff",
            ));
        }
        self.commit_admission(wal_owner, storage, state, admission, record, _fault)?;
        self.integration_response(state, tenant, idempotency_key)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_transition(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        artifact_store: &EncryptedLocalArtifactStore,
        index_memory: &IndexMemoryRuntime,
        active: &mut EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        learned_sparse_runtime: Option<&crate::engine::learned_sparse::LearnedSparseRuntime>,
        record: DurableRecord,
    ) -> Result<ManagedWriteResponse> {
        self.commit_transition_inner(
            wal_owner,
            storage,
            state,
            artifact_store,
            index_memory,
            active,
            memory,
            learned_sparse_runtime,
            record,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn commit_transition_inner(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        artifact_store: &EncryptedLocalArtifactStore,
        index_memory: &IndexMemoryRuntime,
        active: &mut EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        learned_sparse_runtime: Option<&crate::engine::learned_sparse::LearnedSparseRuntime>,
        record: DurableRecord,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let integration = integration_record(&record)?;
        validate_index_admin(&integration.tenant_id, &integration.idempotency_key)?;
        let request_digest = integration.request_digest.as_deref().ok_or_else(|| {
            Error::InvalidInput("encrypted index transition requires a request digest".into())
        })?;
        if let Some(response) = self.replay_for_request(
            state,
            &integration.tenant_id,
            &integration.idempotency_key,
            request_digest,
        )? {
            return Ok(response);
        }
        let (activation, lifecycle) = transition_payload(state, integration)?;
        let prepared = active.prepare_swap(
            state,
            artifact_store,
            index_memory,
            &activation,
            lifecycle,
            learned_sparse_runtime,
        )?;
        self.commit_transition_prepared(
            wal_owner, storage, state, active, memory, record, prepared, fault,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_transition_prepared(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &mut EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: DurableRecord,
        prepared: PreparedActiveSwap,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let integration = integration_record(&record)?;
        let record_commit_seq = record.commit_seq();
        let tenant = integration.tenant_id.clone();
        let idempotency_key = integration.idempotency_key.clone();
        validate_index_admin(&integration.tenant_id, &integration.idempotency_key)?;
        let request_digest = integration.request_digest.as_deref().ok_or_else(|| {
            Error::InvalidInput("encrypted index transition requires a request digest".into())
        })?;
        if let Some(response) = self.replay_for_request(
            state,
            &integration.tenant_id,
            &integration.idempotency_key,
            request_digest,
        )? {
            return Ok(response);
        }
        let (activation, lifecycle) = transition_payload(state, integration)?;
        active.validate_prepared_swap(state, &activation, lifecycle, &prepared)?;
        let admission =
            self.prepare_record(wal_owner, storage, state, memory, &record, |integration| {
                let (validated, validated_lifecycle) = transition_payload(state, integration)?;
                if validated != activation || validated_lifecycle != lifecycle {
                    return Err(Error::Conflict(
                        "encrypted index transition changed during admission".into(),
                    ));
                }
                Ok(())
            })?;
        self.commit_admission(wal_owner, storage, state, admission, record, fault)?;
        active.install_swap(state, prepared).map_err(|error| {
            self.fence(
                "ENCRYPTED_INDEX_ACTIVE_SWAP",
                format!("durable encrypted index transition awaits reopen: {error}"),
            )
        })?;
        self.synchronize_active(state, active, record_commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(in crate::engine) fn commit_knowledge(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: TransactionRecord,
    ) -> Result<IngestResponse> {
        self.commit_knowledge_inner(
            wal_owner,
            storage,
            state,
            active,
            memory,
            record,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_hook_rule(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
        deadline: Deadline,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if !matches!(
            record.operation,
            IntegrationOperation::PublishHookRule { .. }
        ) {
            return Err(Error::InvalidInput(
                "encrypted Hook commit requires a rule publication".into(),
            ));
        }
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let durable = DurableRecord::Integration(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(
            wal_owner,
            storage,
            state,
            admission,
            durable,
            CommitFault::None,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_hook_trust_transition(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if !matches!(
            record.operation,
            IntegrationOperation::RotateHookTrust { .. }
        ) {
            return Err(Error::InvalidInput(
                "encrypted Hook trust commit requires a transition".into(),
            ));
        }
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let durable = DurableRecord::Integration(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(wal_owner, storage, state, admission, durable, fault)?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_knowledge_with_fault(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: TransactionRecord,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        self.commit_knowledge_inner(wal_owner, storage, state, active, memory, record, fault)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn commit_knowledge_inner(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: TransactionRecord,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        self.require_healthy()?;
        let tenant = record.observation.tenant_id.clone();
        let idempotency_key = record.observation.idempotency_key.clone();
        if let Some(response) =
            crate::engine::knowledge::replay_knowledge_ingest(state, &tenant, &idempotency_key)?
        {
            return Ok(response);
        }
        if record.audit.tenant_id != tenant
            || record.audit.commit_seq != record.commit_seq
            || record.outbox.as_ref().is_some_and(|outbox| {
                outbox.tenant_id != tenant || outbox.commit_seq != record.commit_seq
            })
        {
            return Err(Error::InvalidInput(
                "encrypted knowledge record audit/outbox identity differs".into(),
            ));
        }
        let durable = DurableRecord::Knowledge(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(wal_owner, storage, state, admission, durable, fault)?;
        self.synchronize_active(state, active, commit_seq)?;
        let response = state
            .knowledge
            .idempotency
            .get(&(tenant, idempotency_key))
            .cloned()
            .ok_or_else(|| {
                self.fence(
                    "ENCRYPTED_KNOWLEDGE_RESPONSE_MISSING",
                    "durable encrypted knowledge response is absent after apply",
                )
            })?;
        Ok(response)
    }

    pub(in crate::engine) fn synchronize_active(
        &mut self,
        state: &State,
        active: &EncryptedActiveIndexSet,
        commit_seq: u64,
    ) -> Result<()> {
        active
            .synchronize_commit(state, commit_seq)
            .map_err(|error| {
                self.fence(
                    "ENCRYPTED_INDEX_SYNC_PENDING",
                    format!("durable encrypted commit awaits index reopen: {error}"),
                )
            })
    }

    fn commit_admission(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        admission: Admission,
        record: DurableRecord,
        _fault: CommitFault,
    ) -> Result<()> {
        self.commit_admission_with_context(
            wal_owner,
            storage,
            state,
            admission,
            CommitApplyContext {
                record,
                knowledge_predecessor: None,
                retention: None,
            },
            _fault,
        )
    }

    fn commit_admission_with_context(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        admission: Admission,
        context: CommitApplyContext<'_>,
        _fault: CommitFault,
    ) -> Result<()> {
        self.commit_admission_with_publication(
            wal_owner,
            storage,
            state,
            admission,
            context,
            _fault,
            |write, receipt| storage.publish_encrypted_commit_deferred(write, receipt),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_admission_with_publication(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        admission: Admission,
        context: CommitApplyContext<'_>,
        _fault: CommitFault,
        publish: impl FnOnce(Box<dyn PreparedWrite>, CommitReceipt) -> cognivium_common::Result<()>,
    ) -> Result<()> {
        let CommitApplyContext {
            record,
            knowledge_predecessor,
            mut retention,
        } = context;
        self.validate_retention_admission(&admission, &record, storage, state)?;
        if let Some(admitted) = retention.as_deref() {
            let integration = integration_record(&record)?;
            admitted
                .as_ref()
                .ok_or_else(|| corrupt("Retention commit lost its prepaid Catalog ticket"))?
                .validate_current(
                    &state.catalog.retention_catalog,
                    &integration.operation,
                    integration.commit_seq,
                )?;
        }
        if let Some(predecessor) = knowledge_predecessor {
            let DurableRecord::Knowledge(knowledge) = &record else {
                return Err(Error::InvalidInput(
                    "knowledge predecessor was attached to another record domain".into(),
                ));
            };
            super::hook_rules::validate_knowledge_promotion_with_predecessor(
                state,
                knowledge,
                Some(predecessor),
            )?;
        }
        // Keep payload and its charge together in the partially moved
        // Admission; its declared field order frees the bytes before refund.
        let Admission {
            storage: prepared_storage,
            wal_append,
            history,
            observation,
            evidence,
            commit_seq,
            projection,
            context_catalog,
            context_prevalidated,
            shape_set_catalog,
            shape_set_prevalidated,
            shape_set_active_catalog,
            ontology_catalog,
            ontology_prevalidated,
            ontology_active_catalog,
            projection_set_catalog,
            projection_set_prevalidated,
            projection_set_active_catalog,
            semantic_document,
            semantic_projection,
            memory_state,
            resource_catalog,
            consolidation_prevalidated,
            hook,
            hook_trust,
            security,
            mut retention_delta,
            ..
        } = admission;
        let (policy, resource_write) = security.into_apply();
        let prepared_storage = prepared_storage.into_admitted()?;
        #[cfg(feature = "fault-injection")]
        let hook_commit_fault_target = match &record {
            DurableRecord::Integration(record) => super::hook_commit_faults::target_for_record(
                record,
                hook.is_some(),
                hook_trust.is_some(),
            ),
            _ => None,
        };
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, super::HookCommitFaultPoint::BeforeWal)?;
        }
        // Keep the original BeforeWal fault and final authorization ahead of
        // the first physical rotation write. External key work is already done.
        let appended = self.append_wal(wal_owner, &admission.payload, wal_append)?;
        if appended != commit_seq {
            return Err(self.fence(
                "ENCRYPTED_COMMIT_WAL_SEQUENCE",
                "encrypted WAL returned a different commit sequence",
            ));
        }
        if let Some(delta) = &mut retention_delta {
            // The original WAL is already durable. Preserve its diagnostic,
            // but refuse even old replays if its derived handoff fails.
            delta
                .mark_durable(&record)
                .inspect_err(|_| self.fenced = true)?;
        }
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, super::HookCommitFaultPoint::AfterWal)?;
        }
        #[cfg(test)]
        if _fault == CommitFault::AfterWalAppend {
            return Err(self.fence(
                "ENCRYPTED_COMMIT_STORAGE_PENDING",
                "injected failure after encrypted WAL append",
            ));
        }
        #[cfg(feature = "fault-injection")]
        if _fault == CommitFault::IndexReencryption {
            self.hit_index_reencryption_fault(
                super::index_reencryption_faults::IndexReencryptionCommitFaultPoint::AfterWalAppend,
                "ENCRYPTED_COMMIT_STORAGE_PENDING",
            )?;
        }
        if let Some(observation) = observation {
            state
                .knowledge
                .observations
                .install(observation)
                .map_err(|error| {
                    self.fence(
                        "ENCRYPTED_COMMIT_OBSERVATION_PENDING",
                        format!(
                            "durable encrypted commit awaits Observation metadata recovery: {error}"
                        ),
                    )
                })?;
        }
        if let Some(evidence) = evidence {
            state
                .knowledge
                .evidence
                .install(evidence)
                .map_err(|error| {
                    self.fence(
                        "ENCRYPTED_COMMIT_EVIDENCE_PENDING",
                        format!(
                            "durable encrypted commit awaits Evidence metadata recovery: {error}"
                        ),
                    )
                })?;
        }
        if let Some(history) = history {
            state
                .knowledge
                .install_history_admission(history)
                .map_err(|error| {
                    self.fence(
                        "ENCRYPTED_COMMIT_HISTORY_PENDING",
                        format!("durable encrypted commit awaits history recovery: {error}"),
                    )
                })?;
        }
        publish(
            prepared_storage,
            CommitReceipt {
                commit_seq: CommitSeq(commit_seq),
                durable_lsn: commit_seq,
            },
        )
        .map_err(|error| {
            self.fence(
                "ENCRYPTED_COMMIT_STORAGE_PUBLISH",
                format!("durable encrypted commit awaits recovery: {error}"),
            )
        })?;
        match (record, projection, semantic_projection) {
            (DurableRecord::Management(record), Some(projection), None) => {
                if context_catalog.is_some()
                    || shape_set_catalog.is_some()
                    || shape_set_active_catalog.is_some()
                    || ontology_catalog.is_some()
                    || ontology_active_catalog.is_some()
                    || projection_set_catalog.is_some()
                    || projection_set_active_catalog.is_some()
                    || memory_state.is_some()
                    || resource_catalog.is_some()
                    || policy.is_some()
                    || resource_write.is_some()
                {
                    return Err(self.fence(
                        "ENCRYPTED_COMMIT_STATE_APPLY",
                        "ProjectionSet build carried another schema catalog owner",
                    ));
                }
                apply_management_record_with_admissions(
                    state,
                    *record,
                    ManagementApplyAdmissions {
                        projection_rows: projection.rows,
                        projection_proof: Some(projection.proof),
                        ..ManagementApplyAdmissions::default()
                    },
                )
            }
            (DurableRecord::Management(record), None, None) => {
                if memory_state.is_some()
                    || resource_catalog.is_some()
                    || semantic_document.is_some()
                    || policy.is_some()
                    || resource_write.is_some()
                {
                    return Err(self.fence(
                        "ENCRYPTED_COMMIT_STATE_APPLY",
                        "management commit carried an integration State owner",
                    ));
                }
                apply_management_record_with_admissions(
                    state,
                    *record,
                    ManagementApplyAdmissions {
                        context_catalog,
                        context_prevalidated,
                        shape_set_catalog,
                        shape_set_prevalidated,
                        shape_set_active_catalog,
                        ontology_catalog,
                        ontology_prevalidated,
                        ontology_active_catalog,
                        projection_set_catalog,
                        projection_set_prevalidated,
                        projection_set_active_catalog,
                        ..ManagementApplyAdmissions::default()
                    },
                )
            }
            (DurableRecord::Integration(record), None, Some(projection_rows)) => {
                apply_integration_record_with_admissions(
                    state,
                    *record,
                    IntegrationApplyAdmissions {
                        retention: retention.as_mut().and_then(|admitted| admitted.take()),
                        policy,
                        resource_write,
                        hook,
                        hook_trust,
                        semantic_document,
                        batch_admissions: None,
                        projection_rows: Some(projection_rows),
                        memory_state,
                        resource_catalog,
                        consolidation_prevalidated,
                    },
                )
            }
            (DurableRecord::Integration(record), None, None) => {
                apply_integration_record_with_admissions(
                    state,
                    *record,
                    IntegrationApplyAdmissions {
                        retention: retention.as_mut().and_then(|admitted| admitted.take()),
                        policy,
                        resource_write,
                        hook,
                        hook_trust,
                        semantic_document,
                        memory_state,
                        resource_catalog,
                        consolidation_prevalidated,
                        ..IntegrationApplyAdmissions::default()
                    },
                )
            }
            (record, None, None)
                if semantic_document.is_none()
                    && memory_state.is_none()
                    && resource_catalog.is_none()
                    && context_catalog.is_none()
                    && !context_prevalidated
                    && shape_set_catalog.is_none()
                    && !shape_set_prevalidated
                    && shape_set_active_catalog.is_none()
                    && ontology_catalog.is_none()
                    && !ontology_prevalidated
                    && ontology_active_catalog.is_none()
                    && projection_set_catalog.is_none()
                    && !projection_set_prevalidated
                    && projection_set_active_catalog.is_none()
                    && policy.is_none()
                    && resource_write.is_none() =>
            {
                if let DurableRecord::Knowledge(record) = record {
                    super::persistence::apply_record_with_knowledge_predecessor(
                        state,
                        *record,
                        knowledge_predecessor,
                    )
                } else {
                    apply_durable_record_with_replay_memory(state, record, None)
                }
            }
            _ => Err(Error::Corruption {
                offset: 0,
                reason: "ProjectionSet admission was attached to the wrong durable record".into(),
            }),
        }
        .map_err(|error| {
            self.fence(
                "ENCRYPTED_COMMIT_STATE_APPLY",
                format!("durable encrypted State awaits recovery: {error}"),
            )
        })?;
        if let Some(delta) = retention_delta {
            let pending = delta
                .certify(&state.catalog.retention_catalog, CommitSeq(commit_seq))
                .inspect_err(|_| self.fenced = true)?;
            self.retention_pending = pending;
        }
        #[cfg(feature = "fault-injection")]
        if let Some(target) = hook_commit_fault_target {
            self.hit_hook_commit_fault(target, super::HookCommitFaultPoint::AfterState)?;
        }
        #[cfg(test)]
        if _fault == CommitFault::AfterStateApply {
            return Err(self.fence(
                "ENCRYPTED_COMMIT_DERIVED_STATE_PENDING",
                "injected failure after encrypted State apply and before derived state",
            ));
        }
        #[cfg(feature = "fault-injection")]
        if _fault == CommitFault::IndexReencryption {
            self.hit_index_reencryption_fault(
                super::index_reencryption_faults::IndexReencryptionCommitFaultPoint::AfterStateApply,
                "ENCRYPTED_COMMIT_DERIVED_STATE_PENDING",
            )?;
        }
        Ok(())
    }

    fn prepare_record(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: &DurableRecord,
        validate_operation: impl FnOnce(&IntegrationRecord) -> Result<()>,
    ) -> Result<Admission> {
        self.require_healthy()?;
        let integration = integration_record(record)?;
        validate_index_admin(&integration.tenant_id, &integration.idempotency_key)?;
        let request_digest = integration.request_digest.as_deref().ok_or_else(|| {
            Error::InvalidInput("encrypted index publication requires a request digest".into())
        })?;
        validate_request_digest(request_digest)?;
        if self
            .replay_for_request(
                state,
                &integration.tenant_id,
                &integration.idempotency_key,
                request_digest,
            )?
            .is_some()
        {
            return Err(Error::Conflict(
                "committed encrypted index request must replay before artifact construction".into(),
            ));
        }
        let expected = state
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        if integration.commit_seq != expected
            || wal_owner.head() != state.commit_seq
            || storage.head().map_err(storage_error)?.0 != state.commit_seq
        {
            return Err(Error::Conflict(
                "encrypted index WAL, Storage and State heads are not commit-ready".into(),
            ));
        }
        hook_rules::validate_record_stamp(state, integration)?;
        hook_rules::validate_business_outbox_route(state, integration)?;
        hook_rules::validate_trigger_audit(state, integration)?;
        validate_operation(integration)?;

        self.prepare_durable(wal_owner, storage, state, memory, record)
    }

    fn prepare_durable(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: &DurableRecord,
    ) -> Result<Admission> {
        self.prepare_durable_at_deadline(wal_owner, storage, state, memory, record, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_durable_at_deadline(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: &DurableRecord,
        deadline: Option<Deadline>,
    ) -> Result<Admission> {
        self.require_healthy()?;
        let expected = state
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        if record.commit_seq() != expected
            || wal_owner.head() != state.commit_seq
            || storage.head().map_err(storage_error)?.0 != state.commit_seq
        {
            return Err(Error::Conflict(
                "encrypted WAL, Storage and State heads are not commit-ready".into(),
            ));
        }
        let history = state
            .knowledge
            .reserve_history_admission(history_admission::appended_versions(record)?)?;
        let observation = match record {
            DurableRecord::Knowledge(record) => Some(state.knowledge.observations.prepare(
                state.commit_seq,
                record,
                deadline,
            )?),
            _ => None,
        };
        let evidence = match record {
            DurableRecord::Knowledge(record) => {
                state
                    .knowledge
                    .evidence
                    .prepare(state.commit_seq, record, deadline)?
            }
            _ => None,
        };
        let security = security::DurableAdmission::prepare(state, record)?;
        let semantic_projection = match record {
            DurableRecord::Integration(record) => {
                prepare_projection_rows_delta_admission(state, record)?
            }
            _ => None,
        };
        let semantic_document = match record {
            DurableRecord::Integration(record) => {
                prepare_semantic_document_state_admission(state, record)?
            }
            _ => None,
        };
        let memory_state = match record {
            DurableRecord::Integration(record) => prepare_memory_state_admissions(state, record)?,
            _ => None,
        };
        let resource_catalog = match record {
            DurableRecord::Integration(record) => {
                prepare_resource_catalog_admission(state, record)?
            }
            _ => None,
        };
        let hook = match record {
            DurableRecord::Integration(record) => hook_rules::prepare_change(state, record)?,
            _ => None,
        };
        let hook_trust = match record {
            DurableRecord::Integration(record) => hook_trust::prepare_online(state, record)?,
            _ => None,
        };
        let context_catalog = match record {
            DurableRecord::Management(record) => match &record.operation {
                ManagementOperation::RegisterContext { context } => {
                    Some(state.semantic.prepare_context_catalog_admission(
                        &record.tenant_id,
                        context,
                        record.commit_seq,
                    )?)
                }
                _ => None,
            },
            _ => None,
        };
        let shape_set_active_catalog = match record {
            DurableRecord::Management(record)
                if matches!(
                    record.operation,
                    ManagementOperation::ActivateShapeSet { .. }
                ) =>
            {
                Some(
                    state
                        .semantic
                        .prepare_shape_set_active_catalog_admission(record)?,
                )
            }
            _ => None,
        };
        let ontology_active_catalog = match record {
            DurableRecord::Management(record)
                if matches!(
                    record.operation,
                    ManagementOperation::ActivateOntology { .. }
                ) =>
            {
                Some(
                    state
                        .semantic
                        .prepare_ontology_active_catalog_admission(record)?,
                )
            }
            _ => None,
        };
        let projection_set_active_catalog = match record {
            DurableRecord::Management(record)
                if matches!(
                    record.operation,
                    ManagementOperation::ActivateProjectionSet { .. }
                ) =>
            {
                Some(
                    state
                        .semantic
                        .prepare_projection_set_active_catalog_admission(record)?,
                )
            }
            _ => None,
        };
        let encoded = wal::validate_record_size(record)?;
        validate_record_recovery_memory(record, encoded, wal_owner.recovery_memory_hard_bytes())?;
        let payload_memory = memory.reserve(encoded).map_err(storage_error)?;
        let mut payload = Vec::new();
        payload
            .try_reserve_exact(encoded)
            .map_err(|_| Error::Backpressure {
                code: "MEMORY_ALLOCATION_FAILED".into(),
                message: "encrypted WAL payload allocation failed".into(),
            })?;
        serde_json::to_writer(&mut payload, record)?;
        if payload.len() != encoded {
            return Err(corrupt("encrypted WAL canonical payload length changed"));
        }
        let authority =
            AuthorityRepository::capture_authority(storage, state.commit_seq, state.commit_seq)?;
        let security_history_memory = security.reserve_history_memory(memory)?;
        let mut batch =
            owned_storage_record_batch_until(record, true, authority.as_ref(), memory, deadline)?;
        security.append_history(record, authority.as_ref(), batch.batch_mut()?)?;
        let maximum_retention_payload = if self.retention.is_some() {
            super::authority::retention_verification_payload_bound(batch.batch()?)
        } else {
            0
        };
        let prepared = storage
            .prepare_encrypted_commit(batch.batch()?, None)
            .map_err(storage_error)?;
        if prepared.commit_seq() != CommitSeq(expected) {
            return Err(Error::Conflict(
                "prepared encrypted Storage sequence differs from durable record".into(),
            ));
        }
        let retention_delta = self.prepare_retention_admission(
            storage,
            state,
            record,
            authority,
            memory,
            maximum_retention_payload,
        )?;
        let storage =
            PreparedStorage::from_prepare(prepared, security_history_memory, batch, memory)?;
        Ok(Admission {
            payload,
            _payload_memory: payload_memory,
            storage,
            wal_append: WalAppend::Automatic,
            history,
            observation,
            evidence,
            commit_seq: expected,
            projection: None,
            context_catalog,
            context_prevalidated: false,
            shape_set_catalog: None,
            shape_set_prevalidated: false,
            shape_set_active_catalog,
            ontology_catalog: None,
            ontology_prevalidated: false,
            ontology_active_catalog,
            projection_set_catalog: None,
            projection_set_prevalidated: false,
            projection_set_active_catalog,
            semantic_document,
            semantic_projection,
            memory_state,
            resource_catalog,
            consolidation_prevalidated: false,
            hook,
            hook_trust,
            security,
            retention_delta,
        })
    }

    fn integration_response(
        &mut self,
        state: &State,
        tenant: String,
        idempotency_key: String,
    ) -> Result<ManagedWriteResponse> {
        state
            .resource
            .integration_idempotency
            .get(&(tenant, idempotency_key))
            .cloned()
            .ok_or_else(|| {
                self.fence(
                    "ENCRYPTED_INDEX_RESPONSE_MISSING",
                    "durable encrypted index response is absent after apply",
                )
            })
    }

    pub(in crate::engine) fn require_healthy(&self) -> Result<()> {
        if self.fenced {
            Err(Error::RecoveryRequired {
                code: "ENCRYPTED_COMMIT_FENCED".into(),
                message: "encrypted commit owner requires authenticated reopen".into(),
            })
        } else {
            if let Some(visibility) = &self.retention_switch_visibility {
                visibility.require_idle()?;
            }
            self.require_retention_tail_idle()
        }
    }

    fn fence(&mut self, code: &str, message: impl Into<String>) -> Error {
        self.fenced = true;
        Error::RecoveryRequired {
            code: code.into(),
            message: message.into(),
        }
    }

    pub(in crate::engine) fn is_fenced(&self) -> bool {
        self.fenced
            || self.retention_tail_fenced()
            || self
                .retention_switch_visibility
                .as_ref()
                .is_some_and(|s| s.is_fenced())
    }

    /// Mirror an already-fenced physical owner into the transaction
    /// coordinator without replacing the owner's original diagnostic.
    pub(in crate::engine) fn fence_after_maintenance_failure(&mut self) {
        self.fenced = true;
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_with_fault(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        memory: &SharedMemoryBudget,
        publication: PreparedEncryptedArtifactPublication<'_>,
        record: DurableRecord,
        after_wal: bool,
    ) -> Result<ManagedWriteResponse> {
        self.commit_inner(
            wal_owner,
            storage,
            state,
            memory,
            publication,
            record,
            if after_wal {
                CommitFault::AfterWalAppend
            } else {
                CommitFault::AfterArtifactHandoff
            },
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_transition_with_fault(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        artifact_store: &EncryptedLocalArtifactStore,
        index_memory: &IndexMemoryRuntime,
        active: &mut EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        learned_sparse_runtime: Option<&crate::engine::learned_sparse::LearnedSparseRuntime>,
        record: DurableRecord,
        after_state: bool,
    ) -> Result<ManagedWriteResponse> {
        self.commit_transition_inner(
            wal_owner,
            storage,
            state,
            artifact_store,
            index_memory,
            active,
            memory,
            learned_sparse_runtime,
            record,
            if after_state {
                CommitFault::AfterStateApply
            } else {
                CommitFault::AfterWalAppend
            },
        )
    }
}

fn validate_management_envelope(record: &ManagementRecord) -> Result<()> {
    if !record.supported_format_pair() {
        return Err(Error::InvalidInput(
            "encrypted management format version is unsupported".into(),
        ));
    }
    match &record.operation {
        ManagementOperation::ClaimTransition {
            claim_id, reason, ..
        } => {
            if record.tenant_id.trim().is_empty()
                || record.idempotency_key.is_empty()
                || record.idempotency_key.len() > 512
                || claim_id.is_empty()
                || reason.trim().is_empty()
                || record.audit.id.is_empty()
                || record.audit.tenant_id != record.tenant_id
                || record.audit.commit_seq != record.commit_seq
                || record.audit.timestamp != record.committed_at
                || record.audit.action != "claim.transition"
                || record.audit.subject.trim().is_empty()
                || record.audit.object_ids.as_slice() != std::slice::from_ref(claim_id)
                || record.outbox.id.is_empty()
                || record.outbox.tenant_id != record.tenant_id
                || record.outbox.commit_seq != record.commit_seq
                || record.outbox.created_at != record.committed_at
                || record.outbox.event_type != "claim.transitioned"
                || record.outbox.aggregate_id.as_str() != claim_id
            {
                return Err(Error::InvalidInput(
                    "encrypted claim transition envelope is inconsistent".into(),
                ));
            }
            Ok(())
        }
        ManagementOperation::ClaimBatchTransition { .. } => {
            claim_batch_transition::validate_durable_envelope(record)
        }
        ManagementOperation::ApplyContradiction { .. } => {
            contradiction::validate_durable_envelope(record)
        }
        ManagementOperation::ExpireObservationBatch { .. } => {
            observation_quarantine::validate_batch_envelope(record)
        }
        _ => Err(Error::InvalidInput(
            "encrypted management transaction operation is not enabled".into(),
        )),
    }
}

fn integration_record(record: &DurableRecord) -> Result<&IntegrationRecord> {
    let DurableRecord::Integration(record) = record else {
        return Err(Error::InvalidInput(
            "encrypted index transaction requires an integration record".into(),
        ));
    };
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "encrypted index integration version {}",
            record.format_version
        )));
    }
    Ok(record)
}

fn transition_payload(
    state: &State,
    integration: &IntegrationRecord,
) -> Result<(crate::model::IndexActivation, LifecycleState)> {
    let (activation, lifecycle) = match &integration.operation {
        IntegrationOperation::ActivateIndexGeneration { activation } => {
            (activation, LifecycleState::Ready)
        }
        IntegrationOperation::RollbackIndexGeneration { activation } => {
            if activation.previous.is_none() {
                return Err(Error::InvalidInput(
                    "encrypted index rollback requires the previous active generation".into(),
                ));
            }
            (activation, LifecycleState::Retired)
        }
        _ => {
            return Err(Error::InvalidInput(
                "encrypted index transition requires activate or rollback".into(),
            ));
        }
    };
    if activation.commit_seq != CommitSeq(integration.commit_seq)
        || activation.current.0 == 0
        || activation.previous == Some(activation.current)
    {
        return Err(Error::InvalidInput(
            "encrypted index transition payload is inconsistent".into(),
        ));
    }
    let durable_active = state
        .catalog
        .index_catalog
        .visit_active_generation(&activation.index_id, |record| {
            Ok::<_, Error>(record.descriptor.generation)
        })
        .map_err(index_error)?
        .transpose()?;
    if durable_active != activation.previous {
        return Err(Error::Conflict(
            "encrypted index transition expected active generation changed".into(),
        ));
    }
    state
        .catalog
        .index_catalog
        .visit_generation(&activation.index_id, activation.current, |target| {
            if target.state != lifecycle {
                return Err(Error::Conflict(
                    "encrypted index transition target lifecycle changed".into(),
                ));
            }
            validate_index_generation(target)
        })
        .map_err(index_error)?
        .ok_or_else(|| {
            Error::Conflict("encrypted index transition target lifecycle changed".into())
        })??;
    Ok((activation.clone(), lifecycle))
}

fn reclamation_payload<'a>(
    state: &State,
    integration: &'a IntegrationRecord,
) -> Result<&'a Reclamation> {
    let IntegrationOperation::ReclaimIndexGenerations { reclamation } = &integration.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted index reclamation requires a reclamation record".into(),
        ));
    };
    if reclamation.commit_seq != CommitSeq(integration.commit_seq) {
        return Err(Error::InvalidInput(
            "encrypted index reclamation commit sequence is inconsistent".into(),
        ));
    }
    state
        .catalog
        .index_catalog
        .validate_reclamation(reclamation)
        .map_err(index_error)?;
    Ok(reclamation)
}

fn artifact_rebinding_payload(
    integration: &IntegrationRecord,
) -> Result<&IndexGenerationArtifactRebinding> {
    let IntegrationOperation::RebindIndexGenerationArtifact { rebinding } = &integration.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted artifact rebinding requires a rebinding record".into(),
        ));
    };
    if integration.format_version != 5 || rebinding.commit_seq != CommitSeq(integration.commit_seq)
    {
        return Err(Error::InvalidInput(
            "encrypted artifact rebinding durable envelope is inconsistent".into(),
        ));
    }
    Ok(rebinding)
}

fn validate_reencryption_receipt(
    receipt: &cognivium_index_artifact_local::EncryptedArtifactReencryptionCandidateReceipt,
    rebinding: &IndexGenerationArtifactRebinding,
) -> Result<()> {
    let expected = EncryptedArtifactPhysicalBinding::new(
        rebinding.expected_encryption.format_version,
        rebinding
            .expected_encryption
            .encrypted_manifest_digest
            .clone(),
    )
    .map_err(index_error)?;
    let replacement = EncryptedArtifactPhysicalBinding::new(
        rebinding.replacement_encryption.format_version,
        rebinding
            .replacement_encryption
            .encrypted_manifest_digest
            .clone(),
    )
    .map_err(index_error)?;
    if receipt.source_binding() != &expected
        || receipt.replacement_binding() != &replacement
        || receipt.logical_manifest_digest() != &rebinding.logical_manifest_digest
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted reencryption receipt differs from durable rebinding".into(),
        });
    }
    Ok(())
}

fn validate_request_digest(digest: &str) -> Result<()> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::InvalidInput(
            "encrypted index request digest must be 64 lowercase hexadecimal characters".into(),
        ));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "fault-injection")]
    #[test]
    fn encrypted_hooked_resource_adapter_uses_its_controller_and_fence_boundary() {
        use cognivium_testkit::fault::FaultAction;

        let before = super::super::HookedResourceCommitFaultController::default();
        before
            .arm(
                super::super::HookCommitFaultPoint::BeforeWal,
                1,
                FaultAction::Error,
            )
            .unwrap();
        let mut coordinator = EncryptedCommitCoordinator::default().with_hook_commit_faults(
            None,
            None,
            Some(before.clone()),
        );
        assert!(matches!(
            coordinator.hit_hook_commit_fault(
                super::super::hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite,
                super::super::HookCommitFaultPoint::BeforeWal,
            ),
            Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_HOOKED_RESOURCE_COMMIT_FAULT"
        ));
        assert!(before.was_triggered());
        assert!(!coordinator.is_fenced());

        let after = super::super::HookedResourceCommitFaultController::default();
        after
            .arm(
                super::super::HookCommitFaultPoint::AfterWal,
                1,
                FaultAction::Error,
            )
            .unwrap();
        let mut coordinator = EncryptedCommitCoordinator::default().with_hook_commit_faults(
            None,
            None,
            Some(after.clone()),
        );
        assert!(matches!(
            coordinator.hit_hook_commit_fault(
                super::super::hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite,
                super::super::HookCommitFaultPoint::AfterWal,
            ),
            Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_HOOKED_RESOURCE_COMMIT_FAULT"
        ));
        assert!(after.was_triggered());
        assert!(coordinator.is_fenced());
    }

    #[test]
    fn generic_management_rejects_specialized_semantic_operations() {
        let request = crate::model::ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let record = semantic::shape_set_activation_record(
            "tenant-a",
            "service-contract",
            "shape-activate",
            &request,
            1,
            1,
            None,
        );
        assert!(matches!(
            validate_management_envelope(&record),
            Err(Error::InvalidInput(_))
        ));

        let ontology_activation = crate::model::OntologyActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let record = semantic::ontology_activation_record(
            "tenant-a",
            "people",
            "ontology-activate",
            &ontology_activation,
            1,
            1,
            None,
        );
        assert!(matches!(
            validate_management_envelope(&record),
            Err(Error::InvalidInput(_))
        ));

        let ontology = crate::model::OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:Employee", "object": "urn:Person"}
            ]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = cognivium_common::Deadline::after(std::time::Duration::from_secs(2));
        let (record, _admission) = semantic::prepare_ontology_registration(
            "tenant-a",
            "ontology-register",
            &ontology,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record("tenant-a", "ontology-register", &ontology, 1, 1, 1, None)
        .unwrap();
        assert!(matches!(
            validate_management_envelope(&record),
            Err(Error::InvalidInput(_))
        ));

        let projection = crate::model::ProjectionSetRegistrationRequest {
            projection_set_id: "people-view".into(),
            document: serde_json::json!({"rules": [{
                "rule_id": "person-v1",
                "target_kind": "entity",
                "fields": [{
                    "source": "@id",
                    "target": "id",
                    "datatype": "iri",
                    "cardinality": "one"
                }]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let (record, _admission) = semantic::prepare_projection_set_registration(
            "tenant-a",
            "projection-register",
            &projection,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record(
            "tenant-a",
            "projection-register",
            &projection,
            1,
            1,
            1,
            None,
        )
        .unwrap();
        assert!(matches!(
            validate_management_envelope(&record),
            Err(Error::InvalidInput(_))
        ));

        let projection_activation = crate::model::ProjectionSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let record = semantic::projection_set_activation_record(
            "tenant-a",
            "people-view",
            "projection-activate",
            &projection_activation,
            1,
            1,
            None,
        );
        assert!(matches!(
            validate_management_envelope(&record),
            Err(Error::InvalidInput(_))
        ));
    }
}
