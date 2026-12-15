//! Single ownership and concurrency boundary for the encrypted database
//! runtime. The broad public `Database` selection intentionally remains
//! outside this module while `EncryptedDatabase` exposes proven slices.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cognivium_backup_local::BackupManifest;
use cognivium_common::{
    Deadline, MemoryReservation, ResourceBudget, Retained, SharedMemoryBudget, SharedResourceBudget,
};
use cognivium_index_api::MutableIndex;
use cognivium_index_catalog::{Activation, LifecycleState};
use cognivium_resource_api::ManagedWriteResponse;
use cognivium_types::{CommitSeq, Generation, IndexId};

#[cfg(test)]
pub(in crate::engine) use retention_control::test_support::with_durable as test_retention_registration_durable;

use super::{EncryptedIndexRuntimeResources, EncryptedReplayResources, EncryptedReplayedBootstrap};
use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use crate::engine::encrypted_replication::{
    EncryptedReplicationMemoryDomains, EncryptedReplicationRuntime,
};
use crate::engine::indexes::{
    GovernedMemorySeedAttempt, authority_external_source::AuthorityExternalDeltaSource,
    encrypted_active::EncryptedActiveIndexSet, index_error, index_request_digest,
    plan_governed_memory_seed, semantic_error, validate_index_admin,
};
use crate::engine::{
    Error, MemoryFeedbackPrincipal, Result, encrypted_memory, hook_rules, knowledge,
    memory_authority, memory_feedback, next_sequence, now_millis, retention_runtime, storage_error,
};
use crate::model::{
    AuditEvent, ContextRegistrationRequest, ContradictionPage, ContradictionPageRequest,
    ContradictionRelation, DeleteRequest, DurableRecord, EncryptedMemoryFeedbackRecord,
    EncryptedMemoryFeedbackSearchResponse, EncryptedMemoryList, EncryptedMemorySearchResponse,
    EvidenceBundle, IndexActivationRequest, IndexBuildRequest, IndexRollbackRequest,
    IngestResponse, IntegrationOperation, IntegrationRecord, ManagementResponse,
    MemoryFeedbackSearchRequest, MemoryFeedbackWriteRequest, MemorySearchRequest,
    MemoryWriteRequest, ObservationInput, OntologyActivationRequest, OntologyRegistrationRequest,
    OutboxEvent, ProjectionSetActivationRequest, ProjectionSetBuildRequest,
    ProjectionSetRegistrationRequest, RetrievalRequest, SemanticDocumentWriteRequest,
    ShapeSetActivationRequest, ShapeSetRegistrationRequest,
};

#[cfg(test)]
mod artifact_snapshot_probe;
mod background_maintenance;
mod business_commit;
#[cfg(test)]
mod business_owner_probe;
mod claim_batch_transition;
mod claim_transition;
mod contradiction;
mod governance_commit;
mod history_checkpoint;
#[cfg(test)]
mod hook_trust;
mod observation_expiry;
mod policy;
mod schema_read;
#[cfg(test)]
mod security;
mod security_commit;
mod semantic_commit;
mod semantic_write;
mod storage_maintenance;
mod storage_pressure;
#[cfg(test)]
pub(in crate::engine) use history_checkpoint::EncryptedCheckpointExecutionResult;
pub(in crate::engine) use history_checkpoint::{
    EncryptedCheckpointExecutionResources, EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementState,
};
#[cfg(test)]
mod evidence_state_probe;
mod index_build_online;
mod index_commit;
mod index_reencryption;
mod index_reencryption_scheduler;
mod index_transition;
mod key_dependency_audit;
mod knowledge_promotion;
mod knowledge_write;
mod maintenance_admission;
mod memory_consolidation_runtime;
use maintenance_admission::{MaintenanceAdmission, MaintenanceGuard};
mod memory_feedback_adjudication_runtime;
mod memory_ttl_runtime;
mod memory_write;
mod provenance_runtime;
mod reclamation;
mod reclamation_metrics;
mod replication_export;
mod resource_write;
#[cfg(unix)]
mod retention_build;
#[cfg(unix)]
pub(in crate::engine) use retention_build::{
    BuildFault as EncryptedRetentionBuildFault, BuildRequest as EncryptedRetentionBuildRequest,
};
#[cfg(unix)]
mod retention_catch_up;
#[cfg(unix)]
mod retention_control;
#[cfg(unix)]
pub(in crate::engine) use retention_catch_up::CaughtUp as EncryptedRetentionCandidate;
#[cfg(unix)]
mod retention_publication;
#[cfg(unix)]
mod root_retention;
#[cfg(unix)]
mod root_upgrade;
mod security_anchor;
mod wal_commit;

use crate::engine::artifact_purge::Coordinator as ArtifactPurgeCoordinator;
use index_reencryption_scheduler::Coordinator as IndexReencryptionCoordinator;
use memory_ttl_runtime::{EncryptedMemoryTtlMetrics, EncryptedMemoryTtlMetricsSnapshot};
use reclamation_metrics::{EncryptedReclamationMetrics, EncryptedReclamationMetricsSnapshot};

pub(in crate::engine) struct EncryptedRuntimeMetricsSnapshot {
    pub(in crate::engine) ready: bool,
    pub(in crate::engine) wal_head: u64,
    pub(in crate::engine) storage_head: u64,
    pub(in crate::engine) state_head: u64,
    pub(in crate::engine) active_index_generations: usize,
    pub(in crate::engine) storage: cognivium_storage_local::EncryptedStorageOperationalSnapshot,
    pub(in crate::engine) transaction_memory: cognivium_common::MemoryUsage,
    pub(in crate::engine) consolidation_memory:
        crate::engine::memory_consolidation_memory::MemoryConsolidationMemorySnapshot,
    pub(in crate::engine) index_provider: cognivium_index_runtime::IndexMemoryRuntimeSnapshot,
    pub(in crate::engine) artifact_load: cognivium_index_artifact_local::ArtifactLoadMemorySnapshot,
    pub(in crate::engine) artifact_capacity:
        cognivium_index_artifact_local::ArtifactCapacitySnapshot,
    pub(in crate::engine) artifact_range_read:
        cognivium_index_artifact_local::ArtifactRangeReadSnapshot,
    pub(in crate::engine) reclamation: EncryptedReclamationMetricsSnapshot,
    pub(in crate::engine) memory_ttl: EncryptedMemoryTtlMetricsSnapshot,
}

/// Shareable private runtime. `inner` is the online transaction boundary;
/// `index_build` serializes generation allocation without blocking commits.
pub(in crate::engine) struct EncryptedDatabaseRuntime {
    // Drop maintenance handles and retained cursors before the physical
    // owners and root lock in `inner`.
    background_maintenance: MaintenanceAdmission,
    storage_maintenance: Arc<cognivium_storage_local::LocalStorage>,
    index_reencryption: Mutex<IndexReencryptionCoordinator>,
    artifact_purge: Mutex<ArtifactPurgeCoordinator>,
    index_build: Mutex<()>,
    // One non-waiting slot, borrowed independently of Engine and physical WAL.
    retention_operations: retention_runtime::RetentionOperationAdmission,
    // Fixed original handles allow explicit preparation before the first Active.
    retention_open: Retained<RetentionOpenServices>,
    #[cfg(test)]
    retention_durable_probe: retention_control::test_support::DurableSlot,
    index_reclamation: Mutex<()>,
    reclamation_metrics: EncryptedReclamationMetrics,
    memory_ttl_metrics: EncryptedMemoryTtlMetrics,
    encrypted_replication: EncryptedReplicationRuntime,
    inner: Mutex<Inner>,
    #[cfg(test)]
    retrieve_diagnostics: std::sync::atomic::AtomicBool,
    // The same domain and counters survive releasing the transaction guard.
    consolidation_memory: crate::engine::memory_consolidation_memory::MemoryConsolidationMemory,
}

struct RetentionOpenServices {
    memory: SharedMemoryBudget,
    codecs: cognivium_page_codec::PageCodecRuntime,
}

struct Inner {
    // Drop active handles and their artifact pins before physical owners and
    // the root lock held by `replayed`.
    _retention: Option<Arc<retention_runtime::ActiveRetentionRuntime>>,
    active: EncryptedActiveIndexSet,
    coordinator: EncryptedCommitCoordinator,
    index_memory: cognivium_index_runtime::IndexMemoryRuntime,
    transaction_memory: SharedMemoryBudget,
    replayed: EncryptedReplayedBootstrap,
}

impl EncryptedReplayedBootstrap {
    /// Completes the all-or-nothing replay handoff. Storage remains
    /// recovery-pending unless every active generation was opened and the
    /// three durable heads still agree.
    pub(in crate::engine) fn into_database_runtime(
        mut self,
        resources: EncryptedIndexRuntimeResources<'_>,
        transaction_memory: SharedMemoryBudget,
    ) -> Result<EncryptedDatabaseRuntime> {
        let background_maintenance = MaintenanceAdmission::new(&self.backup_catalog_memory)?;
        let index_memory = resources.index_memory.clone();
        let retention_open = Retained::new(
            resources.metadata_memory,
            std::mem::size_of::<RetentionOpenServices>(),
            || RetentionOpenServices {
                memory: resources.metadata_memory.clone(),
                codecs: resources.paged_fulltext.page_codecs.clone(),
            },
        )
        .map_err(retention_runtime::runtime_error)?;
        let retention_switch_visibility =
            crate::engine::encrypted_index_commit::RetentionSwitchVisibility::new_shared(
                resources.metadata_memory,
            )?;
        let active = self.open_active_indexes(resources)?;
        let head = self.state.commit_seq;
        if self.wal.head() != head || self.storage.head().map_err(storage_error)? != CommitSeq(head)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted index runtime handoff heads differ".into(),
            });
        }
        let retention = super::retention_artifacts::restore(
            &self.state,
            self.config.retention_runtime,
            retention_open.memory.clone(),
            retention_open.codecs.clone(),
            &self.artifact_store,
            &self.storage,
        )?;
        self.state.knowledge.activate_live_history()?;
        if !self.storage_replay_ready {
            self.storage
                .finish_encrypted_writable_replay_verified(CommitSeq(head))
                .map_err(storage_error)?;
            self.storage_replay_ready = true;
        }
        let consolidation_memory =
            crate::engine::memory_consolidation_memory::MemoryConsolidationMemory::new(
                transaction_memory
                    .child(self.config.resources.memory_consolidation_memory_hard_bytes),
            );
        let storage_maintenance = self.storage.clone();
        let retention = retention
            .map(retention_runtime::ActiveRetentionRuntime::into_shared)
            .transpose()?;
        let coordinator = EncryptedCommitCoordinator::default()
            .with_retention(
                retention.clone(),
                self.storage.clone(),
                transaction_memory.clone(),
            )
            .with_retention_switch_visibility(retention_switch_visibility);
        #[cfg(feature = "fault-injection")]
        let coordinator = coordinator
            .with_index_reencryption_faults(
                self.config
                    .index_reencryption_faults
                    .as_ref()
                    .map(|faults| faults.commit()),
            )
            .with_hook_commit_faults(
                self.config.hook_trust_commit_faults.clone(),
                self.config.hook_rule_commit_faults.clone(),
                self.config.hooked_resource_commit_faults.clone(),
            );
        let encrypted_replication = EncryptedReplicationRuntime::open(
            &self.config,
            &self.backup_root,
            self.backup_provider.clone(),
            self.backup_governor.clone(),
            EncryptedReplicationMemoryDomains::new(
                self.encrypted_replication_control_memory.clone(),
                self.encrypted_replication_export_memory.clone(),
                self.encrypted_replication_backup_memory.clone(),
            ),
            head,
        )?;
        Ok(EncryptedDatabaseRuntime {
            background_maintenance,
            storage_maintenance,
            index_reencryption: Mutex::new(IndexReencryptionCoordinator::default()),
            artifact_purge: Mutex::new(ArtifactPurgeCoordinator::default()),
            index_build: Mutex::new(()),
            retention_operations: Default::default(),
            retention_open,
            #[cfg(test)]
            retention_durable_probe: Arc::new(Mutex::new(None)),
            index_reclamation: Mutex::new(()),
            reclamation_metrics: EncryptedReclamationMetrics::default(),
            memory_ttl_metrics: EncryptedMemoryTtlMetrics::default(),
            encrypted_replication,
            inner: Mutex::new(Inner {
                _retention: retention,
                active,
                coordinator,
                index_memory,
                transaction_memory,
                replayed: self,
            }),
            consolidation_memory,
            #[cfg(test)]
            retrieve_diagnostics: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_retention_switch_visibility<T>(
        &self,
        phase: u8,
        operation: impl FnOnce() -> T,
    ) -> Result<T> {
        let mut owner = {
            let inner = self.root_upgrade_guard()?;
            require_commit_owners(&inner)?;
            common_ready_head_locked(&inner)?;
            inner.coordinator.begin_retention_switch_visibility()?
        };
        if phase >= 1 {
            owner.mark_writing()?;
        }
        if phase == 2 {
            owner.mark_durable()?;
        }
        let value = operation();
        drop(owner);
        Ok(value)
    }

    #[cfg(test)]
    pub(in crate::engine) fn remove_retention_commit_owner_for_test(&self) -> Result<()> {
        self.lock()?.coordinator.clear_retention_for_test();
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_retention_window_for_test(&self) -> (bool, bool) {
        match self.inner.try_lock() {
            Ok(inner) => (true, inner.replayed.wal.access().is_ok()),
            Err(_) => (false, false),
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn fence_active_retention_for_test(&self) -> Result<()> {
        self.lock()?
            ._retention
            .as_ref()
            .expect("actual Active owner")
            .fence(&Error::Conflict(
                "actual external fence during encrypted authority verification".into(),
            ))
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_retention_owner_for_test(
        &self,
    ) -> Result<Arc<retention_runtime::ActiveRetentionRuntime>> {
        Ok(self
            .lock()?
            ._retention
            .as_ref()
            .expect("actual Active owner")
            .clone())
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_retention_memory_for_test(&self) -> Result<SharedMemoryBudget> {
        Ok(self
            .lock()?
            ._retention
            .as_ref()
            .expect("actual Active owner")
            .factory_registry()
            .memory()
            .clone())
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_retention_due_for_test(
        &self,
        tenant: &str,
        until: i64,
    ) -> Result<Vec<String>> {
        let provider = {
            let inner = self.lock()?;
            let head = common_ready_head_locked(&inner)?;
            inner
                ._retention
                .as_ref()
                .expect("actual Active owner")
                .active_provider_at(CommitSeq(head))?
        };
        let rows = provider
            .due_artifacts(
                &cognivium_types::TenantId::parse(tenant)
                    .map_err(retention_runtime::runtime_error)?,
                until,
                None,
                10,
                &mut ResourceBudget::new(
                    100,
                    64 * 1024 * 1024,
                    Deadline::after(Duration::from_secs(30)),
                ),
            )
            .map_err(retention_runtime::runtime_error)?;
        Ok(rows
            .into_iter()
            .map(|row| row.artifact_id.as_str().to_owned())
            .collect())
    }

    #[cfg(test)]
    pub(in crate::engine) fn retention_status_for_test(
        &self,
    ) -> Result<Option<retention_runtime::RetentionRuntimeSnapshot>> {
        self.lock()?
            ._retention
            .as_ref()
            .map(|runtime| runtime.snapshot())
            .transpose()
    }

    /// Copy-only process-lifetime counters for the public metrics adapter.
    /// The snapshot does not acquire the runtime transaction mutex.
    pub(in crate::engine) fn reclamation_metrics(&self) -> EncryptedReclamationMetricsSnapshot {
        self.reclamation_metrics.snapshot()
    }

    /// Captures the durable health tuple under the transaction mutex and
    /// copies only bounded or atomic operational telemetry. A fenced runtime
    /// remains observable as not ready instead of failing its metrics call.
    pub(in crate::engine) fn metrics_snapshot(&self) -> Result<EncryptedRuntimeMetricsSnapshot> {
        let inner = self.lock()?;
        let storage = inner
            .replayed
            .storage
            .encrypted_operational_snapshot()
            .map_err(storage_error)?;
        let wal_head = inner.replayed.wal.head();
        let storage_head = storage.logical_head.0;
        let state_head = inner.replayed.state.commit_seq;
        let ready = common_ready_head_locked(&inner).is_ok()
            && !inner.replayed.wal.is_fenced()
            && !storage.publication.recovery_required
            && wal_head == storage_head
            && wal_head == state_head;
        Ok(EncryptedRuntimeMetricsSnapshot {
            ready,
            wal_head,
            storage_head,
            state_head,
            active_index_generations: inner.active.len(),
            storage,
            transaction_memory: inner.transaction_memory.usage(),
            consolidation_memory: self.consolidation_memory.snapshot(),
            index_provider: inner.index_memory.snapshot(),
            artifact_load: inner.replayed.artifact_store.load_memory_snapshot(),
            artifact_capacity: inner.replayed.artifact_store.capacity_snapshot(),
            artifact_range_read: inner.replayed.artifact_store.range_read_snapshot(),
            reclamation: self.reclamation_metrics(),
            memory_ttl: self.memory_ttl_metrics.snapshot(),
        })
    }

    pub(in crate::engine) fn build_index_generation(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<ManagedWriteResponse> {
        self.build_index_generation_compatibility(tenant, idempotency_key, request)
    }

    pub(in crate::engine) fn activate_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexActivationRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let request_digest = index_request_digest(b"activate", index_id, request)?;
        self.transition_index_generation(
            tenant,
            index_id,
            idempotency_key,
            request_digest,
            index_transition::TransitionRequest::Activate(request),
        )
    }

    pub(in crate::engine) fn rollback_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexRollbackRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let request_digest = index_request_digest(b"rollback", index_id, request)?;
        self.transition_index_generation(
            tenant,
            index_id,
            idempotency_key,
            request_digest,
            index_transition::TransitionRequest::Rollback(request),
        )
    }

    /// Returns an independent query lease; no runtime lock is held while the
    /// provider executes the query.
    pub(in crate::engine) fn index_lease(&self, index_id: &str) -> Result<Arc<dyn MutableIndex>> {
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        self.lock()?
            .active
            .get(&index_id)
            .cloned()
            .ok_or_else(|| Error::Conflict("index has no active encrypted generation".into()))
    }

    /// Captures one authenticated authority/index snapshot under the runtime
    /// mutex, then performs all physical reads and ranking after releasing it.
    pub(in crate::engine) fn retrieve(
        &self,
        tenant: &str,
        request: &RetrievalRequest,
        query_memory: &SharedMemoryBudget,
        maximum_text_bytes: usize,
        maximum_embedding_dimensions: usize,
    ) -> Result<EvidenceBundle> {
        crate::retrieval::validate_request(
            tenant,
            request,
            maximum_text_bytes,
            maximum_embedding_dimensions,
        )?;
        let started = Instant::now();
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        #[cfg(test)]
        let probe = self
            .retrieve_diagnostics
            .load(std::sync::atomic::Ordering::Acquire);
        #[cfg(test)]
        if probe {
            eprintln!(
                "online_query_probe stage=before_engine_lock elapsed_us={} deadline_ms={}",
                started.elapsed().as_micros(),
                request.deadline_ms
            );
        }

        let (head, requested, authority, text, vector, graph, decision_epoch) = {
            let inner = self.lock()?;
            #[cfg(test)]
            if probe {
                eprintln!(
                    "online_query_probe stage=engine_lock_acquired elapsed_us={}",
                    started.elapsed().as_micros()
                );
            }

            let head = common_ready_head_locked(&inner)?;
            let requested = request.snapshot_seq.unwrap_or(head);
            if requested > head {
                return Err(Error::InvalidInput(
                    "snapshot is newer than durable head".into(),
                ));
            }
            if inner
                .replayed
                .state
                .object_policies
                .anchor_authority(tenant)?
                .is_some()
            {
                return Err(Error::Forbidden);
            }
            let authority = crate::engine::authority::AuthorityRepository::capture_authority(
                inner.replayed.storage.as_ref(),
                head,
                requested,
            )?;
            let lease = |logical_id: &str| -> Result<Option<Arc<dyn MutableIndex>>> {
                let id = IndexId::parse(logical_id).map_err(index_error)?;
                Ok(inner.active.get(&id).cloned())
            };
            (
                head,
                requested,
                authority,
                lease("claim-fulltext")?,
                lease("claim-vector")?,
                lease("claim-graph")?,
                inner
                    .replayed
                    .state
                    .object_policies
                    .decision_epoch(tenant)?,
            )
        };
        #[cfg(test)]
        if probe {
            eprintln!(
                "online_query_probe stage=authority_captured elapsed_us={}",
                started.elapsed().as_micros()
            );
        }
        let mut index_work = crate::retrieval::IndexWorkBudget::new(request.max_index_work);
        let result = crate::engine::retrieval_authority::RetrievalAuthority {
            head,
            requested,
            authority: authority.as_ref(),
            indexes: crate::retrieval::RetrievalIndexes {
                text: text
                    .as_deref()
                    .map(|index| index as &dyn cognivium_index_api::Index),
                vector: vector
                    .as_deref()
                    .map(|index| index as &dyn cognivium_index_api::Index),
                graph: graph
                    .as_deref()
                    .map(|index| index as &dyn cognivium_index_api::Index),
            },
            sparse: None,
            memory: query_memory,
            deadline,
            started,
            diagnostics: {
                #[cfg(test)]
                {
                    probe
                }
                #[cfg(not(test))]
                {
                    false
                }
            },
        }
        .retrieve(tenant, request, &mut index_work)?;
        if self
            .lock()?
            .replayed
            .state
            .object_policies
            .decision_epoch(tenant)?
            != decision_epoch
        {
            return Err(Error::Forbidden);
        }
        Ok(result)
    }

    pub(in crate::engine) fn contradiction_relation(
        &self,
        tenant: &str,
        relation_id: &str,
        requested: Option<u64>,
    ) -> Result<ContradictionRelation> {
        crate::engine::contradiction::validate_lookup_identity(tenant, relation_id)?;
        let snapshot = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            crate::engine::contradiction::capture_contradiction_snapshot(
                &inner.replayed.storage,
                &inner.replayed.state,
                tenant,
                requested,
            )?
        };
        crate::engine::contradiction::read_contradiction_relation(snapshot, tenant, relation_id)
    }

    pub(in crate::engine) fn contradictions_for_claim(
        &self,
        tenant: &str,
        request: &ContradictionPageRequest,
    ) -> Result<ContradictionPage> {
        let started = Instant::now();
        let (plan, snapshot) = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            let plan = crate::engine::contradiction::prepare_contradiction_page(
                &inner.replayed.config.storage,
                &inner.transaction_memory,
                tenant,
                request,
                started,
            )?;
            let snapshot = crate::engine::contradiction::capture_contradiction_snapshot(
                &inner.replayed.storage,
                &inner.replayed.state,
                tenant,
                request.snapshot_seq,
            )?;
            (plan, snapshot)
        };
        plan.scan(snapshot)
    }

    pub(in crate::engine) fn heads(&self) -> Result<(u64, u64, u64)> {
        let inner = self.lock()?;
        Ok((
            inner.replayed.wal.head(),
            inner.replayed.storage.head().map_err(storage_error)?.0,
            inner.replayed.state.commit_seq,
        ))
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_integration_record(
        &self,
        sequence: u64,
    ) -> Result<IntegrationRecord> {
        let inner = self.lock()?;
        let head = inner.replayed.state.commit_seq;
        // Durable WAL records are immutable point objects. Capture the
        // current authenticated authority view, then independently bound the
        // requested historical record sequence, matching the plaintext test
        // helper and the production point-read contract.
        let snapshot = crate::engine::authority::AuthorityRepository::capture_authority(
            inner.replayed.storage.as_ref(),
            head,
            head,
        )?;
        let mut record = None;
        snapshot.visit_durable_record_bytes(
            CommitSeq(sequence),
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
            &mut |bytes| {
                if record.is_some() {
                    return Err(crate::engine::corrupt_message(
                        "duplicate encrypted integration test record",
                    ));
                }
                let durable: DurableRecord = serde_json::from_slice(bytes)?;
                let DurableRecord::Integration(value) = durable else {
                    return Err(crate::engine::corrupt_message(
                        "encrypted test record is not an integration record",
                    ));
                };
                record = Some(*value);
                Ok(())
            },
        )?;
        record.ok_or_else(|| {
            crate::engine::corrupt_message("encrypted integration test record is missing")
        })
    }

    #[cfg(test)]
    pub(in crate::engine) fn install_test_active_index(
        &self,
        handle: Arc<dyn MutableIndex>,
    ) -> Result<()> {
        let mut inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        if handle.watermark().delta_seq != CommitSeq(head) {
            return Err(Error::InvalidInput(
                "test active index watermark differs from the runtime head".into(),
            ));
        }
        inner.active.install_test_handle(handle)
    }

    pub(in crate::engine) fn memory_feedback(
        &self,
        tenant: &str,
        id: &str,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryFeedbackRecord> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_feedback::governed_memory_feedback(&inner.replayed.state, tenant, id, query_memory)
    }

    pub(in crate::engine) fn search_memory_feedback(
        &self,
        tenant: &str,
        request: &MemoryFeedbackSearchRequest,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryFeedbackSearchResponse> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_feedback::governed_search_memory_feedback(
            &inner.replayed.state,
            tenant,
            request,
            query_memory,
        )
    }

    pub(in crate::engine) fn memories(
        &self,
        tenant: &str,
        agent_id: Option<&str>,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryList> {
        let effective_at = now_millis();
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_authority::list(
            &inner.replayed.state,
            tenant,
            agent_id,
            effective_at,
            query_memory,
        )
    }

    pub(in crate::engine) fn search_memories(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemorySearchResponse> {
        request
            .validate()
            .map_err(crate::engine::persistence::resource_error)?;
        let effective_at = request.effective_at.unwrap_or_else(now_millis);
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let (requested, authority, fulltext, temporal) = {
            let inner = self.lock()?;
            let head = common_ready_head_locked(&inner)?;
            let requested = request.snapshot_seq.unwrap_or(head);
            if requested > head {
                return Err(Error::InvalidInput(
                    "memory snapshot exceeds the durable head".into(),
                ));
            }
            if requested != head {
                (requested, None, None, None)
            } else {
                let authority = crate::engine::authority::AuthorityRepository::capture_authority(
                    inner.replayed.storage.as_ref(),
                    head,
                    requested,
                )?;
                let lease = |logical_id: &str| -> Result<Option<Arc<dyn MutableIndex>>> {
                    let id = IndexId::parse(logical_id).map_err(index_error)?;
                    Ok(inner.active.get(&id).cloned())
                };
                (
                    requested,
                    Some(authority),
                    lease("memory-fulltext")?,
                    lease("memory-temporal")?,
                )
            }
        };
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if authority.is_none() {
            let mut frozen = request.clone();
            frozen.snapshot_seq = Some(requested);
            frozen.effective_at = Some(effective_at);
            let inner = self.lock()?;
            common_ready_head_locked(&inner)?;
            return memory_authority::search(
                &inner.replayed.state,
                tenant,
                &frozen,
                effective_at,
                deadline,
                query_memory,
                Some("MEMORY_INDEX_HISTORICAL_SNAPSHOT".into()),
            );
        }
        let (analyzer, query_terms, query_terms_memory) =
            memory_authority::governed_query_terms(request, query_memory)?;
        let attempt = plan_governed_memory_seed(
            fulltext
                .as_deref()
                .map(|index| index as &dyn cognivium_index_api::Index),
            temporal
                .as_deref()
                .map(|index| index as &dyn cognivium_index_api::Index),
            tenant,
            request,
            query_terms.as_deref(),
            requested,
            deadline,
            query_memory,
        )?;
        let fallback_reason = match attempt {
            GovernedMemorySeedAttempt::Planned(seed) => {
                return memory_authority::search_seeded(
                    authority
                        .as_deref()
                        .expect("current Memory seed captured authority"),
                    tenant,
                    request,
                    requested,
                    effective_at,
                    deadline,
                    query_memory,
                    &analyzer,
                    query_terms.as_deref(),
                    &seed,
                );
            }
            GovernedMemorySeedAttempt::NotApplicable => None,
            GovernedMemorySeedAttempt::Fallback(reason) => Some(reason),
        };
        // The authority fallback owns a fresh governed analysis. Release the
        // planning copy first so degraded reads do not double-charge it.
        drop(query_terms);
        drop(query_terms_memory);
        drop(analyzer);
        let mut frozen = request.clone();
        frozen.snapshot_seq = Some(requested);
        frozen.effective_at = Some(effective_at);
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_authority::search(
            &inner.replayed.state,
            tenant,
            &frozen,
            effective_at,
            deadline,
            query_memory,
            fallback_reason,
        )
    }

    pub(in crate::engine) fn common_ready_head(&self) -> Result<u64> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)
    }

    pub(in crate::engine) fn enable_encrypted_replication_source(
        &self,
        seed: cognivium_replication_api::ReplicationSeed,
    ) -> Result<crate::engine::replication::ReplicationSourceStatus> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.initialize(seed, head)
    }

    pub(in crate::engine) fn encrypted_replication_source_status(
        &self,
    ) -> Result<crate::engine::replication::ReplicationSourceStatus> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.status(head)
    }

    pub(in crate::engine) fn encrypted_replication_package_source(
        &self,
        deadline: Deadline,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedPackageSource> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.package_source(head, deadline)
    }

    pub(in crate::engine) fn register_encrypted_replication_replica(
        &self,
        replica: cognivium_replication_api::ReplicaId,
    ) -> Result<crate::engine::replication::ReplicationRetentionStatus> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.register_replica(replica, head)
    }

    pub(in crate::engine) fn acknowledge_encrypted_replication_replica(
        &self,
        acknowledgement: cognivium_replication_api::ReplicationAcknowledgement,
    ) -> Result<crate::engine::replication::ReplicationRetentionStatus> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication
            .acknowledge_replica(acknowledgement, head)
    }

    pub(in crate::engine) fn encrypted_replication_retention_status(
        &self,
    ) -> Result<crate::engine::replication::ReplicationRetentionStatus> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.retention_status(head)
    }

    pub(in crate::engine) fn reclaim_encrypted_replication_packages(
        &self,
    ) -> Result<cognivium_replication_local::PackageReclamationReceipt> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.reclaim_packages(head)
    }

    pub(in crate::engine) fn backup(
        &self,
        config: &crate::engine::DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        output: &Path,
        destination_io: cognivium_resource_governor::DeviceIoGovernor,
    ) -> Result<BackupManifest> {
        let (_maintenance, captured) = {
            let mut inner = self.inner.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => Error::Backpressure {
                    code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
                    message: "encrypted backup capture transaction is busy".into(),
                },
                std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                    code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                    message: "encrypted database runtime requires authenticated reopen".into(),
                },
            })?;
            inner.coordinator.require_healthy()?;
            let head = common_ready_head_locked(&inner)?;
            let (maintenance, recovered_maintenance_poison) =
                self.background_maintenance.try_backup()?;
            if recovered_maintenance_poison {
                require_commit_owners(&inner)?;
                self.background_maintenance.clear_poison();
            }
            let deadline = inner
                .replayed
                .backup_governor
                .operation_deadline(Deadline::unbounded())
                .map_err(super::encrypted_index_artifact_error)?;
            let source = self.encrypted_replication.capture_backup_snapshot(
                head,
                deadline,
                &inner.replayed.backup_catalog_memory,
            )?;
            let captured = inner.replayed.capture_online_backup(
                config,
                replay,
                source,
                destination_io,
                deadline,
            )?;
            (maintenance, captured)
        };
        captured.publish(config, replay, output)
    }

    /// Pins the same provider-authoritative inventory used by encrypted
    /// backup, but rejects source authority inside a receiver generation.
    pub(in crate::engine) fn with_replica_physical_backup_plan<T>(
        &self,
        config: &crate::engine::DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        run: impl FnOnce(cognivium_backup_local::BackupPlan, Vec<std::path::PathBuf>, u64) -> Result<T>,
    ) -> Result<T> {
        let mut inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.with_backup_view(|view| {
            if view.is_some() {
                return Err(Error::CodedConflict {
                    code: "ENCRYPTED_REPLICA_SOURCE_OWNER_PRESENT".into(),
                    message: "encrypted managed replica database contains source authority".into(),
                });
            }
            inner
                .replayed
                .with_private_generation_plan(config, replay, |plan, private| {
                    run(plan, private, head)
                })
        })
    }

    pub(in crate::engine) fn claim_governance(
        &self,
        tenant: &str,
        claim_id: &str,
    ) -> Result<crate::engine::EncryptedClaimGovernanceSnapshot> {
        if tenant.trim().is_empty()
            || tenant.len() > 4_096
            || claim_id.trim().is_empty()
            || claim_id.len() > 4_096
        {
            return Err(Error::InvalidInput(
                "tenant or Claim identifier is invalid".into(),
            ));
        }
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        inner
            .replayed
            .state
            .knowledge
            .claims
            .get(claim_id)
            .filter(|claim| claim.tenant_id == tenant)
            .map(|claim| crate::engine::EncryptedClaimGovernanceSnapshot {
                claim_id: claim.id.clone(),
                status: claim.status,
                system_from: claim.system_from,
                evidence_ids: claim.evidence_ids.clone(),
            })
            .ok_or(Error::NotFound)
    }

    pub(in crate::engine) fn index_generation_snapshot(
        &self,
        tenant: &str,
        index_id: &str,
        generation: Option<Generation>,
    ) -> Result<Option<crate::engine::EncryptedIndexGenerationSnapshot>> {
        validate_index_admin(tenant, "index-generation-inspection")?;
        if generation.is_some_and(|generation| generation.0 == 0) {
            return Err(Error::InvalidInput(
                "index generation must be positive".into(),
            ));
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        let snapshot = match generation {
            Some(generation) => inner
                .replayed
                .state
                .catalog
                .index_catalog
                .visit_generation(&index_id, generation, |record| {
                    Ok::<_, Error>(encrypted_generation_snapshot(record))
                })
                .map_err(index_error)?,
            None => inner
                .replayed
                .state
                .catalog
                .index_catalog
                .visit_active_generation(&index_id, |record| {
                    Ok::<_, Error>(encrypted_generation_snapshot(record))
                })
                .map_err(index_error)?,
        };
        snapshot.transpose()
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_generation(
        &self,
        index_id: &str,
    ) -> Result<Option<Generation>> {
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        Ok(self.lock()?.active.generation(&index_id))
    }

    #[cfg(test)]
    pub(in crate::engine) fn claim_snapshot(
        &self,
        tenant: &str,
        claim_id: &str,
    ) -> Result<crate::model::Claim> {
        self.lock()?
            .replayed
            .state
            .knowledge
            .claims
            .get(claim_id)
            .filter(|claim| claim.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn contradiction_snapshot(
        &self,
        tenant: &str,
        relation_id: &str,
    ) -> Result<crate::model::ContradictionRelation> {
        self.lock()?
            .replayed
            .state
            .knowledge
            .contradictions
            .get(relation_id)
            .filter(|relation| relation.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn observation_snapshot(
        &self,
        tenant: &str,
        observation_id: &str,
    ) -> Result<crate::model::Observation> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        let head = inner.replayed.state.commit_seq;
        let authority = crate::engine::authority::AuthorityRepository::capture_authority(
            inner.replayed.storage.as_ref(),
            head,
            head,
        )?;
        let cap = cognivium_wal::MAX_FRAME_PAYLOAD_BYTES;
        let mut work = cognivium_common::ResourceBudget::new(
            1,
            cap as u64,
            cognivium_common::Deadline::after(std::time::Duration::from_secs(30)),
        );
        let (observation, _decoder) = authority.observation_bounded(
            tenant,
            observation_id,
            cap,
            &mut work,
            &inner.transaction_memory,
        )?;
        Ok(observation)
    }

    #[cfg(test)]
    pub(in crate::engine) fn review_directory_storage_snapshot_for_test(
        &self,
        seq: u64,
    ) -> Result<Box<dyn cognivium_storage_api::SnapshotReader>> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        cognivium_storage_api::StorageEngine::snapshot(
            inner.replayed.storage.as_ref(),
            CommitSeq(seq),
        )
        .map_err(storage_error)
    }

    #[cfg(test)]
    pub(in crate::engine) fn shape_set_snapshot(
        &self,
        tenant: &str,
        shape_set_id: &str,
        generation: u64,
    ) -> Result<crate::model::ShapeSetRecord> {
        self.lock()?
            .replayed
            .state
            .semantic
            .shape_sets
            .get(&(tenant.to_owned(), shape_set_id.to_owned(), generation))
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_shape_set_generation(
        &self,
        tenant: &str,
        shape_set_id: &str,
    ) -> Result<Option<u64>> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .active_shape_sets
            .get(&(tenant.to_owned(), shape_set_id.to_owned()))
            .copied())
    }

    #[cfg(test)]
    pub(in crate::engine) fn ontology_snapshot(
        &self,
        tenant: &str,
        ontology_id: &str,
        generation: u64,
    ) -> Result<crate::model::OntologyRecord> {
        self.lock()?
            .replayed
            .state
            .semantic
            .ontologies
            .get(&(tenant.to_owned(), ontology_id.to_owned(), generation))
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_ontology_generation(
        &self,
        tenant: &str,
        ontology_id: &str,
    ) -> Result<Option<u64>> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .active_ontologies
            .get(&(tenant.to_owned(), ontology_id.to_owned()))
            .copied())
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_set_snapshot(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
    ) -> Result<crate::model::ProjectionSetRecord> {
        self.lock()?
            .replayed
            .state
            .semantic
            .projection_sets
            .get(&(tenant.to_owned(), projection_set_id.to_owned(), generation))
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_projection_set_generation(
        &self,
        tenant: &str,
        projection_set_id: &str,
    ) -> Result<Option<u64>> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .active_projection_sets
            .get(&(tenant.to_owned(), projection_set_id.to_owned()))
            .copied())
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_document_snapshot(
        &self,
        tenant: &str,
        document_id: &str,
    ) -> Result<crate::model::SemanticDocumentRecord> {
        self.lock()?
            .replayed
            .state
            .semantic
            .semantic_documents
            .get(document_id)
            .filter(|document| document.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_document_history(
        &self,
        tenant: &str,
        document_id: &str,
    ) -> Result<Vec<crate::model::SemanticDocumentRecord>> {
        let history = self
            .lock()?
            .replayed
            .state
            .semantic
            .semantic_document_versions
            .iter()
            .filter(|document| document.tenant_id == tenant && document.id == document_id)
            .cloned()
            .collect::<Vec<_>>();
        if history.is_empty() {
            Err(Error::NotFound)
        } else {
            Ok(history)
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_derived_snapshot(
        &self,
        tenant: &str,
        document_id: &str,
    ) -> Result<Vec<crate::model::DerivedSemanticRecord>> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .derived_semantics
            .iter()
            .filter(|entry| entry.tenant_id == tenant && entry.semantic_document_id == document_id)
            .cloned()
            .collect())
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_projection_rows(
        &self,
        tenant: &str,
        document_id: &str,
    ) -> Result<Vec<crate::model::TypedProjectionRecord>> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .projection_rows
            .iter()
            .filter(|row| row.tenant_id == tenant && row.semantic_document_id == document_id)
            .cloned()
            .collect())
    }

    #[cfg(test)]
    pub(in crate::engine) fn context_state_memory(
        &self,
        tenant: &str,
        context_hash: &str,
        context_id: &str,
    ) -> Result<(usize, usize)> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .context_catalog_memory_bytes(tenant, context_hash, context_id))
    }

    #[cfg(test)]
    pub(in crate::engine) fn shape_set_state_memory(
        &self,
        tenant: &str,
        shape_set_id: &str,
        generation: u64,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .shape_set_catalog_memory_bytes(tenant, shape_set_id, generation))
    }

    #[cfg(test)]
    pub(in crate::engine) fn shape_set_active_state_memory(
        &self,
        tenant: &str,
        shape_set_id: &str,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .shape_set_active_catalog_memory_bytes(tenant, shape_set_id))
    }

    #[cfg(test)]
    pub(in crate::engine) fn ontology_state_memory(
        &self,
        tenant: &str,
        ontology_id: &str,
        generation: u64,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .ontology_catalog_memory_bytes(tenant, ontology_id, generation))
    }

    #[cfg(test)]
    pub(in crate::engine) fn ontology_active_state_memory(
        &self,
        tenant: &str,
        ontology_id: &str,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .ontology_active_catalog_memory_bytes(tenant, ontology_id))
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_set_state_memory(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .projection_set_catalog_memory_bytes(tenant, projection_set_id, generation))
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_set_active_state_memory(
        &self,
        tenant: &str,
        projection_set_id: &str,
    ) -> Result<usize> {
        Ok(self
            .lock()?
            .replayed
            .state
            .semantic
            .projection_set_active_catalog_memory_bytes(tenant, projection_set_id))
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_state_memory(
        &self,
        document_id: &str,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
    ) -> Result<(usize, usize, usize)> {
        let inner = self.lock()?;
        Ok((
            inner
                .replayed
                .state
                .semantic
                .semantic_document_history_memory_bytes(),
            inner
                .replayed
                .state
                .semantic
                .semantic_document_current_memory_bytes(document_id),
            inner.replayed.state.semantic.projection_row_memory_bytes(
                tenant,
                projection_set_id,
                generation,
            ),
        ))
    }

    #[cfg(test)]
    pub(in crate::engine) fn verify_observation_schedule(&self) -> Result<()> {
        let inner = self.lock()?;
        crate::engine::observation_quarantine::verify_persistent_schedule(
            &inner.replayed.storage,
            &inner.replayed.state,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn hold_transaction_lock_with_hook_for_test(
        &self,
        hook: impl FnOnce(),
    ) -> Result<()> {
        let _inner = self.lock()?;
        hook();
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Inner>> {
        let mut inner = self.inner.lock().map_err(|_| Error::RecoveryRequired {
            code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
            message: "encrypted database runtime requires authenticated reopen".into(),
        })?;
        if inner.replayed.wal.is_fenced() {
            inner.coordinator.fence_after_maintenance_failure();
        }
        Ok(inner)
    }

    fn lock_index_build(&self) -> Result<MutexGuard<'_, ()>> {
        self.index_build
            .lock()
            .map_err(|_| Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_BUILD_POISONED".into(),
                message: "encrypted index builds require authenticated reopen".into(),
            })
    }
}

fn require_commit_owners(inner: &Inner) -> Result<()> {
    inner.coordinator.require_healthy()?;
    inner
        .coordinator
        .require_retention_current(&inner.replayed.state, &inner.replayed.storage)?;
    require_commit_owner_fields(&inner.active, &inner.replayed)
}

fn require_commit_owner_fields(
    active: &EncryptedActiveIndexSet,
    replayed: &EncryptedReplayedBootstrap,
) -> Result<()> {
    // Reject an exclusive WAL operation before doing another write's planning.
    drop(replayed.wal.access()?);
    if active.has_active("claim-sparse") {
        return Err(Error::RecoveryRequired {
            code: "ENCRYPTED_SPARSE_RUNTIME_UNAVAILABLE".into(),
            message: "encrypted commits require the learned-sparse owner".into(),
        });
    }
    Ok(())
}

fn common_ready_head_locked(inner: &Inner) -> Result<u64> {
    inner.coordinator.require_healthy()?;
    inner.replayed.wal.require_readable()?;
    let wal = inner.replayed.wal.head();
    let storage = inner.replayed.storage.head().map_err(storage_error)?.0;
    let state = inner.replayed.state.commit_seq;
    if wal != storage || wal != state {
        return Err(Error::Corruption {
            offset: 0,
            reason: "live encrypted database heads differ".into(),
        });
    }
    inner
        .coordinator
        .require_retention_current(&inner.replayed.state, &inner.replayed.storage)?;
    Ok(wal)
}

fn encrypted_generation_snapshot(
    record: &cognivium_index_catalog::GenerationRecord,
) -> crate::engine::EncryptedIndexGenerationSnapshot {
    crate::engine::EncryptedIndexGenerationSnapshot {
        index_id: record.descriptor.id.as_str().to_owned(),
        provider: record.descriptor.provider.as_str().to_owned(),
        generation: record.descriptor.generation.0,
        state: record.state,
        target_seq: record.target_seq.0,
        base_seq: record.watermark.base_seq.0,
        delta_seq: record.watermark.delta_seq.0,
        artifact_bytes: record
            .artifact
            .as_ref()
            .map(|artifact| artifact.total_bytes),
        activated_at: record.activated_at.map(|value| value.0),
        retired_at: record.retired_at.map(|value| value.0),
        reclaimed_at: record.reclaimed_at.map(|value| value.0),
    }
}

fn retrieval_resource_error(error: cognivium_common::StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "BUDGET_EXCEEDED" | "MEMORY_BUDGET_EXCEEDED" => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        _ => storage_error(error),
    }
}

fn reject_sparse_management(index_id: &IndexId) -> Result<()> {
    if index_id.as_str() == "claim-sparse" {
        Err(Error::InvalidInput(
            "encrypted claim-sparse management requires its retained model owner".into(),
        ))
    } else {
        Ok(())
    }
}

fn transition_record(
    tenant: &str,
    idempotency_key: &str,
    request_digest: String,
    activation: Activation,
    rollback: bool,
) -> DurableRecord {
    let timestamp = crate::engine::now_millis();
    let index_id = activation.index_id.as_str().to_owned();
    let commit_seq = activation.commit_seq.0;
    let (operation, action, event_type) = if rollback {
        (
            IntegrationOperation::RollbackIndexGeneration {
                activation: activation.clone(),
            },
            "index.generation.rollback",
            "index.generation.rolled_back",
        )
    } else {
        (
            IntegrationOperation::ActivateIndexGeneration {
                activation: activation.clone(),
            },
            "index.generation.activate",
            "index.generation.activated",
        )
    };
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq,
        committed_at: timestamp,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: Some(request_digest),
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: crate::engine::resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.into(),
            subject: tenant.to_owned(),
            object_ids: vec![index_id.clone()],
            outcome: "committed".into(),
            timestamp,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: crate::engine::resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.into(),
            aggregate_id: index_id,
            commit_seq,
            created_at: timestamp,
            hook: None,
        }),
    }))
}
