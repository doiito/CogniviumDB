//! Capture a bounded Catalog parent, open without Engine, then revalidate it.
use std::mem::size_of;

use cognivium_index_catalog::GenerationRecord;
use cognivium_index_runtime::IndexMemoryRuntime;

use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, IndexCommitEnvelope};
use crate::engine::indexes::{
    artifact_open::prepare_catalog_artifact_open,
    encrypted_active::PreparedActiveSwap,
    generation_metadata::{add, allocation, digest, mul, record_clone_bytes, same_record, string},
};
use std::ops::ControlFlow;

#[derive(Clone, Copy)]
pub(super) enum TransitionRequest<'a> {
    Activate(&'a IndexActivationRequest),
    Rollback(&'a IndexRollbackRequest),
}
impl TransitionRequest<'_> {
    fn rollback(self) -> bool {
        matches!(self, Self::Rollback(_))
    }
    fn lifecycle(self) -> LifecycleState {
        if self.rollback() {
            LifecycleState::Retired
        } else {
            LifecycleState::Ready
        }
    }
    fn target(self) -> Generation {
        Generation(match self {
            Self::Activate(request) => request.generation,
            Self::Rollback(request) => request.target_generation,
        })
    }
    fn expected_matches(self, active: Option<Generation>) -> bool {
        match self {
            Self::Activate(request) => {
                if active.is_none() {
                    matches!(request.expected_active_generation, None | Some(1))
                } else {
                    active.map(|g| g.0) == request.expected_active_generation
                }
            }
            Self::Rollback(request) => {
                active == Some(Generation(request.expected_active_generation))
            }
        }
    }
    fn target_error(self) -> Error {
        Error::Conflict(
            if self.rollback() {
                "rollback generation is not retained"
            } else {
                "target index generation is not ready"
            }
            .into(),
        )
    }
}

struct CapturedTransition {
    head: u64,
    activation: Activation,
    generation: GenerationRecord,
    store: Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    registry: Arc<cognivium_index_api::IndexRegistry>,
    index_memory: IndexMemoryRuntime,
    memory: SharedMemoryBudget,
    // All retained metadata and its opened/prepared consumers drop first.
    _planning: MemoryReservation,
}
impl CapturedTransition {
    fn capture(inner: &Inner, raw_id: &str, request: TransitionRequest<'_>) -> Result<Self> {
        require_commit_owners(inner)?;
        // Covers parse/point keys, activation copies and the prepared entry ID.
        let header = add(allocation(size_of::<Self>())?, mul(string(raw_id)?, 8)?)?;
        let mut planning = inner
            .transaction_memory
            .reserve(header)
            .map_err(index_error)?;
        let index_id = IndexId::parse(raw_id).map_err(index_error)?;
        reject_sparse_management(&index_id)?;
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let active = catalog
            .visit_active_generation(&index_id, |record| {
                Ok::<_, Error>(record.descriptor.generation)
            })
            .map_err(index_error)?
            .transpose()?;
        if !request.expected_matches(active) {
            return Err(Error::Conflict("active index generation changed".into()));
        }
        let generation = catalog
            .visit_generation(&index_id, request.target(), |source| {
                if source.state != request.lifecycle() {
                    return Err(request.target_error());
                }
                let mut bytes = add(
                    record_clone_bytes(source)?,
                    allocation(size_of::<PreparedActiveSwap>())?,
                )?;
                if let Some(encryption) = source
                    .artifact
                    .as_ref()
                    .and_then(|a| a.encryption.as_deref())
                {
                    // Physical-open scratch and the final prepared entry binding.
                    bytes = add(
                        bytes,
                        mul(digest(&encryption.encrypted_manifest_digest)?, 2)?,
                    )?;
                }
                planning.grow(bytes).map_err(index_error)?;
                Ok(source.clone())
            })
            .map_err(index_error)?
            .ok_or_else(|| request.target_error())??;
        let head = common_ready_head_locked(inner)?;
        let commit_seq = CommitSeq(next_sequence(&inner.replayed.state)?);
        Ok(Self {
            head,
            activation: Activation {
                index_id,
                previous: active,
                current: request.target(),
                commit_seq,
            },
            generation,
            store: inner.replayed.artifact_store.clone(),
            registry: inner.active.registry().clone(),
            index_memory: inner.index_memory.clone(),
            memory: inner.transaction_memory.clone(),
            _planning: planning,
        })
    }

    fn require_current(&self, inner: &Inner) -> Result<()> {
        require_commit_owners(inner)?;
        if common_ready_head_locked(inner)? != self.head
            || !Arc::ptr_eq(&inner.replayed.artifact_store, &self.store)
            || !Arc::ptr_eq(inner.active.registry(), &self.registry)
            || !inner.transaction_memory.shares_account(&self.memory)
            || inner.active.generation(&self.activation.index_id) != self.activation.previous
        {
            return Err(stale());
        }
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let active = catalog
            .visit_active_generation(&self.activation.index_id, |record| {
                Ok::<_, Error>(record.descriptor.generation)
            })
            .map_err(index_error)?
            .transpose()?;
        if active != self.activation.previous {
            return Err(stale());
        }
        let unchanged = catalog
            .visit_generation(
                &self.activation.index_id,
                self.activation.current,
                |current| Ok::<_, Error>(same_record(current, &self.generation)),
            )
            .map_err(index_error)?
            .ok_or_else(stale)??;
        if unchanged { Ok(()) } else { Err(stale()) }
    }
}

impl EncryptedDatabaseRuntime {
    pub(super) fn transition_index_generation(
        &self,
        tenant: &str,
        raw_id: &str,
        key: &str,
        request_digest: String,
        request: TransitionRequest<'_>,
    ) -> Result<ManagedWriteResponse> {
        self.transition_index_generation_using(
            tenant,
            raw_id,
            key,
            request_digest,
            request,
            CommitFault::None,
            #[cfg(test)]
            false,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_lifecycle_commit(
        &self,
        key: &str,
        rollback: bool,
        fault: CommitFault,
        wrong_operation: bool,
    ) -> Result<ManagedWriteResponse> {
        let activate = IndexActivationRequest {
            generation: 3,
            expected_active_generation: Some(2),
        };
        let rollback_request = IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        };
        let request = if rollback {
            TransitionRequest::Rollback(&rollback_request)
        } else {
            TransitionRequest::Activate(&activate)
        };
        let digest = if rollback {
            index_request_digest(b"rollback", "claim-fulltext", &rollback_request)
        } else {
            index_request_digest(b"activate", "claim-fulltext", &activate)
        }?;
        self.transition_index_generation_using(
            "system",
            "claim-fulltext",
            key,
            digest,
            request,
            fault,
            wrong_operation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn transition_index_generation_using(
        &self,
        tenant: &str,
        raw_id: &str,
        key: &str,
        request_digest: String,
        request: TransitionRequest<'_>,
        fault: CommitFault,
        #[cfg(test)] wrong_operation: bool,
    ) -> Result<ManagedWriteResponse> {
        let captured = {
            let inner = self.lock()?;
            if let Some(response) = inner.coordinator.replay_for_request(
                &inner.replayed.state,
                tenant,
                key,
                &request_digest,
            )? {
                return Ok(response);
            }
            let captured = CapturedTransition::capture(&inner, raw_id, request)?;
            if captured.generation.artifact.is_none() {
                let prepared = inner.active.prepare_non_persistent_swap(
                    &inner.replayed.state,
                    &captured.generation,
                    &captured.index_memory,
                    &captured.activation,
                    request.lifecycle(),
                )?;
                let envelope = IndexCommitEnvelope::reserve(
                    &inner.transaction_memory,
                    tenant,
                    key,
                    &request_digest,
                )?;
                let record = transition_record(
                    tenant,
                    key,
                    request_digest,
                    captured.activation.clone(),
                    request.rollback(),
                );
                return self.commit_original_transition(
                    inner,
                    captured,
                    record,
                    prepared,
                    envelope,
                    fault,
                    #[cfg(test)]
                    wrong_operation,
                );
            }
            captured
        };
        let opened = prepare_catalog_artifact_open(
            &captured.registry,
            &captured.store,
            &captured.index_memory,
            &captured.generation,
            None,
        )
        .map_err(|failure| failure.into_error())?;
        let inner = self.lock()?;
        // Another identical request may have completed while this open waited.
        // Replay must win over stale-parent refusal, as at the original entry.
        if let Some(response) = inner.coordinator.replay_for_request(
            &inner.replayed.state,
            tenant,
            key,
            &request_digest,
        )? {
            return Ok(response);
        }
        captured.require_current(&inner)?;
        let prepared = inner.active.prepare_swap_from_opened(
            &inner.replayed.state,
            &captured.generation,
            &captured.activation,
            request.lifecycle(),
            opened,
        )?;
        let envelope =
            IndexCommitEnvelope::reserve(&inner.transaction_memory, tenant, key, &request_digest)?;
        let record = transition_record(
            tenant,
            key,
            request_digest,
            captured.activation.clone(),
            request.rollback(),
        );
        self.commit_original_transition(
            inner,
            captured,
            record,
            prepared,
            envelope,
            fault,
            #[cfg(test)]
            wrong_operation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_original_transition<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        captured: CapturedTransition,
        record: DurableRecord,
        swap: PreparedActiveSwap,
        envelope: IndexCommitEnvelope,
        fault: CommitFault,
        #[cfg(test)] wrong_operation: bool,
    ) -> Result<ManagedWriteResponse> {
        #[cfg(test)]
        let record = if wrong_operation {
            let mut record = record;
            let DurableRecord::Integration(integration) = &mut record else {
                unreachable!("native lifecycle integration")
            };
            integration.operation = IntegrationOperation::ReclaimIndexGenerations {
                reclamation: cognivium_index_catalog::Reclamation {
                    index_id: captured.activation.index_id.clone(),
                    generations: Vec::new(),
                    commit_seq: CommitSeq(integration.commit_seq),
                },
            };
            record
        } else {
            record
        };
        let prepared = inner.coordinator.prepare_index_transition_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &inner.active,
            record,
            swap,
            captured,
            envelope,
        )?;
        let (inner, prepared) = match self.resume_index_plan(inner, prepared)? {
            ControlFlow::Break(response) => return Ok(response),
            ControlFlow::Continue(resumed) => resumed,
        };
        if let Err(error) = prepared.original_transition_plan().require_current(&inner) {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                transaction_memory,
                replayed,
                ..
            } = inner;
            coordinator.commit_index_transition_ticket(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                transaction_memory,
                prepared,
                fault,
            )
        })
    }
}
fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_INDEX_TRANSITION_STALE".into(),
        message: "encrypted index transition parent changed while opening its target".into(),
    }
}
