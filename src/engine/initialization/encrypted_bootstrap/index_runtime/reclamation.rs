//! Selection/commit ownership for encrypted generation reclamation.
use std::mem::size_of;

use cognivium_common::{Digest, ResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactReclamationOutcome};
use cognivium_index_artifact_local::{
    EncryptedArtifactPhysicalBinding, PreparedEncryptedArtifactReclamation,
};
use cognivium_index_catalog::Reclamation;

use super::*;
use crate::engine::encrypted_index_commit::ReclamationFault;
use crate::model::{IndexReclaimRequest, IndexReclaimResponse};
mod capture;
#[cfg(test)]
mod clock_probe;
mod identity;
#[cfg(test)]
mod ownership_probe;
mod physical;
#[cfg(test)]
mod probes;
use capture::{Candidate, FreshPlan};
use physical::{ReplayBudget, ReplayWork};
use std::ops::ControlFlow;

#[derive(Default)]
struct PhysicalOutcome {
    quarantines: usize,
    quarantined_bytes: u64,
    pending: usize,
}
struct Replayed {
    store: Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    response: IndexReclaimResponse,
    work: ReplayWork,
}
enum Resumed {
    Committed(ManagedWriteResponse),
    Replay(Replayed),
}

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn pin_reclamation_generation_for_test(
        &self,
    ) -> Result<cognivium_index_api::ArtifactRangeSnapshot> {
        let plan = {
            let inner = self.lock()?;
            FreshPlan::capture(
                &inner,
                "claim-fulltext",
                &IndexReclaimRequest {
                    retain_retired_generations: 0,
                    minimum_retired_commits: 0,
                    max_reclaims: 1,
                    quarantine_grace_seconds: 3600,
                },
            )?
        };
        let candidate = plan.original.candidates.first().ok_or(Error::NotFound)?;
        plan.original
            .store
            .open_range_bound(&candidate.key, &candidate.binding)
            .map_err(super::super::encrypted_index_artifact_error)
    }
    #[cfg(test)]
    pub(in crate::engine) fn reclaim_with_commit_fault_for_test(
        &self,
        key: &str,
        request: &IndexReclaimRequest,
        fault: ReclamationFault,
    ) -> Result<IndexReclaimResponse> {
        self.reclaim_using(
            "system",
            "claim-fulltext",
            key,
            request,
            || Ok(()),
            || {},
            fault,
        )
    }
    #[cfg(test)]
    pub(in crate::engine) fn reclaim_with_replay_physical_hook_for_test(
        &self,
        key: &str,
        request: &IndexReclaimRequest,
        hook: impl FnOnce(),
    ) -> Result<IndexReclaimResponse> {
        self.reclaim_using(
            "system",
            "claim-fulltext",
            key,
            request,
            || Ok(()),
            hook,
            ReclamationFault::ReplayOriginalTicket,
        )
    }
    #[cfg(all(test, feature = "fault-injection"))]
    pub(in crate::engine) fn reclamation_faults_for_test(
        &self,
    ) -> Result<cognivium_index_artifact_local::ReclamationFaultController> {
        Ok(self.lock()?.replayed.artifact_store.reclamation_faults())
    }
    #[cfg(test)]
    pub(in crate::engine) fn reserve_reclamation_artifact_memory_for_test(
        &self,
        bytes: usize,
    ) -> Result<MemoryReservation> {
        self.lock()?
            .replayed
            .artifact_store
            .reserve_reclamation_batch_memory(bytes)
            .map_err(super::super::encrypted_index_artifact_error)
    }
    #[cfg(test)]
    pub(in crate::engine) fn with_reclamation_clock_probe_for_test<T>(
        &self,
        observer: Arc<dyn Fn(bool, Deadline) + Send + Sync>,
        operation: impl FnOnce() -> T,
    ) -> T {
        let _scope = clock_probe::Scope::install(observer);
        operation()
    }
    #[cfg(test)]
    pub(in crate::engine) fn reclaim_index_generations_with_claim_hook_for_test(
        &self,
        tenant: &str,
        index_id: &str,
        key: &str,
        request: &IndexReclaimRequest,
        hook: impl FnOnce() -> Result<()>,
    ) -> Result<IndexReclaimResponse> {
        self.reclaim_using(
            tenant,
            index_id,
            key,
            request,
            hook,
            || {},
            ReclamationFault::None,
        )
    }
    #[cfg(test)]
    pub(in crate::engine) fn reclaim_index_generations_with_physical_hook_for_test(
        &self,
        tenant: &str,
        index_id: &str,
        key: &str,
        request: &IndexReclaimRequest,
        hook: impl FnOnce(),
    ) -> Result<IndexReclaimResponse> {
        self.reclaim_using(
            tenant,
            index_id,
            key,
            request,
            || Ok(()),
            hook,
            ReclamationFault::None,
        )
    }
    pub(in crate::engine) fn reclaim_index_generations(
        &self,
        tenant: &str,
        index_id: &str,
        key: &str,
        request: &IndexReclaimRequest,
    ) -> Result<IndexReclaimResponse> {
        self.reclaim_using(
            tenant,
            index_id,
            key,
            request,
            || Ok(()),
            || {},
            ReclamationFault::None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn reclaim_using(
        &self,
        tenant: &str,
        index_id: &str,
        key: &str,
        request: &IndexReclaimRequest,
        after_claim: impl FnOnce() -> Result<()>,
        after_commit: impl FnOnce(),
        fault: ReclamationFault,
    ) -> Result<IndexReclaimResponse> {
        validate_index_admin(tenant, key)?;
        validate_policy(request)?;
        identity::validate_index(index_id)?;
        let request_hash = identity::request_hash(index_id, request)?;
        let request_digest = request_hash.to_hex();
        // Reclamation previously ran one-at-a-time under Engine. Preserve that
        // serialization without monopolizing the general transaction boundary.
        let _serial = self
            .index_reclamation
            .lock()
            .map_err(|_| Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_RECLAMATION_POISONED".into(),
                message: "encrypted reclamation requires authenticated reopen after unwind".into(),
            })?;
        let mut plan = {
            let inner = self.lock()?;
            if let Some(transaction) = inner.coordinator.replay_for_request(
                &inner.replayed.state,
                tenant,
                key,
                request_digest.as_str(),
            )? {
                let replayed =
                    capture_replay(&inner, index_id, transaction, ReplayBudget::Initial)?;
                // Cached recovery must leave Engine before any physical I/O.
                // No intermediate enum or heap allocation is needed.
                drop(inner);
                return Ok(finish_replay(
                    replayed,
                    &self.reclamation_metrics,
                    request.quarantine_grace_seconds,
                ));
            }
            FreshPlan::capture(&inner, index_id, request)?
        };
        let store = plan.original.store.clone();
        let (claims, leased, mut eligible) =
            prepare_claims(&store, &plan.original.candidates, &mut plan.work)?;
        after_claim()?;
        let resumed = {
            // Declared after all physical owners: every early return releases
            // the entire Engine guard before claims and their original fees.
            let inner = self.lock()?;
            if let Some(transaction) = inner.coordinator.replay_for_request(
                &inner.replayed.state,
                tenant,
                key,
                request_digest.as_str(),
            )? {
                Resumed::Replay(capture_held_replay(
                    &inner,
                    index_id,
                    transaction,
                    plan.work,
                    &store,
                    &claims,
                )?)
            } else {
                plan.original.require_current(&inner)?;
                let envelope = plan.admit_commit(tenant, key, request_digest.as_str())?;
                eligible.sort_unstable();
                let reclamation = Reclamation {
                    index_id: plan.original.index_id.clone(),
                    generations: eligible.clone(),
                    commit_seq: CommitSeq(next_sequence(&inner.replayed.state)?),
                };
                let record =
                    durable_record(tenant, key, request_digest.as_str().to_owned(), reclamation);
                #[cfg(test)]
                let record = corrupt_reclamation_record(record, fault);
                let prepared = inner.coordinator.prepare_index_reclamation_commit(
                    &*inner.replayed.wal.access()?,
                    &inner.replayed.storage,
                    &inner.replayed.state,
                    &claims,
                    record,
                    plan.original.clone(),
                    envelope,
                )?;
                #[cfg(test)]
                if matches!(
                    fault,
                    ReclamationFault::ReplayOriginalTicket
                        | ReclamationFault::ReplayOriginalTicketEmptyWinner
                        | ReclamationFault::ReplayOriginalTicketExpired
                        | ReclamationFault::ReplayOriginalWalWindow
                ) {
                    let replayed = if fault == ReclamationFault::ReplayOriginalWalWindow {
                        self.test_replay_reclamation_in_wal_window(
                            inner, prepared, plan.work, index_id,
                        )?
                    } else {
                        self.test_replay_original_reclamation_ticket(
                            inner, prepared, plan.work, index_id, fault,
                        )?
                    };
                    after_commit();
                    return Ok(finish_held_replay(
                        replayed,
                        claims,
                        &self.reclamation_metrics,
                        request.quarantine_grace_seconds,
                    ));
                }
                match self.resume_index_plan(inner, prepared)? {
                    ControlFlow::Break(transaction) => {
                        let inner = self.lock()?;
                        Resumed::Replay(capture_held_replay(
                            &inner,
                            index_id,
                            transaction,
                            plan.work,
                            &store,
                            &claims,
                        )?)
                    }
                    ControlFlow::Continue((inner, prepared)) => {
                        if let Err(error) =
                            prepared.original_reclamation_plan().require_current(&inner)
                        {
                            drop(inner);
                            drop(prepared);
                            return Err(error);
                        }
                        self.finish_storage_commit_using(
                            inner,
                            |inner| {
                                let Inner {
                                    active,
                                    coordinator,
                                    transaction_memory,
                                    replayed,
                                    ..
                                } = inner;
                                #[cfg(test)]
                                let foreign = (fault == ReclamationFault::ForeignFinalAccount)
                                    .then(|| {
                                        SharedMemoryBudget::new(transaction_memory.usage().limit)
                                    });
                                #[cfg(test)]
                                let transaction_memory =
                                    foreign.as_ref().unwrap_or(transaction_memory);
                                let transaction = coordinator.commit_index_reclamation_ticket(
                                    &mut *replayed.wal.access()?,
                                    &replayed.storage,
                                    &mut replayed.state,
                                    active,
                                    transaction_memory,
                                    prepared,
                                    fault,
                                )?;
                                Ok(if transaction.idempotent_replay {
                                    Resumed::Replay(capture_held_replay(
                                        inner,
                                        index_id,
                                        transaction,
                                        plan.work,
                                        &store,
                                        &claims,
                                    )?)
                                } else {
                                    Resumed::Committed(transaction)
                                })
                            },
                            |value| matches!(value, Resumed::Committed(_)),
                        )?
                    }
                }
            }
        };
        let transaction = match resumed {
            Resumed::Replay(replayed) => {
                return Ok(finish_held_replay(
                    replayed,
                    claims,
                    &self.reclamation_metrics,
                    request.quarantine_grace_seconds,
                ));
            }
            Resumed::Committed(transaction) => transaction,
        };
        self.reclamation_metrics
            .record_logical(eligible.len(), leased.len());
        after_commit();
        let physical = physical::quarantine(claims);
        let response = response(
            transaction,
            eligible.into_iter().map(|g| g.0).collect(),
            leased,
            plan.original.retained_by_policy,
        );
        Ok(physical::finish(
            &store,
            &self.reclamation_metrics,
            response,
            physical,
            request.quarantine_grace_seconds,
        ))
    }
}

#[cfg(test)]
fn corrupt_reclamation_record(mut record: DurableRecord, fault: ReclamationFault) -> DurableRecord {
    let DurableRecord::Integration(integration) = &mut record else {
        unreachable!("actual reclamation Integration");
    };
    let IntegrationOperation::ReclaimIndexGenerations { reclamation } = &mut integration.operation
    else {
        unreachable!("actual reclamation operation");
    };
    if fault == ReclamationFault::WrongOperation {
        integration.operation = IntegrationOperation::ActivateIndexGeneration {
            activation: cognivium_index_catalog::Activation {
                index_id: reclamation.index_id.clone(),
                previous: Some(Generation(3)),
                current: Generation(2),
                commit_seq: reclamation.commit_seq,
            },
        };
    } else if fault == ReclamationFault::WrongSelection {
        if reclamation.generations.is_empty() {
            reclamation.generations.push(Generation(2));
        } else {
            reclamation.generations.clear();
        }
    }
    record
}

fn prepare_claims<'a>(
    store: &'a cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    candidates: &[Candidate],
    work: &mut ResourceBudget,
) -> Result<(
    Vec<PreparedEncryptedArtifactReclamation<'a>>,
    Vec<u64>,
    Vec<Generation>,
)> {
    let mut leased = bounded_vec(candidates.len(), "lease")?;
    let mut claims = bounded_vec(candidates.len(), "claim")?;
    for candidate in candidates {
        match store.prepare_reclamation_bound(
            &candidate.key,
            &candidate.artifact.manifest_digest,
            &candidate.binding,
            work,
        ) {
            Ok(claim) => claims.push(claim),
            Err(error) if error.code == "ARTIFACT_GENERATION_BUSY" => {
                leased.push(candidate.key.generation.0)
            }
            Err(error) => return Err(super::super::encrypted_index_artifact_error(error)),
        }
    }
    let mut eligible = bounded_vec(claims.len(), "selection")?;
    eligible.extend(claims.iter().map(|claim| claim.key().generation));
    Ok((claims, leased, eligible))
}

fn capture_replay(
    inner: &Inner,
    id: &str,
    transaction: ManagedWriteResponse,
    budget: ReplayBudget,
) -> Result<Replayed> {
    capture_replay_using(inner, id, transaction, |inner, id, generations, _| {
        ReplayWork::capture(inner, id, generations, budget)
    })
}

fn capture_held_replay(
    inner: &Inner,
    id: &str,
    transaction: ManagedWriteResponse,
    work: ResourceBudget,
    original_store: &Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    claims: &[PreparedEncryptedArtifactReclamation<'_>],
) -> Result<Replayed> {
    capture_replay_using(inner, id, transaction, |inner, id, generations, commit| {
        ReplayWork::capture_held(inner, id, generations, commit, work, original_store, claims)
    })
}

fn capture_replay_using(
    inner: &Inner,
    id: &str,
    mut transaction: ManagedWriteResponse,
    prepare: impl FnOnce(&Inner, &IndexId, &[u64], CommitSeq) -> Result<ReplayWork>,
) -> Result<Replayed> {
    if transaction.id != id {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted reclamation cached identity differs from request".into(),
        });
    }
    // Reuse the caller-owned cached response's allocation, including its
    // capacity. No fresh transaction-account fee may precede cached recovery.
    let id = IndexId::parse(std::mem::take(&mut transaction.id)).map_err(index_error)?;
    let reclaimed = reclaimed_by_commit(
        &inner.replayed.state,
        &id,
        CommitSeq(transaction.commit_seq),
    )?;
    let work = prepare(inner, &id, &reclaimed, CommitSeq(transaction.commit_seq))?;
    transaction.id = id.into_string();
    Ok(Replayed {
        store: inner.replayed.artifact_store.clone(),
        response: response(transaction, reclaimed, Vec::new(), 0),
        work,
    })
}
fn finish_held_replay(
    replayed: Replayed,
    claims: Vec<PreparedEncryptedArtifactReclamation<'_>>,
    metrics: &super::reclamation_metrics::EncryptedReclamationMetrics,
    grace: u64,
) -> IndexReclaimResponse {
    let physical = replayed.work.reconcile_with_claims(&replayed.store, claims);
    physical::finish(&replayed.store, metrics, replayed.response, physical, grace)
}
fn finish_replay(
    replayed: Replayed,
    metrics: &super::reclamation_metrics::EncryptedReclamationMetrics,
    grace: u64,
) -> IndexReclaimResponse {
    let physical = replayed.work.reconcile(&replayed.store);
    physical::finish(&replayed.store, metrics, replayed.response, physical, grace)
}
fn response(
    transaction: ManagedWriteResponse,
    reclaimed_generations: Vec<u64>,
    leased_generations: Vec<u64>,
    retained_by_policy: usize,
) -> IndexReclaimResponse {
    IndexReclaimResponse {
        transaction,
        reclaimed_generations,
        leased_generations,
        retained_by_policy,
        physical_pending: 0,
        quarantined_bytes: 0,
        quarantine_purged: 0,
        purged_bytes: 0,
    }
}

fn validate_policy(request: &IndexReclaimRequest) -> Result<()> {
    if request.retain_retired_generations > 64
        || request.max_reclaims == 0
        || request.max_reclaims > 256
        || !(3_600..=31_536_000).contains(&request.quarantine_grace_seconds)
    {
        Err(Error::InvalidInput(
            "index reclamation policy is outside allowed bounds".into(),
        ))
    } else {
        Ok(())
    }
}

fn reclamation_io_bytes(count: usize) -> Result<u64> {
    u64::try_from(count)
        .ok()
        .and_then(|count| {
            count.checked_mul(cognivium_index_artifact_local::MAX_MANIFEST_BYTES as u64 + 1)
        })
        .ok_or_else(|| Error::InvalidInput("encrypted reclamation I/O work overflows".into()))
}

fn bounded_vec<T>(count: usize, kind: &str) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| Error::Backpressure {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: format!("encrypted reclamation {kind} collection allocation failed"),
        })?;
    if values.capacity() > count {
        return Err(Error::Backpressure {
            code: "RECLAMATION_MEMORY_SIZE".into(),
            message: format!("encrypted reclamation {kind} collection exceeded its admission"),
        });
    }
    Ok(values)
}

fn validate_bound_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err(Error::Corruption {
            offset: 0,
            reason: "encrypted reclamation catalog digest is not canonical blake3".into(),
        })
    }
}

fn reclaimed_by_commit(
    state: &crate::engine::State,
    index_id: &IndexId,
    commit_seq: CommitSeq,
) -> Result<Vec<u64>> {
    let mut reclaimed = bounded_vec(256, "replay")?;
    state
        .catalog
        .index_catalog
        .visit_index_generations_reverse(index_id, |record| -> Result<()> {
            if record.reclaimed_at == Some(commit_seq) {
                if reclaimed.len() == 256 {
                    return Err(Error::Corruption {
                        offset: 0,
                        reason: "encrypted reclamation replay exceeds its durable bound".into(),
                    });
                }
                reclaimed.push(record.descriptor.generation.0);
            }
            Ok(())
        })
        .map_err(index_error)??;
    reclaimed.sort_unstable();
    Ok(reclaimed)
}

fn durable_record(
    tenant: &str,
    idempotency_key: &str,
    request_digest: String,
    reclamation: Reclamation,
) -> DurableRecord {
    let timestamp = crate::engine::now_millis();
    let index_id = reclamation.index_id.as_str().to_owned();
    let commit_seq = reclamation.commit_seq.0;
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq,
        committed_at: timestamp,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: Some(request_digest),
        hook_stamp: None,
        operation: IntegrationOperation::ReclaimIndexGenerations { reclamation },
        audit: AuditEvent {
            id: crate::engine::resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "index.generation.reclaim".into(),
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
            event_type: "index.generation.reclaimed".into(),
            aggregate_id: index_id,
            commit_seq,
            created_at: timestamp,
            hook: None,
        }),
    }))
}
