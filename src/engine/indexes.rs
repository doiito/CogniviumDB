use super::*;

pub(in crate::engine) mod artifact_open;
pub(in crate::engine) mod authority_external_source;
mod build_projection;
pub(in crate::engine) mod encrypted_active;
pub(in crate::engine) mod encrypted_build;
pub(in crate::engine) mod external_source;
pub(in crate::engine) mod generation_metadata;
mod graph_analytics;
mod memory;
mod rebuild_state;
#[path = "indexes/learned_sparse.rs"]
pub(super) mod sparse_generation;
mod sync;

use artifact_open::{PersistentOpenFailure, open_persistent_generation};
use external_source::EngineExternalDeltaSource;
pub(in crate::engine) use memory::MemoryIndexAttempt;
pub(in crate::engine) use memory::build_memory_fallback;
use memory::memory_index_delta;
pub(in crate::engine) use memory::{
    GovernedMemorySeedAttempt, GovernedMemorySeedKind, GovernedMemorySeedPlan,
    plan_governed_memory_seed,
};
use sync::sync_indexes;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IndexStartupMode {
    WritableRecovery,
    ImmutableReplica,
}

impl Database {
    pub fn graph_analytics(
        &self,
        tenant: &str,
        request: &GraphAnalyticsReadRequest,
    ) -> Result<GraphAnalyticsResponse> {
        if request.maximum_io_bytes == 0 || request.maximum_io_bytes > 256 * 1024 * 1024 * 1024 {
            return Err(Error::InvalidInput(
                "graph analytics maximum_io_bytes must be within 1 byte..256 GiB".into(),
            ));
        }
        let tenant = TenantId::parse(tenant).map_err(index_error)?;
        let index = self
            .claim_graph_analytics_index
            .read()
            .map_err(lock_error)?
            .clone()
            .ok_or_else(|| Error::Conflict("graph analytics has no active generation".into()))?;
        let index_id = IndexId::parse("claim-graph-analytics").map_err(index_error)?;
        let active = self
            .state
            .read()
            .map_err(lock_error)?
            .catalog
            .index_catalog
            .active(&index_id)
            .map_err(index_error)?
            .ok_or_else(|| Error::Conflict("graph analytics has no active generation".into()))?;
        if active.descriptor.generation != index.descriptor().generation {
            return Err(Error::Conflict(
                "graph analytics runtime and catalog generations differ".into(),
            ));
        }
        let query = GraphAnalyticsQuery {
            tenant,
            job_id: request.job_id.clone(),
            offset: request.offset,
            limit: request.limit,
            expected_source_snapshot: request.expected_source_snapshot.map(CommitSeq),
        };
        let mut budget = ResourceBudget::new(
            usize::try_from(request.limit).unwrap_or(usize::MAX),
            request.maximum_io_bytes,
            Deadline::after(Duration::from_secs(30)),
        );
        index
            .graph_analytics(&query, &mut budget)
            .map_err(index_error)
    }

    pub fn build_index_generation(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<ManagedWriteResponse> {
        self.build_index_generation_inner(tenant, idempotency_key, request)
    }

    fn build_index_generation_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        let request_digest = index_request_digest(b"build", &request.index_id, request)?;
        if let Some(response) =
            self.integration_replay_for_request(tenant, idempotency_key, &request_digest)?
        {
            return Ok(response);
        }
        let index_id = IndexId::parse(&request.index_id).map_err(index_error)?;
        let provider_id = ProviderId::parse(&request.provider).map_err(index_error)?;
        let domain = index_domain(&index_id, &provider_id)?;
        let provider = self
            .index_registry
            .provider(&provider_id)
            .map_err(index_error)?;
        let mut config_value = request.config.clone();
        if index_id.as_str() == "claim-graph-analytics" {
            let source_generation = self
                .claim_graph_index
                .read()
                .map_err(lock_error)?
                .descriptor()
                .generation
                .0;
            graph_analytics::bind_source_generation(
                &mut config_value,
                &provider_id,
                source_generation,
            )?;
        }
        let config = serde_json::to_vec(&config_value)?;
        let config_digest = provider.validate(&config).map_err(index_error)?;
        let state = self.state.read().map_err(lock_error)?;
        let generation = state
            .catalog
            .index_catalog
            .next_generation(&index_id)
            .map_err(index_error)?;
        let commit_seq = next_sequence(&state)?;
        let format = provider.preferred_format();
        let descriptor = IndexDescriptor {
            id: index_id.clone(),
            provider: provider_id,
            domain,
            capabilities: provider
                .capabilities_for_format(format)
                .map_err(index_error)?,
            format,
            generation,
            config_digest,
        };
        let services = GenerationBuildServices {
            registry: &self.index_registry,
            index_memory: &self.index_memory,
            artifact_store: &self.artifact_store,
            learned_sparse_runtime: self.learned_sparse_runtime.as_ref(),
        };
        let prepared = prepare_index_generation(
            &state,
            &services,
            provider.as_ref(),
            descriptor.clone(),
            &config,
        )?;
        let mut cleanup = None;
        let (index, artifact) = match prepared {
            PreparedIndexGeneration::NonPersistent(index) => (index, None),
            PreparedIndexGeneration::Published {
                key,
                manifest_digest,
                artifact,
                quarantine,
            } => {
                cleanup = Some(quarantine);
                #[cfg(test)]
                super::index_artifact_memory_tests::after_publication(
                    self.artifact_store.load_memory_budget(),
                );
                let reopened = match open_published_generation(
                    &self.artifact_store,
                    &self.index_memory,
                    provider.as_ref(),
                    descriptor.clone(),
                    &config,
                    &key,
                    &manifest_digest,
                ) {
                    Ok(index) => index,
                    Err(error) => {
                        let reason =
                            if matches!(error.code.as_str(), "INDEX_MEMORY" | "ARTIFACT_MEMORY") {
                                "post-publish index memory admission failed"
                            } else {
                                "post-publish index open or verify failed"
                            };
                        self.quarantine_prepared_artifact(
                            cleanup.take().expect("published cleanup"),
                            reason,
                        );
                        return Err(index_error(error));
                    }
                };
                self.metrics
                    .index_artifact_opens
                    .fetch_add(1, Ordering::Relaxed);
                (reopened, Some(*artifact))
            }
        };
        let ready = if index_id.as_str() == "claim-sparse" {
            sparse_generation::validate_ready_generation(
                self.learned_sparse_runtime.as_ref(),
                index.as_ref(),
                &config,
                CommitSeq(commit_seq),
            )
        } else {
            index
                .apply(&[noop_index_delta(commit_seq)?])
                .and_then(|_| index.verify())
                .map_err(index_error)
        };
        if let Err(error) = ready {
            drop(index);
            if let Some(cleanup) = cleanup.take() {
                self.quarantine_prepared_artifact(
                    cleanup,
                    "post-publish catch-up or verification failed",
                );
            }
            return Err(error);
        }
        let record = GenerationRecord {
            descriptor,
            provider_config: config,
            state: LifecycleState::Ready,
            target_seq: CommitSeq(commit_seq),
            watermark: index.watermark(),
            artifact,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        };
        drop(state);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), generation), index);
        let result = self.commit_integration_with_request_digest(
            tenant,
            idempotency_key,
            request_digest,
            IntegrationOperation::PublishIndexGeneration { generation: record },
            "index.generation.build",
            "index.generation.ready",
            index_id.as_str(),
            generation.0,
        );
        if result.is_err() {
            self.retained_indexes
                .lock()
                .map_err(lock_error)?
                .remove(&(index_id, generation));
            if let Some(cleanup) = cleanup.take() {
                self.quarantine_prepared_artifact(cleanup, "catalog commit failed");
            }
        }
        result
    }

    pub fn activate_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexActivationRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        let request_digest = index_request_digest(b"activate", index_id, request)?;
        if let Some(response) =
            self.integration_replay_for_request(tenant, idempotency_key, &request_digest)?
        {
            return Ok(response);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        let generation = Generation(request.generation);
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .catalog
            .index_catalog
            .active(&index_id)
            .map_err(index_error)?
            .map(|record| record.descriptor.generation);
        let expected_matches = if active.is_none() {
            matches!(request.expected_active_generation, None | Some(1))
        } else {
            active.map(|value| value.0) == request.expected_active_generation
        };
        if !expected_matches {
            return Err(Error::Conflict("active index generation changed".into()));
        }
        let target = state
            .catalog
            .index_catalog
            .get(&index_id, generation)
            .map_err(index_error)?
            .filter(|record| record.state == LifecycleState::Ready)
            .ok_or_else(|| Error::Conflict("target index generation is not ready".into()))?;
        let commit_seq = next_sequence(&state)?;
        let index = self.index_handle_or_rebuild(&state, &target)?;
        self.prepare_index_catalog_commit(&state, &target, index.as_ref(), CommitSeq(commit_seq))?;
        drop(state);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), generation), index.clone());
        let activation = IndexActivation {
            index_id: index_id.clone(),
            previous: active,
            current: generation,
            commit_seq: CommitSeq(commit_seq),
        };
        let response = self.commit_integration_with_request_digest(
            tenant,
            idempotency_key,
            request_digest,
            IntegrationOperation::ActivateIndexGeneration { activation },
            "index.generation.activate",
            "index.generation.activated",
            index_id.as_str(),
            generation.0,
        );
        if response.is_err() {
            // The target was intentionally advanced to the catalog commit
            // before WAL publication so the post-commit synchronizer can
            // recognize and skip it. A failed catalog commit cannot rewind a
            // mutable handle; discard it so a retry reopens the immutable
            // artifact at its durable watermark.
            self.retained_indexes
                .lock()
                .map_err(lock_error)?
                .remove(&(index_id.clone(), generation));
        }
        let response = response?;
        self.complete_index_activation(&index_id, index, response.commit_seq)?;
        Ok(response)
    }

    pub fn rollback_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexRollbackRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        let request_digest = index_request_digest(b"rollback", index_id, request)?;
        if let Some(response) =
            self.integration_replay_for_request(tenant, idempotency_key, &request_digest)?
        {
            return Ok(response);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        let target_generation = Generation(request.target_generation);
        let expected_active = Generation(request.expected_active_generation);
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .catalog
            .index_catalog
            .active(&index_id)
            .map_err(index_error)?
            .map(|record| record.descriptor.generation);
        if active != Some(expected_active) {
            return Err(Error::Conflict("active index generation changed".into()));
        }
        let target = state
            .catalog
            .index_catalog
            .get(&index_id, target_generation)
            .map_err(index_error)?
            .filter(|record| record.state == LifecycleState::Retired)
            .ok_or_else(|| Error::Conflict("rollback generation is not retained".into()))?;
        let commit_seq = next_sequence(&state)?;
        let index = self.index_handle_or_rebuild(&state, &target)?;
        self.prepare_index_catalog_commit(&state, &target, index.as_ref(), CommitSeq(commit_seq))?;
        drop(state);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), target_generation), index.clone());
        let activation = IndexActivation {
            index_id: index_id.clone(),
            previous: Some(expected_active),
            current: target_generation,
            commit_seq: CommitSeq(commit_seq),
        };
        let response = self.commit_integration_with_request_digest(
            tenant,
            idempotency_key,
            request_digest,
            IntegrationOperation::RollbackIndexGeneration { activation },
            "index.generation.rollback",
            "index.generation.rolled_back",
            index_id.as_str(),
            target_generation.0,
        );
        if response.is_err() {
            self.retained_indexes
                .lock()
                .map_err(lock_error)?
                .remove(&(index_id.clone(), target_generation));
        }
        let response = response?;
        self.complete_index_activation(&index_id, index, response.commit_seq)?;
        Ok(response)
    }

    pub fn reclaim_index_generations(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexReclaimRequest,
    ) -> Result<IndexReclaimResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        if request.retain_retired_generations > 64
            || request.max_reclaims == 0
            || request.max_reclaims > 256
            || !(3_600..=31_536_000).contains(&request.quarantine_grace_seconds)
        {
            return Err(Error::InvalidInput(
                "index reclamation policy is outside allowed bounds".into(),
            ));
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        if !matches!(
            index_id.as_str(),
            "claim-current"
                | "claim-fulltext"
                | "claim-vector"
                | "claim-sparse"
                | "claim-graph"
                | "claim-graph-analytics"
                | "resource-current"
                | "memory-fulltext"
                | "memory-temporal"
        ) {
            return Err(Error::InvalidInput("unknown logical index".into()));
        }
        let _commit_guard = self.lock_commit()?;
        let request_digest = index_request_digest(b"reclaim", index_id.as_str(), request)?;
        if let Some(transaction) =
            self.integration_replay_for_request(tenant, idempotency_key, &request_digest)?
        {
            let reclaimed_generations = self
                .state
                .read()
                .map_err(lock_error)?
                .catalog
                .index_catalog
                .records(&index_id)
                .map_err(index_error)?
                .into_iter()
                .filter(|record| record.reclaimed_at == Some(CommitSeq(transaction.commit_seq)))
                .map(|record| record.descriptor.generation.0)
                .collect();
            return self.finish_index_reclamation(
                transaction,
                &index_id,
                reclaimed_generations,
                Vec::new(),
                0,
                request.quarantine_grace_seconds,
                None,
            );
        }

        let state = self.state.read().map_err(lock_error)?;
        let mut retired = state
            .catalog
            .index_catalog
            .records(&index_id)
            .map_err(index_error)?
            .into_iter()
            .filter(|record| record.state == LifecycleState::Retired)
            .collect::<Vec<_>>();
        retired.sort_by_key(|left| std::cmp::Reverse(left.descriptor.generation));
        let mut retained_by_policy = retired.len().min(request.retain_retired_generations);
        let mut eligible = Vec::new();
        let mut leased = Vec::new();
        let handles = self.retained_indexes.lock().map_err(lock_error)?;
        let frozen = self.frozen_claim_indexes.lock().map_err(lock_error)?;
        let hybrid = self.frozen_hybrid_claims.lock().map_err(lock_error)?;
        for record in retired.into_iter().skip(request.retain_retired_generations) {
            let retired_at = record
                .retired_at
                .ok_or_else(|| corrupt_message("retired index generation has no retirement"))?;
            if state.commit_seq.saturating_sub(retired_at.0) < request.minimum_retired_commits
                || eligible.len() >= request.max_reclaims
            {
                retained_by_policy = retained_by_policy.saturating_add(1);
                continue;
            }
            let key = (index_id.clone(), record.descriptor.generation);
            if handles
                .get(&key)
                .is_some_and(|handle| Arc::strong_count(handle) > 1)
                || hybrid.pinned(index_id.as_str(), record.descriptor.generation.0)
                || frozen
                    .get(&key)
                    .is_some_and(|handle| handle.strong_count() > 0)
            {
                leased.push(record.descriptor.generation.0);
            } else {
                eligible.push(record.descriptor.generation);
            }
        }
        drop(hybrid);
        drop(frozen);
        drop(handles);
        let commit_seq = next_sequence(&state)?;
        drop(state);
        // Durable apply returns canonical ascending order. Do not append a
        // descending policy selection and only discover the mismatch afterward.
        eligible.sort_unstable();
        let reclamation = IndexReclamation {
            index_id: index_id.clone(),
            generations: eligible.clone(),
            commit_seq: CommitSeq(commit_seq),
        };
        let (transaction, physical_report) = self.commit_integration_with_reclamation_receipt(
            tenant,
            idempotency_key,
            request_digest,
            IntegrationOperation::ReclaimIndexGenerations { reclamation },
            "index.generation.reclaim",
            "index.generation.reclaimed",
            index_id.as_str(),
            u64::try_from(eligible.len()).unwrap_or(u64::MAX),
        )?;
        let reclaimed_generations = eligible.iter().map(|value| value.0).collect::<Vec<_>>();
        let mut handles = self.retained_indexes.lock().map_err(lock_error)?;
        for generation in &eligible {
            handles.remove(&(index_id.clone(), *generation));
        }
        drop(handles);
        self.metrics.index_generations_reclaimed.fetch_add(
            u64::try_from(eligible.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.metrics.index_reclaim_lease_skips.fetch_add(
            u64::try_from(leased.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.finish_index_reclamation(
            transaction,
            &index_id,
            reclaimed_generations,
            leased,
            retained_by_policy,
            request.quarantine_grace_seconds,
            Some(physical_report),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn finish_index_reclamation(
        &self,
        transaction: ManagedWriteResponse,
        index_id: &IndexId,
        reclaimed_generations: Vec<u64>,
        leased_generations: Vec<u64>,
        retained_by_policy: usize,
        quarantine_grace_seconds: u64,
        initial: Option<ArtifactReconcileReport>,
    ) -> Result<IndexReclaimResponse> {
        let mut reconciliation = self.recover_scoped_index_debt(
            index_id,
            initial.as_ref().map(|_| CommitSeq(transaction.commit_seq)),
        )?;
        self.metrics
            .index_artifact_quarantines
            .fetch_add(reconciliation.quarantined, Ordering::Relaxed);
        self.metrics
            .index_artifact_physical_pending
            .fetch_add(reconciliation.physical_pending, Ordering::Relaxed);
        // Fresh receipts have already updated metrics in the common batch.
        // Their members were excluded above, including failed quarantine debt.
        if let Some(initial) = initial {
            reconciliation.quarantined = reconciliation
                .quarantined
                .saturating_add(initial.quarantined);
            reconciliation.quarantined_bytes = reconciliation
                .quarantined_bytes
                .saturating_add(initial.quarantined_bytes);
            reconciliation.physical_pending = reconciliation
                .physical_pending
                .saturating_add(initial.physical_pending);
        }
        let now = u64::try_from(now_millis()).unwrap_or(0);
        let before = now.saturating_sub(quarantine_grace_seconds.saturating_mul(1_000));
        let (quarantine_purged, purged_bytes, sweep_pending) = self
            .artifact_store
            .sweep_quarantine(before, 256)
            .map_or((0, 0, 1_usize), |report| {
                (report.purged, report.purged_bytes, 0)
            });
        if sweep_pending > 0 {
            self.metrics
                .index_artifact_physical_pending
                .fetch_add(1, Ordering::Relaxed);
        }
        self.metrics
            .index_quarantine_purged
            .fetch_add(u64::from(quarantine_purged), Ordering::Relaxed);
        self.metrics
            .index_quarantine_purged_bytes
            .fetch_add(purged_bytes, Ordering::Relaxed);
        Ok(IndexReclaimResponse {
            transaction,
            reclaimed_generations,
            leased_generations,
            retained_by_policy,
            physical_pending: usize::try_from(reconciliation.physical_pending)
                .unwrap_or(usize::MAX)
                .saturating_add(sweep_pending),
            quarantined_bytes: reconciliation.quarantined_bytes,
            quarantine_purged,
            purged_bytes,
        })
    }

    pub fn index_generations(&self, tenant: &str, index_id: &str) -> Result<Vec<GenerationRecord>> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        self.state
            .read()
            .map_err(lock_error)?
            .catalog
            .index_catalog
            .records(&index_id)
            .map_err(index_error)
    }

    pub fn index_health(&self, tenant: &str) -> Result<Vec<IndexHealthRecord>> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        let state = self.state.read().map_err(lock_error)?;
        let queue = self.rebuild_queue.lock().map_err(lock_error)?.clone();
        let mut runtime = vec![
            (
                "claim-fulltext",
                self.claim_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "claim-vector",
                self.claim_vector_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "claim-graph",
                self.claim_graph_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "resource-current",
                self.resource_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "memory-fulltext",
                self.memory_fulltext_index
                    .read()
                    .map_err(lock_error)?
                    .clone(),
            ),
            (
                "memory-temporal",
                self.memory_temporal_index
                    .read()
                    .map_err(lock_error)?
                    .clone(),
            ),
        ];
        if let Some(index) = self
            .claim_graph_analytics_index
            .read()
            .map_err(lock_error)?
            .clone()
        {
            runtime.push(("claim-graph-analytics", index));
        }
        if let Some(index) = self.claim_sparse_index.read().map_err(lock_error)?.clone() {
            runtime.push(("claim-sparse", index));
        }
        let mut health = runtime
            .into_iter()
            .map(|(name, runtime)| {
                let index_id = IndexId::parse(name).map_err(index_error)?;
                let catalog = state
                    .catalog
                    .index_catalog
                    .active(&index_id)
                    .map_err(index_error)?;
                let pending = queue.get(&index_id);
                Ok(IndexHealthRecord {
                    index_id: name.into(),
                    status: pending.map_or(IndexHealthStatus::Healthy, |value| value.status),
                    runtime_generation: runtime.descriptor().generation.0,
                    runtime_watermark: runtime.watermark().delta_seq.0,
                    catalog_generation: catalog
                        .as_ref()
                        .map(|record| record.descriptor.generation.0),
                    catalog_watermark: catalog.as_ref().map(|record| record.watermark.delta_seq.0),
                    reason_code: pending.map(|value| value.reason_code.clone()),
                    trigger_seq: pending.map(|value| value.trigger_seq),
                    attempts: pending.map_or(0, |value| value.attempts),
                    next_retry_at: pending.map(|value| value.next_retry_at),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for (index_id, pending) in &queue {
            if health
                .iter()
                .any(|record| record.index_id == index_id.as_str())
            {
                continue;
            }
            let catalog = state
                .catalog
                .index_catalog
                .active(index_id)
                .map_err(index_error)?;
            health.push(IndexHealthRecord {
                index_id: index_id.as_str().into(),
                status: pending.status,
                runtime_generation: 0,
                runtime_watermark: 0,
                catalog_generation: catalog
                    .as_ref()
                    .map(|record| record.descriptor.generation.0),
                catalog_watermark: catalog.as_ref().map(|record| record.watermark.delta_seq.0),
                reason_code: Some(pending.reason_code.clone()),
                trigger_seq: Some(pending.trigger_seq),
                attempts: pending.attempts,
                next_retry_at: Some(pending.next_retry_at),
            });
        }
        health.sort_by(|left, right| left.index_id.cmp(&right.index_id));
        Ok(health)
    }

    pub fn run_index_maintenance(&self, tenant: &str) -> Result<IndexMaintenanceResponse> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        // Debt recovery continues even when no rebuild task is queued.
        self.recover_artifact_debt_window()?;
        self.run_artifact_purge_window()?;
        let pending = {
            // Admit queue changes under the same gate, then release it before
            // build/activate acquire their own commit capabilities.
            let _commit_guard = self.lock_commit()?;
            let mut queue = self.rebuild_queue.lock().map_err(lock_error)?;
            let now = now_millis();
            let Some(index_id) = queue
                .iter()
                .find(|(_, pending)| {
                    pending.status == IndexHealthStatus::RebuildPending
                        && pending.next_retry_at <= now
                })
                .map(|(index_id, _)| index_id.clone())
            else {
                return Ok(IndexMaintenanceResponse {
                    attempted: false,
                    index_id: None,
                    previous_generation: None,
                    current_generation: None,
                    success: true,
                    reason_code: None,
                });
            };
            let pending = queue
                .get_mut(&index_id)
                .expect("selected queue item exists");
            pending.status = IndexHealthStatus::Rebuilding;
            pending.attempts = pending.attempts.saturating_add(1);
            (index_id, pending.clone())
        };
        self.metrics
            .index_rebuild_attempts
            .fetch_add(1, Ordering::Relaxed);
        let (index_id, pending) = pending;
        let prepared = (|| -> Result<(Generation, Generation)> {
            let state = self.state.read().map_err(lock_error)?;
            let active = state
                .catalog
                .index_catalog
                .active(&index_id)
                .map_err(index_error)?
                .ok_or_else(|| Error::Conflict("rebuild target has no active generation".into()))?;
            let active_generation = active.descriptor.generation;
            if active_generation != pending.generation {
                return Err(Error::Conflict(
                    "rebuild task belongs to a replaced generation".into(),
                ));
            }
            let ready = state
                .catalog
                .index_catalog
                .records(&index_id)
                .map_err(index_error)?
                .into_iter()
                .filter(|record| {
                    record.state == LifecycleState::Ready
                        && record.descriptor.generation > active_generation
                        && record.descriptor.provider == active.descriptor.provider
                        && record.provider_config == active.provider_config
                })
                .max_by_key(|record| record.descriptor.generation);
            drop(state);
            let target = if let Some(ready) = ready {
                ready.descriptor.generation
            } else {
                let config = serde_json::from_slice(&active.provider_config)?;
                let response = self.build_index_generation(
                    "system",
                    &format!(
                        "auto-index/{}/{}/{}/build",
                        index_id.as_str(),
                        active_generation.0,
                        pending.trigger_seq
                    ),
                    &IndexBuildRequest {
                        index_id: index_id.as_str().into(),
                        provider: active.descriptor.provider.as_str().into(),
                        config,
                    },
                )?;
                Generation(response.version)
            };
            self.activate_index_generation(
                "system",
                index_id.as_str(),
                &format!(
                    "auto-index/{}/{}/{}/activate/{}",
                    index_id.as_str(),
                    active_generation.0,
                    pending.trigger_seq,
                    target.0
                ),
                &IndexActivationRequest {
                    generation: target.0,
                    expected_active_generation: Some(active_generation.0),
                },
            )?;
            Ok((active_generation, target))
        })();
        match prepared {
            Ok((previous, current)) => {
                // Activation reconciled its own generation under the commit gate.
                // A later write may already have queued a different task; do not erase it.
                self.metrics
                    .index_rebuild_successes
                    .fetch_add(1, Ordering::Relaxed);
                Ok(IndexMaintenanceResponse {
                    attempted: true,
                    index_id: Some(index_id.as_str().into()),
                    previous_generation: Some(previous.0),
                    current_generation: Some(current.0),
                    success: true,
                    reason_code: None,
                })
            }
            Err(error) => {
                let reason = maintenance_error_code(&error).to_owned();
                if let Some(item) = self
                    .rebuild_queue
                    .lock()
                    .map_err(lock_error)?
                    .get_mut(&index_id)
                    .filter(|item| item.is_current_attempt(&pending))
                {
                    item.reason_code.clone_from(&reason);
                    item.status = if matches!(
                        error,
                        Error::InvalidInput(_) | Error::RecoveryRequired { .. }
                    ) {
                        IndexHealthStatus::Blocked
                    } else {
                        IndexHealthStatus::RebuildPending
                    };
                    let exponent = item.attempts.min(8);
                    let delay = 1_000_i64.saturating_mul(1_i64 << exponent);
                    item.next_retry_at = now_millis().saturating_add(delay.min(300_000));
                }
                self.metrics
                    .index_rebuild_failures
                    .fetch_add(1, Ordering::Relaxed);
                if matches!(error, Error::RecoveryRequired { .. }) {
                    return Err(error);
                }
                Ok(IndexMaintenanceResponse {
                    attempted: true,
                    index_id: Some(index_id.as_str().into()),
                    previous_generation: None,
                    current_generation: None,
                    success: false,
                    reason_code: Some(reason),
                })
            }
        }
    }

    pub(super) fn index_handle_or_rebuild(
        &self,
        state: &State,
        generation: &GenerationRecord,
    ) -> Result<Arc<dyn MutableIndex>> {
        let key = (
            generation.descriptor.id.clone(),
            generation.descriptor.generation,
        );
        if let Some(index) = self
            .retained_indexes
            .lock()
            .map_err(lock_error)?
            .get(&key)
            .cloned()
            && index.watermark().delta_seq >= CommitSeq(state.commit_seq)
            && index.verify().is_ok()
        {
            return Ok(index);
        }
        if generation.artifact.is_some() {
            match open_persistent_generation(
                state,
                &self.index_registry,
                &self.artifact_store,
                &self.index_memory,
                generation,
                self.learned_sparse_runtime.as_ref(),
            ) {
                Ok(index) => {
                    self.metrics
                        .index_artifact_opens
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(index);
                }
                Err(failure) if failure.is_memory_pressure() => {
                    return Err(failure.into_error());
                }
                Err(failure) => {
                    self.metrics
                        .index_artifact_fallbacks
                        .fetch_add(1, Ordering::Relaxed);
                    if failure.should_quarantine() {
                        let key = ArtifactKey {
                            index_id: generation.descriptor.id.clone(),
                            generation: generation.descriptor.generation,
                        };
                        self.quarantine_artifact(&key, "activation artifact verification failed");
                    }
                    return Err(failure.into_error());
                }
            }
        }
        let output = build_shadow_index(
            state,
            &self.index_registry,
            &self.index_memory,
            generation.descriptor.clone(),
            &generation.provider_config,
        )?;
        output
            .into_ephemeral()
            .map(|(index, _)| index)
            .map_err(index_error)
    }

    fn prepare_index_catalog_commit(
        &self,
        state: &State,
        generation: &GenerationRecord,
        index: &dyn MutableIndex,
        commit_seq: CommitSeq,
    ) -> Result<()> {
        prepare_index_catalog_transition(
            state,
            generation,
            index,
            commit_seq,
            self.learned_sparse_runtime.as_ref(),
        )
    }

    pub(super) fn set_active_index(
        &self,
        index_id: &IndexId,
        index: Arc<dyn MutableIndex>,
    ) -> Result<()> {
        match index_id.as_str() {
            "claim-current" => {
                *self.claim_index.write().map_err(lock_error)? = index.clone();
                *self.claim_vector_index.write().map_err(lock_error)? = index;
            }
            "claim-fulltext" => *self.claim_index.write().map_err(lock_error)? = index,
            "claim-vector" => *self.claim_vector_index.write().map_err(lock_error)? = index,
            "claim-sparse" => *self.claim_sparse_index.write().map_err(lock_error)? = Some(index),
            "claim-graph" => *self.claim_graph_index.write().map_err(lock_error)? = index,
            "claim-graph-analytics" => {
                *self
                    .claim_graph_analytics_index
                    .write()
                    .map_err(lock_error)? = Some(index)
            }
            "resource-current" => *self.resource_index.write().map_err(lock_error)? = index,
            "memory-fulltext" => *self.memory_fulltext_index.write().map_err(lock_error)? = index,
            "memory-temporal" => *self.memory_temporal_index.write().map_err(lock_error)? = index,
            _ => return Err(Error::InvalidInput("unknown logical index".into())),
        }
        Ok(())
    }

    pub(super) fn quarantine_artifact(&self, key: &ArtifactKey, reason: &str) {
        if self.artifact_store.quarantine(key, reason).is_ok() {
            self.metrics
                .index_artifact_quarantines
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn quarantine_prepared_artifact(
        &self,
        cleanup: Box<dyn cognivium_index_api::ArtifactQuarantinePreparation + '_>,
        reason: &str,
    ) {
        if cleanup.quarantine(reason).is_ok() {
            self.metrics
                .index_artifact_quarantines
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics
                .index_artifact_physical_pending
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn synchronize_indexes_after_commit(&self, state: &State, seq: u64) -> Result<()> {
        claim_fields::directory::warm(self, state);
        if let Err(error) = query::ordered_identity::synchronize(
            self.ordered_identities.as_ref(),
            &self.config.ordered_identity_provider,
            state,
            seq,
        ) {
            if !error.retryable {
                return Err(query::ordered_identity::index_error(error));
            }
            let _ = self.metrics.ordered_identity_sync_failures.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current| Some(current.saturating_add(1)),
            );
        }
        if let Err(error) = query::ordered_identity::synchronize_relationship_targets(
            self.ordered_identities.as_ref(),
            &self.config.ordered_identity_provider,
            state,
            seq,
        ) {
            if !error.retryable {
                return Err(query::ordered_identity::index_error(error));
            }
            let _ = self
                .metrics
                .ordered_relationship_target_sync_failures
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_add(1))
                });
        }
        let failures = sync_indexes(
            &self.retained_indexes,
            state,
            seq,
            self.learned_sparse_runtime.as_ref(),
        )?;
        if failures.is_empty() {
            return Ok(());
        }
        self.metrics.index_sync_failures.fetch_add(
            u64::try_from(failures.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let mut fallback_indexes = Vec::new();
        {
            let mut handles = self.retained_indexes.lock().map_err(lock_error)?;
            for failure in &failures {
                if matches!(
                    failure.index_id.as_str(),
                    "claim-fulltext"
                        | "claim-vector"
                        | "claim-sparse"
                        | "claim-graph"
                        | "memory-fulltext"
                        | "memory-temporal"
                ) {
                    handles.remove(&(failure.index_id.clone(), failure.generation));
                }
            }
        }
        for failure in failures {
            let is_active = state
                .catalog
                .index_catalog
                .active(&failure.index_id)
                .map_err(index_error)?
                .is_some_and(|record| record.descriptor.generation == failure.generation);
            if !is_active {
                continue;
            }
            if !matches!(
                failure.index_id.as_str(),
                "claim-fulltext"
                    | "claim-vector"
                    | "claim-sparse"
                    | "claim-graph"
                    | "claim-graph-analytics"
                    | "memory-fulltext"
                    | "memory-temporal"
            ) {
                return Err(Error::Conflict(format!(
                    "authoritative index {} failed to synchronize",
                    failure.index_id.as_str()
                )));
            }
            fallback_indexes.push((failure.index_id.clone(), failure.reason_code.clone()));
            let mut queue = self.rebuild_queue.lock().map_err(lock_error)?;
            let observed = PendingRebuild::observed(
                failure.generation,
                failure.trigger_seq,
                seq,
                failure.reason_code,
            );
            queue
                .entry(failure.index_id)
                .and_modify(|pending| pending.observe(&observed))
                .or_insert(observed);
        }
        let mut exact_fallbacks = 0_u64;
        for (index_id, _) in &fallback_indexes {
            if index_id.as_str() == "claim-graph-analytics" {
                continue;
            }
            if index_id.as_str() == "claim-sparse" {
                *self.claim_sparse_index.write().map_err(lock_error)? = None;
                continue;
            }
            let fallback = if index_id.as_str().starts_with("memory-") {
                build_memory_fallback(
                    state,
                    &self.index_registry,
                    &self.index_memory,
                    index_id.as_str(),
                )?
            } else {
                build_exact_claim_fallback(state, &self.index_registry, &self.index_memory)?
            };
            self.set_active_index(index_id, fallback)?;
            exact_fallbacks = exact_fallbacks.saturating_add(1);
        }
        self.metrics
            .index_exact_fallbacks
            .fetch_add(exact_fallbacks, Ordering::Relaxed);
        Ok(())
    }
}

pub(in crate::engine) fn open_published_generation(
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    provider: &dyn IndexProvider,
    descriptor: IndexDescriptor,
    provider_config: &[u8],
    key: &ArtifactKey,
    manifest_digest: &Digest,
) -> cognivium_common::Result<Arc<dyn MutableIndex>> {
    match provider.artifact_open_mode() {
        ArtifactOpenMode::Eager => {
            let artifact = artifact_store.open(key, manifest_digest)?;
            index_memory.open(provider, descriptor, provider_config, artifact)
        }
        ArtifactOpenMode::VerifiedRange => {
            let artifact = artifact_store.open_range(key, manifest_digest)?;
            index_memory.open_range(provider, descriptor, provider_config, artifact)
        }
    }
}

pub(in crate::engine) fn prepare_index_catalog_transition(
    state: &State,
    generation: &GenerationRecord,
    index: &dyn MutableIndex,
    commit_seq: CommitSeq,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> Result<()> {
    if generation.descriptor.id.as_str() == "claim-sparse" {
        let runtime = learned_sparse_runtime.ok_or_else(|| {
            Error::IncompatibleFormat(
                "claim-sparse activation requires its exact model runtime".into(),
            )
        })?;
        sparse_generation::prepare_catalog_commit(
            state,
            index,
            &generation.provider_config,
            runtime,
            commit_seq,
        )
    } else {
        index
            .apply(&[noop_index_delta(commit_seq.0)?])
            .and_then(|_| index.verify())
            .map_err(index_error)
    }
}

pub(super) fn build_exact_claim_fallback(
    state: &State,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
) -> Result<Arc<dyn MutableIndex>> {
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = registry.provider(&provider_id).map_err(index_error)?;
    let config = b"{}";
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-current").map_err(index_error)?,
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(config).map_err(index_error)?,
    };
    let output = build_shadow_index(state, registry, index_memory, descriptor, config)?;
    output
        .into_non_persistent()
        .map(|(index, _)| index)
        .map_err(index_error)
}

pub(in crate::engine) fn build_index_registry(
    paged_vector_resources: &PagedVectorResources,
    paged_fulltext_resources: &PagedFullTextResources,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> Result<Arc<IndexRegistry>> {
    let registry = Arc::new(IndexRegistry::default());
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = Arc::new(MemoryIndexProvider::new(provider_id.clone()));
    registry.register(provider.clone()).map_err(index_error)?;
    let graph_provider_id = ProviderId::parse("builtin.graph.csr-csc").map_err(index_error)?;
    let graph_provider = Arc::new(GraphIndexProvider::new(graph_provider_id.clone()));
    registry
        .register(graph_provider.clone())
        .map_err(index_error)?;
    graph_analytics::register(&registry).map_err(index_error)?;
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::standard(
                ProviderId::parse("builtin.analyzer.unicode").map_err(index_error)?,
            )
            .map_err(index_error)?,
        ))
        .map_err(index_error)?;
    registry
        .register(Arc::new(Bm25IndexProvider::new(
            ProviderId::parse("builtin.bm25").map_err(index_error)?,
            analyzers.clone(),
        )))
        .map_err(index_error)?;
    registry
        .register(Arc::new(PagedFullTextIndexProvider::new(
            ProviderId::parse("builtin.bm25.paged").map_err(index_error)?,
            analyzers,
            paged_fulltext_resources.clone(),
        )))
        .map_err(index_error)?;
    let vector_algorithms = Arc::new(VectorAlgorithmRegistry::default());
    vector_algorithms
        .register(Arc::new(DeterministicLayeredGraph::new(
            ProviderId::parse("builtin.vector.graph").map_err(index_error)?,
        )))
        .map_err(index_error)?;
    vector_algorithms
        .register(Arc::new(
            DeterministicLayeredGraph::stratified().map_err(index_error)?,
        ))
        .map_err(index_error)?;
    let vector_quantizers = VectorQuantizerRegistry::default();
    for quantizer in [
        Arc::new(PortableRaBitQ1::new())
            as Arc<dyn cognivium_index_api::quantization::VectorQuantizer>,
        Arc::new(PortableRaBitQ4::with_kernel_policy(
            RaBitQKernelPolicy::Auto,
        )),
        Arc::new(PortableRaBitQ7::with_kernel_policy(
            RaBitQKernelPolicy::Auto,
        )),
    ] {
        vector_quantizers.register(quantizer).map_err(index_error)?;
    }
    vector_quantizers
        .register(Arc::new(PortableFp16::new()))
        .map_err(index_error)?;
    vector_quantizers
        .register(Arc::new(PortableBf16::new()))
        .map_err(index_error)?;
    vector_quantizers
        .register(Arc::new(PortableSq8::new()))
        .map_err(index_error)?;
    register_product_whole_quantizers(&vector_quantizers).map_err(index_error)?;
    for (quantizer_id, algorithm_id) in [
        ("builtin.vector.rabitq1", "builtin.vector.graph-rabitq1"),
        ("builtin.vector.rabitq4", "builtin.vector.graph-rabitq4"),
        ("builtin.vector.rabitq7", "builtin.vector.graph-rabitq7"),
        ("builtin.vector.fp16", "builtin.vector.graph-fp16"),
        ("builtin.vector.bf16", "builtin.vector.graph-bf16"),
        ("builtin.vector.sq8", "builtin.vector.graph-sq8"),
        ("builtin.vector.pq8-d12", "builtin.vector.graph-pq8-d12"),
        (
            "builtin.vector.opq8-d12-b48",
            "builtin.vector.graph-opq8-d12-b48",
        ),
        ("builtin.vector.binary", "builtin.vector.graph-binary"),
    ] {
        vector_algorithms
            .register(Arc::new(QuantizedLayeredGraph::new(
                ProviderId::parse(algorithm_id).map_err(index_error)?,
                vector_quantizers
                    .quantizer(&ProviderId::parse(quantizer_id).map_err(index_error)?)
                    .map_err(index_error)?,
            )))
            .map_err(index_error)?;
    }
    registry
        .register(Arc::new(AnnIndexProvider::new(
            ProviderId::parse("builtin.ann").map_err(index_error)?,
            vector_algorithms,
        )))
        .map_err(index_error)?;
    registry
        .register(Arc::new(PagedVectorIndexProvider::new(
            ProviderId::parse("builtin.vector.paged-exact").map_err(index_error)?,
            paged_vector_resources.clone(),
        )))
        .map_err(index_error)?;
    if let Some(runtime) = learned_sparse_runtime {
        registry.register(runtime.provider()).map_err(index_error)?;
    }
    let scalar_provider_id = ProviderId::parse("builtin.scalar").map_err(index_error)?;
    registry
        .register(Arc::new(ScalarIndexProvider::new(scalar_provider_id)))
        .map_err(index_error)?;
    registry
        .register(Arc::new(PersistentScalarSnapshotProvider::default()))
        .map_err(index_error)?;
    Ok(registry)
}

pub(super) fn build_indexes(
    state: &State,
    artifact_store: &dyn ArtifactStore,
    index_memory: &IndexMemoryRuntime,
    paged_vector_resources: &PagedVectorResources,
    paged_fulltext_resources: &PagedFullTextResources,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    mode: IndexStartupMode,
) -> Result<BuiltIndexes> {
    let registry = build_index_registry(
        paged_vector_resources,
        paged_fulltext_resources,
        learned_sparse_runtime,
    )?;
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = registry.provider(&provider_id).map_err(index_error)?;
    let graph_provider_id = ProviderId::parse("builtin.graph.csr-csc").map_err(index_error)?;
    let graph_provider = registry.provider(&graph_provider_id).map_err(index_error)?;
    let claim_id = IndexId::parse("claim-current").map_err(index_error)?;
    let mut descriptor = IndexDescriptor {
        id: claim_id.clone(),
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    let mut provider_config = b"{}".to_vec();
    if let Some(active) = state
        .catalog
        .index_catalog
        .active(&claim_id)
        .map_err(index_error)?
    {
        validate_index_generation(&active)?;
        if mode == IndexStartupMode::ImmutableReplica && active.artifact.is_some() {
            return Err(corrupt_message(
                "immutable claim-current index has an unverified artifact binding",
            ));
        }
        descriptor = active.descriptor;
        provider_config = active.provider_config;
    }
    let claim_index =
        build_shadow_index(state, &registry, index_memory, descriptor, &provider_config)?
            .into_non_persistent()
            .map_err(index_error)?
            .0;
    let mut claim_text_index = claim_index.clone();
    let mut claim_vector_index = claim_index;
    let mut artifact_opens = 0_u64;
    let mut artifact_fallbacks = 0_u64;
    let mut artifact_quarantines = 0_u64;
    let mut pending_rebuilds = BTreeMap::new();

    let sparse_id = IndexId::parse("claim-sparse").map_err(index_error)?;
    let claim_sparse_index = if let Some(active) = state
        .catalog
        .index_catalog
        .active(&sparse_id)
        .map_err(index_error)?
    {
        validate_index_generation(&active)?;
        let runtime = learned_sparse_runtime.ok_or_else(|| {
            Error::IncompatibleFormat(
                "active claim-sparse generation requires its exact model runtime".into(),
            )
        })?;
        runtime.require_provider_config(&active.provider_config)?;
        match open_persistent_generation(
            state,
            &registry,
            artifact_store,
            index_memory,
            &active,
            Some(runtime),
        ) {
            Ok(index) => {
                artifact_opens = artifact_opens.saturating_add(1);
                Some(index)
            }
            Err(failure)
                if failure.is_memory_pressure()
                    || (mode == IndexStartupMode::ImmutableReplica
                        && !failure.permits_immutable_degradation()) =>
            {
                return Err(failure.into_error());
            }
            Err(failure) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                let reason_code = failure.reason_code().to_owned();
                pending_rebuilds.insert(
                    sparse_id.clone(),
                    PendingRebuild {
                        generation: active.descriptor.generation,
                        epoch: state.commit_seq,
                        trigger_seq: state.commit_seq,
                        reason_code,
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                if failure.should_quarantine() {
                    let key = ArtifactKey {
                        index_id: active.descriptor.id,
                        generation: active.descriptor.generation,
                    };
                    if artifact_store
                        .quarantine(&key, "startup artifact verification failed")
                        .is_ok()
                    {
                        artifact_quarantines = artifact_quarantines.saturating_add(1);
                    }
                }
                None
            }
        }
    } else {
        None
    };

    for (logical_id, target) in [
        ("claim-fulltext", &mut claim_text_index),
        ("claim-vector", &mut claim_vector_index),
    ] {
        let id = IndexId::parse(logical_id).map_err(index_error)?;
        let Some(active) = state
            .catalog
            .index_catalog
            .active(&id)
            .map_err(index_error)?
        else {
            continue;
        };
        validate_index_generation(&active)?;
        match open_persistent_generation(
            state,
            &registry,
            artifact_store,
            index_memory,
            &active,
            learned_sparse_runtime,
        ) {
            Ok(index) => {
                *target = index;
                artifact_opens = artifact_opens.saturating_add(1);
            }
            Err(failure)
                if failure.is_memory_pressure()
                    || (mode == IndexStartupMode::ImmutableReplica
                        && !failure.permits_immutable_degradation()) =>
            {
                return Err(failure.into_error());
            }
            Err(failure) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                let reason_code = failure.reason_code().to_owned();
                pending_rebuilds.insert(
                    id.clone(),
                    PendingRebuild {
                        generation: active.descriptor.generation,
                        epoch: state.commit_seq,
                        trigger_seq: state.commit_seq,
                        reason_code,
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                if failure.should_quarantine() {
                    let key = ArtifactKey {
                        index_id: active.descriptor.id.clone(),
                        generation: active.descriptor.generation,
                    };
                    if artifact_store
                        .quarantine(&key, "startup artifact verification failed")
                        .is_ok()
                    {
                        artifact_quarantines = artifact_quarantines.saturating_add(1);
                    }
                }
            }
        }
    }

    let graph_id = IndexId::parse("claim-graph").map_err(index_error)?;
    let graph_config = b"{}".to_vec();
    let graph_descriptor = IndexDescriptor {
        id: graph_id.clone(),
        provider: graph_provider_id,
        domain: Domain::Claim,
        capabilities: graph_provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: graph_provider
            .validate(&graph_config)
            .map_err(index_error)?,
    };
    let active_graph = state
        .catalog
        .index_catalog
        .active(&graph_id)
        .map_err(index_error)?;
    let claim_graph_index = if let Some(active) = active_graph {
        validate_index_generation(&active)?;
        match open_persistent_generation(
            state,
            &registry,
            artifact_store,
            index_memory,
            &active,
            learned_sparse_runtime,
        ) {
            Ok(index) => {
                artifact_opens = artifact_opens.saturating_add(1);
                index
            }
            Err(failure)
                if failure.is_memory_pressure()
                    || (mode == IndexStartupMode::ImmutableReplica
                        && !failure.permits_immutable_degradation()) =>
            {
                return Err(failure.into_error());
            }
            Err(failure) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                let reason_code = failure.reason_code().to_owned();
                pending_rebuilds.insert(
                    graph_id.clone(),
                    PendingRebuild {
                        generation: active.descriptor.generation,
                        epoch: state.commit_seq,
                        trigger_seq: state.commit_seq,
                        reason_code,
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                if failure.should_quarantine() {
                    let key = ArtifactKey {
                        index_id: active.descriptor.id.clone(),
                        generation: active.descriptor.generation,
                    };
                    if artifact_store
                        .quarantine(&key, "startup artifact verification failed")
                        .is_ok()
                    {
                        artifact_quarantines = artifact_quarantines.saturating_add(1);
                    }
                }
                build_shadow_index(
                    state,
                    &registry,
                    index_memory,
                    graph_descriptor,
                    &graph_config,
                )?
                .into_ephemeral()
                .map_err(index_error)?
                .0
            }
        }
    } else {
        build_shadow_index(
            state,
            &registry,
            index_memory,
            graph_descriptor,
            &graph_config,
        )?
        .into_ephemeral()
        .map_err(index_error)?
        .0
    };

    let analytics_id = IndexId::parse("claim-graph-analytics").map_err(index_error)?;
    let claim_graph_analytics = if let Some(active) = state
        .catalog
        .index_catalog
        .active(&analytics_id)
        .map_err(index_error)?
    {
        validate_index_generation(&active)?;
        match open_persistent_generation(
            state,
            &registry,
            artifact_store,
            index_memory,
            &active,
            learned_sparse_runtime,
        ) {
            Ok(index) => {
                artifact_opens = artifact_opens.saturating_add(1);
                if let Some(stale_since) = index.stale_since() {
                    pending_rebuilds.insert(
                        analytics_id.clone(),
                        PendingRebuild {
                            generation: active.descriptor.generation,
                            epoch: state.commit_seq,
                            trigger_seq: stale_since.0,
                            reason_code: format!("GRAPH_ANALYTICS_STALE_AT_{}", stale_since.0),
                            attempts: 0,
                            status: IndexHealthStatus::RebuildPending,
                            next_retry_at: 0,
                        },
                    );
                }
                Some(index)
            }
            Err(failure)
                if failure.is_memory_pressure()
                    || (mode == IndexStartupMode::ImmutableReplica
                        && !failure.permits_immutable_degradation()) =>
            {
                return Err(failure.into_error());
            }
            Err(failure) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                let reason_code = failure.reason_code().to_owned();
                pending_rebuilds.insert(
                    analytics_id.clone(),
                    PendingRebuild {
                        generation: active.descriptor.generation,
                        epoch: state.commit_seq,
                        trigger_seq: state.commit_seq,
                        reason_code,
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                if failure.should_quarantine() {
                    let key = ArtifactKey {
                        index_id: active.descriptor.id,
                        generation: active.descriptor.generation,
                    };
                    if artifact_store
                        .quarantine(&key, "startup artifact verification failed")
                        .is_ok()
                    {
                        artifact_quarantines = artifact_quarantines.saturating_add(1);
                    }
                }
                None
            }
        }
    } else {
        None
    };

    let scalar_provider_id = ProviderId::parse("builtin.scalar").map_err(index_error)?;
    let scalar_provider = registry
        .provider(&scalar_provider_id)
        .map_err(index_error)?;
    let resource_id = IndexId::parse("resource-current").map_err(index_error)?;
    let mut descriptor = IndexDescriptor {
        id: resource_id.clone(),
        provider: scalar_provider_id,
        domain: Domain::Resource,
        capabilities: scalar_provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    let mut provider_config = b"{}".to_vec();
    if let Some(active) = state
        .catalog
        .index_catalog
        .active(&resource_id)
        .map_err(index_error)?
    {
        validate_index_generation(&active)?;
        if mode == IndexStartupMode::ImmutableReplica && active.artifact.is_some() {
            return Err(corrupt_message(
                "immutable resource-current index has an unverified artifact binding",
            ));
        }
        descriptor = active.descriptor;
        provider_config = active.provider_config;
    }
    let resource_index =
        build_shadow_index(state, &registry, index_memory, descriptor, &provider_config)?
            .into_non_persistent()
            .map_err(index_error)?
            .0;
    let mut memory_fulltext =
        build_memory_fallback(state, &registry, index_memory, "memory-fulltext")?;
    let mut memory_temporal =
        build_memory_fallback(state, &registry, index_memory, "memory-temporal")?;
    for (logical_id, target) in [
        ("memory-fulltext", &mut memory_fulltext),
        ("memory-temporal", &mut memory_temporal),
    ] {
        let id = IndexId::parse(logical_id).map_err(index_error)?;
        let Some(active) = state
            .catalog
            .index_catalog
            .active(&id)
            .map_err(index_error)?
        else {
            continue;
        };
        validate_index_generation(&active)?;
        let loaded = if active.artifact.is_some() {
            open_persistent_generation(
                state,
                &registry,
                artifact_store,
                index_memory,
                &active,
                learned_sparse_runtime,
            )
        } else {
            build_shadow_index(
                state,
                &registry,
                index_memory,
                active.descriptor.clone(),
                &active.provider_config,
            )?
            .into_non_persistent()
            .map(|(index, _)| index)
            .map_err(index_error)
            .map_err(PersistentOpenFailure::Artifact)
        };
        match loaded {
            Ok(index) => {
                *target = index;
                if active.artifact.is_some() {
                    artifact_opens = artifact_opens.saturating_add(1);
                }
            }
            Err(failure)
                if failure.is_memory_pressure()
                    || (mode == IndexStartupMode::ImmutableReplica
                        && !failure.permits_immutable_degradation()) =>
            {
                return Err(failure.into_error());
            }
            Err(failure) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                let reason_code = failure.reason_code().to_owned();
                pending_rebuilds.insert(
                    id.clone(),
                    PendingRebuild {
                        generation: active.descriptor.generation,
                        epoch: state.commit_seq,
                        trigger_seq: state.commit_seq,
                        reason_code,
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                if active.artifact.is_some() && failure.should_quarantine() {
                    let key = ArtifactKey {
                        index_id: active.descriptor.id,
                        generation: active.descriptor.generation,
                    };
                    if artifact_store
                        .quarantine(&key, "startup artifact verification failed")
                        .is_ok()
                    {
                        artifact_quarantines = artifact_quarantines.saturating_add(1);
                    }
                }
            }
        }
    }
    Ok(BuiltIndexes {
        registry,
        claim: claim_text_index,
        claim_vector: claim_vector_index,
        claim_sparse: claim_sparse_index,
        claim_graph: claim_graph_index,
        claim_graph_analytics,
        resource: resource_index,
        memory_fulltext,
        memory_temporal,
        artifact_opens,
        artifact_fallbacks,
        artifact_quarantines,
        pending_rebuilds,
    })
}

pub(super) fn build_shadow_index(
    state: &State,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    descriptor: IndexDescriptor,
    provider_config: &[u8],
) -> Result<GovernedBuildOutput> {
    index_domain(&descriptor.id, &descriptor.provider)?;
    let provider = registry
        .provider(&descriptor.provider)
        .map_err(index_error)?;
    if provider
        .capabilities_for_format(descriptor.format)
        .map_err(index_error)?
        != descriptor.capabilities
    {
        return Err(Error::Conflict(
            "index descriptor capabilities do not match provider".into(),
        ));
    }
    let index_id = descriptor.id.clone();
    let mut deltas = match index_id.as_str() {
        "claim-current"
        | "claim-fulltext"
        | "claim-vector"
        | "claim-graph"
        | "claim-graph-analytics" => build_projection::claim_deltas(state, &descriptor)?,
        "resource-current" => state
            .resource
            .resources
            .values()
            .filter(|object| !object.deleted)
            .map(|object| resource_index_delta(object, state.commit_seq, DeltaOperation::Upsert))
            .collect::<Result<Vec<_>>>()?,
        "memory-fulltext" | "memory-temporal" => state
            .resource
            .memories
            .values()
            .filter(|memory| !memory.deleted)
            .map(|memory| memory_index_delta(memory, state.commit_seq, DeltaOperation::Upsert))
            .collect::<Result<Vec<_>>>()?,
        _ => return Err(Error::InvalidInput("unknown logical index".into())),
    };
    if deltas.is_empty() {
        deltas.push(noop_index_delta(state.commit_seq)?);
    }
    index_memory
        .build(provider.as_ref(), descriptor, provider_config, &deltas)
        .map_err(index_error)
}

enum PreparedIndexGeneration<'a> {
    NonPersistent(Arc<dyn MutableIndex>),
    Published {
        key: ArtifactKey,
        manifest_digest: Digest,
        artifact: Box<GenerationArtifact>,
        quarantine: Box<dyn cognivium_index_api::ArtifactQuarantinePreparation + 'a>,
    },
}

struct GenerationBuildServices<'a> {
    registry: &'a IndexRegistry,
    index_memory: &'a IndexMemoryRuntime,
    artifact_store: &'a dyn ArtifactStore,
    learned_sparse_runtime: Option<&'a learned_sparse::LearnedSparseRuntime>,
}

fn prepare_index_generation<'a>(
    state: &State,
    services: &GenerationBuildServices<'a>,
    provider: &dyn IndexProvider,
    descriptor: IndexDescriptor,
    provider_config: &[u8],
) -> Result<PreparedIndexGeneration<'a>> {
    if descriptor.id.as_str() == "claim-sparse" {
        let runtime = services.learned_sparse_runtime.ok_or_else(|| {
            Error::InvalidInput("claim-sparse requires the offline learned-sparse runtime".into())
        })?;
        runtime.require_provider_config(provider_config)?;
        return sparse_generation::prepare_generation(
            state,
            services.index_memory,
            services.artifact_store,
            provider,
            descriptor,
            provider_config,
            runtime,
        );
    }
    if provider.build_mode() == cognivium_index_api::IndexBuildMode::External {
        let profiler = provider
            .create_external_profiler(&descriptor, provider_config)
            .map_err(index_error)?;
        let mut source = match profiler {
            Some(profiler) => {
                let memory = profiler.memory_bound().map_err(index_error)?;
                services
                    .index_memory
                    .profile_external_source(memory, || {
                        EngineExternalDeltaSource::new(state, &descriptor.id, Some(profiler))
                    })
                    .map_err(index_error)?
            }
            None => {
                EngineExternalDeltaSource::new(state, &descriptor.id, None).map_err(index_error)?
            }
        };
        let watermark = cognivium_index_api::IndexWatermark {
            base_seq: CommitSeq(state.commit_seq),
            delta_seq: CommitSeq(state.commit_seq),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let quarantine = services
            .artifact_store
            .prepare_quarantine(&key)
            .map_err(index_error)?;
        let published = services
            .index_memory
            .build_external_and_publish(
                provider,
                descriptor.clone(),
                provider_config,
                services.artifact_store,
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: key.clone(),
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).map_err(index_error)?,
                    config_digest: descriptor.config_digest.clone(),
                    watermark,
                },
                &mut source,
            )
            .map_err(index_error)?;
        return Ok(PreparedIndexGeneration::Published {
            key,
            quarantine,
            manifest_digest: published.manifest.manifest_digest.clone(),
            artifact: Box::new(GenerationArtifact {
                manifest_digest: published.manifest.manifest_digest,
                encryption: None,
                watermark: published.output.watermark,
                total_bytes: published.manifest.body.total_bytes,
                verification: published.output.verification,
            }),
        });
    }

    let output = build_shadow_index(
        state,
        services.registry,
        services.index_memory,
        descriptor.clone(),
        provider_config,
    )?;
    if !output.has_artifacts() {
        return output
            .into_non_persistent()
            .map(|(index, _)| PreparedIndexGeneration::NonPersistent(index))
            .map_err(index_error);
    }
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let watermark = output.watermark();
    let quarantine = services
        .artifact_store
        .prepare_quarantine(&key)
        .map_err(index_error)?;
    let published = output
        .publish(
            services.artifact_store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).map_err(index_error)?,
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
        )
        .map_err(index_error)?;
    Ok(PreparedIndexGeneration::Published {
        key,
        quarantine,
        manifest_digest: published.manifest.manifest_digest.clone(),
        artifact: Box::new(GenerationArtifact {
            manifest_digest: published.manifest.manifest_digest,
            encryption: None,
            watermark: published.watermark,
            total_bytes: published.manifest.body.total_bytes,
            verification: published.verification,
        }),
    })
}

pub(super) fn index_domain(index_id: &IndexId, provider_id: &ProviderId) -> Result<Domain> {
    match (index_id.as_str(), provider_id.as_str()) {
        ("claim-current", "builtin.memory.hybrid") => Ok(Domain::Claim),
        ("claim-fulltext", "builtin.bm25" | "builtin.bm25.paged") => Ok(Domain::Claim),
        ("claim-vector", "builtin.ann" | "builtin.vector.paged-exact") => Ok(Domain::Claim),
        ("claim-sparse", "builtin.sparse.paged") => Ok(Domain::Claim),
        ("claim-graph", "builtin.graph.csr-csc") => Ok(Domain::Claim),
        ("claim-graph-analytics", _) if graph_analytics::supports(provider_id) => Ok(Domain::Node),
        ("resource-current", "builtin.scalar") => Ok(Domain::Resource),
        ("memory-fulltext", "builtin.memory.hybrid" | "builtin.bm25" | "builtin.bm25.paged") => {
            Ok(Domain::Memory)
        }
        ("memory-temporal", "builtin.scalar" | "builtin.scalar.snapshot") => Ok(Domain::Memory),
        _ => Err(Error::InvalidInput(
            "provider is not compatible with the logical index".into(),
        )),
    }
}

pub(super) fn resource_index_delta(
    object: &ResourceObject,
    seq: u64,
    operation: DeltaOperation,
) -> Result<IndexDelta> {
    let fields = resource_fields(object);
    let ordered_fields = resource_ordered_fields(object, &fields)?;
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&object.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&object.id).map_err(index_error)?,
        operation,
        fields,
        ordered_fields,
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    })
}

fn resource_ordered_fields(
    object: &ResourceObject,
    fields: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, cognivium_index_api::OrderedScalar>> {
    let mut ordered: BTreeMap<_, _> = fields
        .iter()
        .map(|(field, value)| {
            (
                field.clone(),
                cognivium_index_api::OrderedScalar::String(value.clone()),
            )
        })
        .collect();
    ordered.insert(
        "valid_from".into(),
        cognivium_index_api::OrderedScalar::Number(
            cognivium_index_api::OrderedNumber::parse(&i64::MIN.to_string())
                .map_err(index_error)?,
        ),
    );
    for (name, value) in &object.attributes {
        let ordered_value =
            cognivium_index_api::OrderedScalar::from_json(value).map_err(index_error)?;
        let attribute = format!("attr.{name}");
        if let Some(value) = ordered_value.clone() {
            ordered.insert(attribute, value);
        } else {
            ordered.remove(&attribute);
        }
        if matches!(name.as_str(), "valid_from" | "valid_to") {
            if let Some(value) = ordered_value {
                ordered.insert(name.clone(), value);
            } else {
                ordered.remove(name);
            }
        }
    }
    Ok(ordered)
}

pub(super) fn resource_fields(object: &ResourceObject) -> BTreeMap<String, String> {
    let mut fields = BTreeMap::from([
        ("id".into(), object.id.clone()),
        ("kind".into(), object.payload.type_name().into()),
        ("valid_from".into(), i64::MIN.to_string()),
    ]);
    match &object.payload {
        ResourcePayload::Resource { iri, types, scope } => {
            fields.insert("iri".into(), iri.clone());
            fields.insert("types".into(), types.join(" "));
            fields.insert("scope".into(), scope.clone());
        }
        ResourcePayload::Entity {
            canonical_id,
            entity_type,
            state,
            aliases,
        } => {
            fields.insert("canonical_id".into(), canonical_id.clone());
            fields.insert("entity_type".into(), entity_type.clone());
            fields.insert("state".into(), state.clone());
            fields.insert("aliases".into(), aliases.join(" "));
        }
        ResourcePayload::Artifact {
            uri,
            content_digest,
            mime_type,
            license,
            retention_class,
            retention_until,
            legal_hold,
        } => {
            fields.insert("uri".into(), uri.clone());
            fields.insert("content_digest".into(), content_digest.clone());
            fields.insert("mime_type".into(), mime_type.clone());
            fields.insert("legal_hold".into(), legal_hold.to_string());
            if let Some(value) = license {
                fields.insert("license".into(), value.clone());
            }
            if let Some(value) = retention_class {
                fields.insert("retention_class".into(), value.clone());
            }
            if let Some(value) = retention_until {
                fields.insert("retention_until".into(), value.to_string());
            }
        }
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            content_digest,
            ..
        } => {
            fields.insert("artifact_id".into(), artifact_id.clone());
            fields.insert("locator".into(), locator.clone());
            if let Some(value) = content_digest {
                fields.insert("content_digest".into(), value.clone());
            }
        }
    }
    for (key, value) in &object.attributes {
        if let Some(value) = scalar_value(value) {
            fields.insert(format!("attr.{key}"), value.clone());
            if matches!(key.as_str(), "valid_from" | "valid_to") {
                fields.insert(key.clone(), value);
            }
        }
    }
    fields
}

pub(super) fn scalar_value(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(value) => Some(value.clone()),
        serde_json::Value::Number(value) => Some(value.to_string()),
        serde_json::Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

pub(super) fn resource_query(
    tenant: &str,
    snapshot: u64,
    limit: usize,
    filter: &ResourceFilter,
) -> Result<cognivium_index_api::IndexQuery> {
    let tenant = TenantId::parse(tenant).map_err(index_error)?;
    let snapshot = CommitSeq(snapshot);
    Ok(match filter {
        ResourceFilter::Exact { field, value } => cognivium_index_api::IndexQuery::Exact {
            tenant,
            field: field.clone(),
            value: value.clone(),
            snapshot,
        },
        ResourceFilter::Range {
            field,
            lower,
            upper,
            include_lower,
            include_upper,
        } => cognivium_index_api::IndexQuery::Range {
            tenant,
            field: field.clone(),
            lower: lower
                .as_ref()
                .map(|value| cognivium_index_api::OrderedScalar::String(value.clone())),
            upper: upper
                .as_ref()
                .map(|value| cognivium_index_api::OrderedScalar::String(value.clone())),
            include_lower: *include_lower,
            include_upper: *include_upper,
            limit,
            snapshot,
        },
        ResourceFilter::Prefix { field, prefix } => cognivium_index_api::IndexQuery::Prefix {
            tenant,
            field: field.clone(),
            prefix: prefix.clone(),
            limit,
            snapshot,
        },
        ResourceFilter::Temporal { valid_at } => cognivium_index_api::IndexQuery::Temporal {
            tenant,
            valid_at: *valid_at,
            limit,
            snapshot,
        },
    })
}

pub(super) fn resource_matches(object: &ResourceObject, filter: &ResourceFilter) -> bool {
    let fields = resource_fields(object);
    match filter {
        ResourceFilter::Exact { field, value } => fields.get(field) == Some(value),
        ResourceFilter::Prefix { field, prefix } => fields
            .get(field)
            .is_some_and(|value| value.starts_with(prefix)),
        ResourceFilter::Range {
            field,
            lower,
            upper,
            include_lower,
            include_upper,
        } => fields.get(field).is_some_and(|value| {
            let lower_matches = lower.as_ref().is_none_or(|bound| {
                if *include_lower {
                    value >= bound
                } else {
                    value > bound
                }
            });
            let upper_matches = upper.as_ref().is_none_or(|bound| {
                if *include_upper {
                    value <= bound
                } else {
                    value < bound
                }
            });
            lower_matches && upper_matches
        }),
        ResourceFilter::Temporal { valid_at } => fields
            .get("attr.valid_from")
            .and_then(|value| value.parse::<i64>().ok())
            .is_some_and(|start| {
                start <= *valid_at
                    && fields
                        .get("attr.valid_to")
                        .and_then(|value| value.parse::<i64>().ok())
                        .is_none_or(|end| *valid_at < end)
            }),
    }
}

pub(super) fn claim_index_delta(
    claim: &Claim,
    seq: u64,
    operation: DeltaOperation,
) -> Result<IndexDelta> {
    let links = claim
        .object
        .resource_id()
        .and_then(|value| ResourceId::parse(value).ok())
        .into_iter()
        .collect();
    let mut fields = BTreeMap::from([
        ("subject".into(), claim.subject.clone()),
        ("predicate".into(), claim.predicate.clone()),
        (
            "status".into(),
            format!("{:?}", claim.status).to_lowercase(),
        ),
    ]);
    if let Some(resource_id) = claim.object.resource_id() {
        fields.insert("object_resource_id".into(), resource_id.to_owned());
    }
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&claim.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&claim.id).map_err(index_error)?,
        operation,
        fields,
        ordered_fields: BTreeMap::new(),
        text: Some(sparse_generation::claim_search_text(claim)?),
        vector: (!claim.embedding.is_empty()).then(|| claim.embedding.clone()),
        prior_vector_presence: None,
        links,
        graph: Some(GraphEdgeDelta {
            source: ResourceId::parse(&claim.subject).map_err(index_error)?,
            destination: claim
                .object
                .resource_id()
                .map(ResourceId::parse)
                .transpose()
                .map_err(index_error)?,
            relationship_type: claim.predicate.clone(),
            valid_from: claim.valid_from,
            valid_to: claim.valid_to,
        }),
    })
}

fn claim_vector_presence_at(state: &State, claim: &Claim, snapshot: u64) -> Result<bool> {
    let previous = state
        .knowledge
        .claim_version_at(&claim.tenant_id, &claim.id, snapshot)?;
    Ok(previous.is_some_and(|row| {
        matches!(row.status, ClaimStatus::Verified | ClaimStatus::Contested)
            && !row.embedding.is_empty()
    }))
}

pub(super) fn noop_index_delta(seq: u64) -> Result<IndexDelta> {
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse("system").map_err(index_error)?,
        resource_id: ResourceId::parse("system:index-watermark").map_err(index_error)?,
        operation: DeltaOperation::Noop,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    })
}

pub(super) fn index_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "ARTIFACT_MEMORY" | "INDEX_MEMORY" | "DEVICE_CAPACITY" | "MEMORY_BUDGET_EXCEEDED"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if matches!(
        error.code.as_str(),
        "GRAPH_ANALYTICS_STALE" | "GRAPH_ANALYTICS_SNAPSHOT_MISMATCH"
    ) {
        Error::CodedConflict {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::Conflict(format!("index {}: {}", error.code, error.message))
    }
}

fn is_index_memory_pressure(error: &Error) -> bool {
    matches!(error, Error::Backpressure { code, .. } if matches!(code.as_str(), "ARTIFACT_MEMORY" | "INDEX_MEMORY"))
}

pub(super) fn semantic_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::InvalidInput(format!("semantic {}: {}", error.code, error.message))
    }
}

pub(super) fn validate_index_admin(tenant: &str, idempotency_key: &str) -> Result<()> {
    validate_integration_identity(tenant, idempotency_key)?;
    if tenant != "system" {
        return Err(Error::Forbidden);
    }
    Ok(())
}

pub(in crate::engine) fn index_request_digest<T: Serialize>(
    domain: &[u8],
    index_id: &str,
    request: &T,
) -> Result<String> {
    let payload = serde_json::to_vec(request)?;
    let domain_len = u64::try_from(domain.len())
        .map_err(|_| Error::InvalidInput("index request digest domain is too large".into()))?;
    let index_len = u64::try_from(index_id.len())
        .map_err(|_| Error::InvalidInput("index ID is too large".into()))?;
    let payload_len = u64::try_from(payload.len())
        .map_err(|_| Error::InvalidInput("index request is too large".into()))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.index.management.request.v1\0");
    hasher.update(&domain_len.to_le_bytes());
    hasher.update(domain);
    hasher.update(&index_len.to_le_bytes());
    hasher.update(index_id.as_bytes());
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(&payload);
    Ok(hasher.finalize().to_hex().to_string())
}

pub(super) fn maintenance_error_code(error: &Error) -> &'static str {
    match error {
        Error::InvalidInput(_) => "INDEX_REBUILD_CONFIG_BLOCKED",
        Error::Conflict(_) | Error::CodedConflict { .. } => "INDEX_REBUILD_CONFLICT",
        Error::Corruption { .. } | Error::IncompatibleFormat(_) => "INDEX_REBUILD_CORRUPTION",
        Error::Io(_) | Error::Serialization(_) => "INDEX_REBUILD_IO",
        Error::AlreadyOpen(_) => "INDEX_REBUILD_LOCKED",
        Error::NotFound => "INDEX_REBUILD_NOT_FOUND",
        Error::Unauthorized | Error::Forbidden => "INDEX_REBUILD_AUTHORIZATION",
        Error::DeadlineExceeded => "INDEX_REBUILD_DEADLINE",
        Error::Backpressure { .. } => "INDEX_REBUILD_BACKPRESSURE",
        Error::RecoveryRequired { .. } => "STORAGE_RECOVERY_REQUIRED",
    }
}

pub(super) fn validate_index_generation(generation: &GenerationRecord) -> Result<()> {
    let valid = match generation.descriptor.id.as_str() {
        "claim-current" => {
            generation.descriptor.provider.as_str() == "builtin.memory.hybrid"
                && generation.descriptor.domain == Domain::Claim
        }
        "claim-fulltext" => {
            matches!(
                generation.descriptor.provider.as_str(),
                "builtin.bm25" | "builtin.bm25.paged"
            ) && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "claim-vector" => {
            matches!(
                generation.descriptor.provider.as_str(),
                "builtin.ann" | "builtin.vector.paged-exact"
            ) && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "claim-sparse" => {
            generation.descriptor.provider.as_str() == "builtin.sparse.paged"
                && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "claim-graph" => {
            generation.descriptor.provider.as_str() == "builtin.graph.csr-csc"
                && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "claim-graph-analytics" => {
            graph_analytics::supports(&generation.descriptor.provider)
                && generation.descriptor.domain == Domain::Node
                && generation.artifact.is_some()
        }
        "resource-current" => {
            generation.descriptor.provider.as_str() == "builtin.scalar"
                && generation.descriptor.domain == Domain::Resource
        }
        "memory-fulltext" => {
            matches!(
                generation.descriptor.provider.as_str(),
                "builtin.memory.hybrid" | "builtin.bm25" | "builtin.bm25.paged"
            ) && generation.descriptor.domain == Domain::Memory
                && (generation.descriptor.provider.as_str() == "builtin.memory.hybrid"
                    || generation.artifact.is_some())
        }
        "memory-temporal" => {
            matches!(
                generation.descriptor.provider.as_str(),
                "builtin.scalar" | "builtin.scalar.snapshot"
            ) && generation.descriptor.domain == Domain::Memory
                && (generation.descriptor.provider.as_str() == "builtin.scalar"
                    || generation.artifact.is_some())
        }
        _ => false,
    };
    if !valid || generation.descriptor.generation.0 <= 1 {
        return Err(corrupt_message(
            "index generation descriptor or lifecycle is invalid",
        ));
    }
    Ok(())
}
