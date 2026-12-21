use super::*;

impl Database {
    pub fn current_claims(
        &self,
        tenant: &str,
        valid_time: TimestampMillis,
        snapshot: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Claim>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot.unwrap_or(state.commit_seq);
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
        authority.claims(tenant, valid_time, limit.min(10_000))
    }

    pub fn verify_answer(
        &self,
        tenant: &str,
        request: &VerifyAnswerRequest,
    ) -> Result<Vec<VerifyAnswerItem>> {
        let state = self.state.read().map_err(lock_error)?;
        let valid_time = request.valid_time.unwrap_or_else(now_millis);
        Ok(request
            .claims
            .iter()
            .cloned()
            .map(|input| {
                let matching = state
                    .knowledge
                    .claim_versions
                    .iter()
                    .filter(|claim| {
                        claim.tenant_id == tenant
                            && claim.system_from <= state.commit_seq
                            && claim.system_to.is_none_or(|end| state.commit_seq < end)
                            && claim.valid_from <= valid_time
                            && claim.valid_to.is_none_or(|end| valid_time < end)
                            && claim.subject == input.subject
                            && claim.predicate == input.predicate
                            && claim.object == input.object
                    })
                    .collect::<Vec<_>>();
                let supporting = matching
                    .iter()
                    .filter(|claim| {
                        matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
                    })
                    .map(|claim| claim.id.clone())
                    .collect::<Vec<_>>();
                let matching_ids = matching
                    .iter()
                    .map(|claim| claim.id.as_str())
                    .collect::<HashSet<_>>();
                let mut relation_ids = Vec::new();
                let mut refuting = Vec::new();
                let mut durable_contradicted = false;
                let mut durable_contested = false;
                for relation in state
                    .knowledge
                    .contradiction_versions
                    .iter()
                    .filter(|relation| {
                        relation.tenant_id == tenant
                            && relation.system_from <= state.commit_seq
                            && relation.system_to.is_none_or(|end| state.commit_seq < end)
                            && (matching_ids.contains(relation.left_claim_id.as_str())
                                || matching_ids.contains(relation.right_claim_id.as_str()))
                    })
                {
                    relation_ids.push(relation.id.clone());
                    let (matched, peer) = if matching_ids.contains(relation.left_claim_id.as_str())
                    {
                        (&relation.left_claim_id, &relation.right_claim_id)
                    } else {
                        (&relation.right_claim_id, &relation.left_claim_id)
                    };
                    refuting.push(peer.clone());
                    if relation.status == ContradictionStatus::Open {
                        durable_contested = true;
                    } else if relation.resolution.as_ref().is_some_and(|resolution| {
                        resolution.kind == ContradictionResolutionKind::DominantClaim
                            && resolution.dominant_claim_id.as_deref() != Some(matched.as_str())
                    }) {
                        durable_contradicted = true;
                    }
                }
                relation_ids.sort();
                relation_ids.dedup();
                refuting.sort();
                refuting.dedup();
                let contradicted = state.knowledge.claim_versions.iter().any(|claim| {
                    claim.tenant_id == tenant
                        && claim.visible_at(state.commit_seq, valid_time)
                        && claim.subject == input.subject
                        && claim.predicate == input.predicate
                        && claim.object != input.object
                });
                let verdict = if durable_contradicted {
                    "contradicted"
                } else if durable_contested {
                    "contested"
                } else if !supporting.is_empty() {
                    "supported"
                } else if contradicted {
                    "contradicted"
                } else {
                    "unknown"
                };
                VerifyAnswerItem {
                    input,
                    verdict: verdict.into(),
                    supporting_claim_ids: supporting,
                    refuting_claim_ids: refuting,
                    contradiction_relation_ids: relation_ids,
                }
            })
            .collect())
    }

    pub fn outbox(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<OutboxEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        outbox_page::page(&state.delivery.outbox, tenant, after_seq, limit)
    }

    pub fn audit(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<AuditEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        Ok(state
            .delivery
            .audits
            .candidate_suffix(after_seq)
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > after_seq)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    /// Snapshot of commit and compaction activity without auditing disk inventory.
    pub fn write_activity(&self) -> Result<crate::OnlineWriteActivity> {
        self.storage.write_activity().map_err(storage_error)
    }

    /// Most recent asynchronous compaction failure since open, even after a
    /// later successful freeze or merge. This does not report write health.
    pub fn last_merge_failure(&self) -> Result<Option<crate::OnlineMergeFailure>> {
        self.storage.last_merge_failure().map_err(storage_error)
    }

    pub fn metrics(&self) -> Result<MetricsSnapshot> {
        // Inventory can wait for a merge that needs a prepared writer to
        // finish. That writer may still need an exclusive engine state lock.
        let storage = self.storage.maintenance_snapshot().map_err(storage_error)?;
        let wal = self.wal.lock().map_err(lock_error)?.snapshot();
        let state = self.state.read().map_err(lock_error)?;
        let rebuild_queue = self.rebuild_queue.lock().map_err(lock_error)?;
        let index_rebuild_pending = rebuild_queue.len();
        let index_rebuild_oldest_lag = rebuild_queue
            .values()
            .map(|pending| state.commit_seq.saturating_sub(pending.trigger_seq))
            .max()
            .unwrap_or(0);
        let now = now_millis();
        let claim_index = self.claim_index.read().map_err(lock_error)?;
        let claim_index_delta_seq = claim_index.watermark().delta_seq.0;
        let claim_index_generation = claim_index.descriptor().generation.0;
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?;
        let claim_vector_index_delta_seq = claim_vector_index.watermark().delta_seq.0;
        let claim_vector_index_generation = claim_vector_index.descriptor().generation.0;
        let claim_sparse_index = self.claim_sparse_index.read().map_err(lock_error)?;
        let claim_sparse_index_delta_seq = claim_sparse_index
            .as_ref()
            .map(|index| index.watermark().delta_seq.0);
        let claim_sparse_index_generation = claim_sparse_index
            .as_ref()
            .map(|index| index.descriptor().generation.0);
        let claim_graph_index = self.claim_graph_index.read().map_err(lock_error)?;
        let claim_graph_index_delta_seq = claim_graph_index.watermark().delta_seq.0;
        let claim_graph_index_generation = claim_graph_index.descriptor().generation.0;
        let resource_index = self.resource_index.read().map_err(lock_error)?;
        let resource_index_delta_seq = resource_index.watermark().delta_seq.0;
        let resource_index_generation = resource_index.descriptor().generation.0;
        let memory_fulltext_index = self.memory_fulltext_index.read().map_err(lock_error)?;
        let memory_fulltext_index_delta_seq = memory_fulltext_index.watermark().delta_seq.0;
        let memory_fulltext_index_generation = memory_fulltext_index.descriptor().generation.0;
        let memory_temporal_index = self.memory_temporal_index.read().map_err(lock_error)?;
        let memory_temporal_index_delta_seq = memory_temporal_index.watermark().delta_seq.0;
        let memory_temporal_index_generation = memory_temporal_index.descriptor().generation.0;
        let storage_active_runs = storage.levels.iter().try_fold(0usize, |total, level| {
            total
                .checked_add(level.runs)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "storage run metric overflow".into(),
                })
        })?;
        let artifact_load_memory = self.artifact_store.load_memory_snapshot();
        let artifact_capacity = self.artifact_store.capacity_snapshot();
        let artifact_range_read = self.artifact_store.range_read_snapshot();
        let recovery_pack_capacity = self.recovery_pack_capacity.snapshot();
        let recovery_pack_namespace = self.recovery_pack_namespace.snapshot();
        let index_provider_memory = self.index_memory.snapshot();
        let query_result_memory = self.query_result_memory.snapshot();
        let query_wire_memory = self.query_wire_memory.snapshot();
        let memory_consolidation_memory = self.memory_consolidation_memory.snapshot();
        let memory_consolidation_replay_memory = self.memory_consolidation_replay_memory.snapshot();
        let query_pages = self.query_pages.snapshot()?;
        let ordered_identities = self.ordered_identities.snapshot().map_err(index_error)?;
        let ordered_relationship_targets = query::ordered_identity::relationship_snapshot(
            self.ordered_identities.as_ref(),
            &self.config.ordered_identity_provider,
        )?;
        let paged_vector_query_memory = self.paged_vector_query_memory.snapshot();
        let paged_vector_io = self.paged_vector_metrics.snapshot();
        let paged_fulltext_query_memory = self.paged_fulltext_query_memory.snapshot();
        let paged_fulltext_io = self.paged_fulltext_metrics.snapshot();
        let learned_sparse_inference = self
            .learned_sparse_runtime
            .as_ref()
            .map(learned_sparse::LearnedSparseRuntime::inference_snapshot)
            .transpose()?
            .flatten();
        let retention_runtime = self.retention_runtime.snapshot()?;
        let (
            projection_migration_memory,
            projection_migration_execution,
            projection_scratch_limits,
            projection_reconciliation,
        ) = if let Some(runtime) = &self.projection_migration {
            (
                runtime.memory().usage(),
                runtime.stats()?,
                runtime.scratch().limits(),
                runtime.reconciliation(),
            )
        } else {
            (
                cognivium_common::MemoryUsage {
                    used: 0,
                    peak: 0,
                    limit: self.config.projection_migration.memory_hard_bytes,
                },
                ProjectionMigrationStats::default(),
                self.config.projection_migration.scratch_limits,
                cognivium_external_sort::ScratchReconcileReport::default(),
            )
        };
        Ok(MetricsSnapshot {
            access_mode: self.config.access_mode,
            writable: self.config.access_mode.writable(),
            commit_seq: state.commit_seq,
            observations: state.knowledge.observations.len(),
            claims: state.knowledge.claims.len(),
            evidence: state.knowledge.evidence.len(),
            resources: state
                .resource
                .resources
                .values()
                .filter(|item| !item.deleted)
                .count(),
            memories: state
                .resource
                .memories
                .values()
                .filter(|item| !item.deleted && item.expires_at.is_none_or(|expiry| now < expiry))
                .count(),
            memory_versions: state.resource.memory_versions.len(),
            provenance_refs: state.resource.provenance.len(),
            execution_receipts: state.resource.receipts.len(),
            semantic_documents: state
                .semantic
                .semantic_documents
                .values()
                .filter(|item| !item.deleted)
                .count(),
            derived_semantics: state
                .semantic
                .derived_semantics
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            projection_rows: state
                .semantic
                .projection_rows
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            outbox_pending: state.delivery.outbox.len(),
            outbox_consumer_lag_max: state
                .delivery
                .outbox_cursors
                .values()
                .map(|cursor| state.commit_seq.saturating_sub(cursor.acknowledged_seq))
                .max()
                .unwrap_or(0),
            ingested_total: self.metrics.ingested.load(Ordering::Relaxed),
            rejected_total: self.metrics.rejected.load(Ordering::Relaxed),
            reviewed_total: self.metrics.reviewed.load(Ordering::Relaxed),
            queries_total: self.metrics.queries.load(Ordering::Relaxed),
            query_operations: self
                .metrics
                .operations
                .snapshot(self.config.slow_query_millis),
            recoveries_total: self.metrics.recoveries.load(Ordering::Relaxed),
            recovery_proof_memory: self.recovery_proof_memory.snapshot(),
            projection_migration_memory,
            projection_migration_execution,
            projection_scratch_maximum_workspaces: projection_scratch_limits.maximum_workspaces,
            projection_scratch_maximum_entries_per_workspace: projection_scratch_limits
                .maximum_entries_per_workspace,
            projection_scratch_validated_workspaces: projection_reconciliation.validated_workspaces,
            projection_scratch_validated_entries: projection_reconciliation.validated_entries,
            projection_scratch_removed_workspaces: projection_reconciliation.removed_workspaces,
            index_artifact_opens_total: self.metrics.index_artifact_opens.load(Ordering::Relaxed),
            index_artifact_fallbacks_total: self
                .metrics
                .index_artifact_fallbacks
                .load(Ordering::Relaxed),
            index_artifact_quarantines_total: self
                .metrics
                .index_artifact_quarantines
                .load(Ordering::Relaxed),
            index_artifact_load_memory: artifact_load_memory.memory,
            index_artifact_manifest_memory_admissions_total: artifact_load_memory
                .manifest_admissions,
            index_artifact_snapshot_memory_admissions_total: artifact_load_memory
                .snapshot_admissions,
            index_artifact_load_memory_rejections: artifact_load_memory.rejections,
            index_artifact_buffered_capacity_admissions_total: artifact_capacity
                .buffered_admissions,
            index_artifact_streaming_capacity_admissions_total: artifact_capacity
                .streaming_admissions,
            index_artifact_external_capacity_admissions_total: artifact_capacity
                .external_admissions,
            index_artifact_capacity_rejections_total: artifact_capacity.rejections,
            index_artifact_capacity_last_required_bytes: artifact_capacity.last_required_bytes,
            index_artifact_capacity_max_required_bytes: artifact_capacity.max_required_bytes,
            index_artifact_staging_cleanup: self.artifact_store.staging_cleanup_snapshot(),
            index_artifact_range_read: artifact_range_read,
            index_provider_memory: index_provider_memory.memory,
            index_provider_build_memory_admissions_total: index_provider_memory.build_admissions,
            index_provider_external_profile_admissions_total: index_provider_memory
                .external_profile_admissions,
            index_provider_external_profile_rejections_total: index_provider_memory
                .external_profile_rejections,
            index_provider_external_build_admissions_total: index_provider_memory
                .external_build_admissions,
            index_provider_external_build_rejections_total: index_provider_memory
                .external_build_rejections,
            index_external_build: index_provider_memory.external_build,
            index_provider_open_memory_admissions_total: index_provider_memory.open_admissions,
            index_provider_apply_memory_admissions_total: index_provider_memory.apply_admissions,
            index_provider_memory_rejections: index_provider_memory.rejections,
            index_provider_memory_contract_violations: index_provider_memory.contract_violations,
            query_result_memory: query_result_memory.memory,
            query_result_memory_admissions_total: query_result_memory.admissions,
            query_result_memory_rejections: query_result_memory.rejections,
            query_wire_memory: query_wire_memory.memory,
            query_wire_memory_admissions_total: query_wire_memory.admissions,
            query_wire_memory_rejections: query_wire_memory.rejections,
            query_wire_encoded_responses_total: query_wire_memory.encoded_responses,
            query_wire_encoded_bytes_total: query_wire_memory.encoded_bytes,
            query_egress_handoffs_total: self.metrics.query_egress_handoffs.load(Ordering::Relaxed),
            query_egress_handoff_bytes_total: self
                .metrics
                .query_egress_handoff_bytes
                .load(Ordering::Relaxed),
            query_egress_continuations_total: self
                .metrics
                .query_egress_continuations
                .load(Ordering::Relaxed),
            query_wire_allocation_failures_total: query_wire_memory.allocation_failures,
            query_wire_serialization_failures_total: query_wire_memory.serialization_failures,
            query_wire_contract_failures_total: query_wire_memory.contract_failures,
            memory_consolidation_memory: memory_consolidation_memory.memory,
            memory_consolidation_memory_admissions_total: memory_consolidation_memory.admissions,
            memory_consolidation_memory_rejections_total: memory_consolidation_memory.rejections,
            memory_consolidation_memory_last_required_bytes: memory_consolidation_memory
                .last_required_bytes,
            memory_consolidation_memory_maximum_required_bytes: memory_consolidation_memory
                .maximum_required_bytes,
            memory_consolidation_replay_memory: memory_consolidation_replay_memory.memory,
            memory_consolidation_replay_memory_admissions_total: memory_consolidation_replay_memory
                .admissions,
            memory_consolidation_replay_memory_rejections_total: memory_consolidation_replay_memory
                .rejections,
            memory_consolidation_replay_memory_last_required_bytes:
                memory_consolidation_replay_memory.last_required_bytes,
            memory_consolidation_replay_memory_maximum_required_bytes:
                memory_consolidation_replay_memory.maximum_required_bytes,
            query_page_active_sessions: query_pages.active_sessions,
            query_page_active_tokens: query_pages.active_tokens,
            query_page_issued_sessions_total: query_pages.issued_sessions,
            query_page_issued_tokens_total: query_pages.issued_tokens,
            query_page_replayed_pages_total: query_pages.replayed_pages,
            query_page_expired_sessions_total: query_pages.expired_sessions,
            query_page_capacity_rejections_total: query_pages.capacity_rejections,
            query_page_materialized_sessions_total: query_pages.materialized_sessions,
            query_page_streaming_sessions_total: query_pages.streaming_sessions,
            query_page_materialized_pages_total: query_pages.materialized_pages,
            query_page_streaming_pages_total: query_pages.streaming_pages,
            query_page_auto_fallbacks_total: query_pages.auto_fallbacks,
            query_page_streaming_rejections_total: query_pages.streaming_rejections,
            ordered_identity_provider_id: ordered_identities.provider.id().as_str().to_owned(),
            ordered_identity_provider_version: ordered_identities.provider.version(),
            ordered_identity_available: ordered_identities.watermark.0 == state.commit_seq,
            ordered_identity_watermark: ordered_identities.watermark.0,
            ordered_identity_entries: ordered_identities.entries,
            ordered_identity_memory: ordered_identities.memory,
            ordered_identity_sync_failures_total: self
                .metrics
                .ordered_identity_sync_failures
                .load(Ordering::Relaxed),
            ordered_identity_startup_degradations_total: self
                .metrics
                .ordered_identity_startup_degradations
                .load(Ordering::Relaxed),
            ordered_relationship_target_available: ordered_relationship_targets
                .as_ref()
                .is_some_and(|snapshot| snapshot.watermark.0 == state.commit_seq),
            ordered_relationship_target_watermark: ordered_relationship_targets
                .as_ref()
                .map_or(0, |snapshot| snapshot.watermark.0),
            ordered_relationship_target_entries: ordered_relationship_targets
                .as_ref()
                .map_or(0, |snapshot| snapshot.entries),
            ordered_relationship_target_sync_failures_total: self
                .metrics
                .ordered_relationship_target_sync_failures
                .load(Ordering::Relaxed),
            ordered_relationship_target_startup_degradations_total: self
                .metrics
                .ordered_relationship_target_startup_degradations
                .load(Ordering::Relaxed),
            paged_vector_query_memory: paged_vector_query_memory.memory,
            paged_vector_query_memory_admissions_total: paged_vector_query_memory.admissions,
            paged_vector_query_memory_rejections: paged_vector_query_memory.rejections,
            paged_vector_io,
            paged_fulltext_query_memory: paged_fulltext_query_memory.memory,
            paged_fulltext_query_memory_admissions_total: paged_fulltext_query_memory.admissions,
            paged_fulltext_query_memory_rejections: paged_fulltext_query_memory.rejections,
            paged_fulltext_io,
            learned_sparse_inference,
            retention_runtime,
            retention_catalog_limits: self.config.retention_catalog_limits,
            retention_catalog: state
                .catalog
                .retention_catalog
                .summary()
                .map_err(retention_catalog::catalog_error)?,
            index_generations_reclaimed_total: self
                .metrics
                .index_generations_reclaimed
                .load(Ordering::Relaxed),
            index_reclaim_lease_skips_total: self
                .metrics
                .index_reclaim_lease_skips
                .load(Ordering::Relaxed),
            index_artifact_physical_pending_total: self
                .metrics
                .index_artifact_physical_pending
                .load(Ordering::Relaxed),
            index_quarantine_purged_total: self
                .metrics
                .index_quarantine_purged
                .load(Ordering::Relaxed),
            index_quarantine_purged_bytes_total: self
                .metrics
                .index_quarantine_purged_bytes
                .load(Ordering::Relaxed),
            index_sync_failures_total: self.metrics.index_sync_failures.load(Ordering::Relaxed),
            index_exact_fallbacks_total: self.metrics.index_exact_fallbacks.load(Ordering::Relaxed),
            index_rebuild_attempts_total: self
                .metrics
                .index_rebuild_attempts
                .load(Ordering::Relaxed),
            index_rebuild_successes_total: self
                .metrics
                .index_rebuild_successes
                .load(Ordering::Relaxed),
            index_rebuild_failures_total: self
                .metrics
                .index_rebuild_failures
                .load(Ordering::Relaxed),
            memory_searches_total: self.metrics.memory_searches.load(Ordering::Relaxed),
            memory_index_plans_total: self.metrics.memory_index_plans.load(Ordering::Relaxed),
            memory_index_fallbacks_total: self
                .metrics
                .memory_index_fallbacks
                .load(Ordering::Relaxed),
            memory_index_candidates_total: self
                .metrics
                .memory_index_candidates
                .load(Ordering::Relaxed),
            memory_authority_examined_total: self
                .metrics
                .memory_authority_examined
                .load(Ordering::Relaxed),
            memory_authority_matched_total: self
                .metrics
                .memory_authority_matched
                .load(Ordering::Relaxed),
            memory_expired_filtered_total: self
                .metrics
                .memory_expired_filtered
                .load(Ordering::Relaxed),
            memory_deadline_rejections_total: self
                .metrics
                .memory_deadline_rejections
                .load(Ordering::Relaxed),
            memory_budget_rejections_total: self
                .metrics
                .memory_budget_rejections
                .load(Ordering::Relaxed),
            memory_expiration_entries: state.resource.memory_expirations.len(),
            memory_ttl_reaper_runs_total: self
                .metrics
                .memory_ttl_reaper_runs
                .load(Ordering::Relaxed),
            memory_ttl_reaper_candidates_total: self
                .metrics
                .memory_ttl_reaper_candidates
                .load(Ordering::Relaxed),
            memory_ttl_reaper_reaped_total: self
                .metrics
                .memory_ttl_reaper_reaped
                .load(Ordering::Relaxed),
            memory_ttl_reaper_concurrent_skips_total: self
                .metrics
                .memory_ttl_reaper_concurrent_skips
                .load(Ordering::Relaxed),
            memory_ttl_reaper_deadline_exhausted_total: self
                .metrics
                .memory_ttl_reaper_deadline_exhausted
                .load(Ordering::Relaxed),
            memory_ttl_reaper_failures_total: self
                .metrics
                .memory_ttl_reaper_failures
                .load(Ordering::Relaxed),
            memory_ttl_reaper_last_cutoff: self
                .metrics
                .memory_ttl_reaper_last_cutoff
                .load(Ordering::Relaxed),
            memory_ttl_reaper_last_commit_seq: self
                .metrics
                .memory_ttl_reaper_last_commit_seq
                .load(Ordering::Relaxed),
            observation_ttl_reaper_runs_total: self
                .metrics
                .observation_ttl_reaper_runs
                .load(Ordering::Relaxed),
            observation_ttl_reaper_candidates_total: self
                .metrics
                .observation_ttl_reaper_candidates
                .load(Ordering::Relaxed),
            observation_ttl_reaper_reaped_total: self
                .metrics
                .observation_ttl_reaper_reaped
                .load(Ordering::Relaxed),
            observation_ttl_reaper_concurrent_skips_total: self
                .metrics
                .observation_ttl_reaper_concurrent_skips
                .load(Ordering::Relaxed),
            observation_ttl_reaper_deadline_exhausted_total: self
                .metrics
                .observation_ttl_reaper_deadline_exhausted
                .load(Ordering::Relaxed),
            observation_ttl_reaper_failures_total: self
                .metrics
                .observation_ttl_reaper_failures
                .load(Ordering::Relaxed),
            observation_ttl_reaper_last_cutoff: self
                .metrics
                .observation_ttl_reaper_last_cutoff
                .load(Ordering::Relaxed),
            observation_ttl_reaper_last_commit_seq: self
                .metrics
                .observation_ttl_reaper_last_commit_seq
                .load(Ordering::Relaxed),
            artifact_retention_runs_total: self
                .metrics
                .artifact_retention_runs
                .load(Ordering::Relaxed),
            artifact_retention_candidates_total: self
                .metrics
                .artifact_retention_candidates
                .load(Ordering::Relaxed),
            artifact_retention_reaped_total: self
                .metrics
                .artifact_retention_reaped
                .load(Ordering::Relaxed),
            artifact_retention_concurrent_skips_total: self
                .metrics
                .artifact_retention_concurrent_skips
                .load(Ordering::Relaxed),
            artifact_retention_legal_hold_skips_total: self
                .metrics
                .artifact_retention_legal_hold_skips
                .load(Ordering::Relaxed),
            artifact_retention_dependency_limit_skips_total: self
                .metrics
                .artifact_retention_dependency_limit_skips
                .load(Ordering::Relaxed),
            artifact_retention_expired_claims_total: self
                .metrics
                .artifact_retention_expired_claims
                .load(Ordering::Relaxed),
            artifact_retention_deleted_chunks_total: self
                .metrics
                .artifact_retention_deleted_chunks
                .load(Ordering::Relaxed),
            artifact_retention_deadline_exhausted_total: self
                .metrics
                .artifact_retention_deadline_exhausted
                .load(Ordering::Relaxed),
            artifact_retention_failures_total: self
                .metrics
                .artifact_retention_failures
                .load(Ordering::Relaxed),
            artifact_retention_last_cutoff: self
                .metrics
                .artifact_retention_last_cutoff
                .load(Ordering::Relaxed),
            artifact_retention_last_commit_seq: self
                .metrics
                .artifact_retention_last_commit_seq
                .load(Ordering::Relaxed),
            wal_reclaimed_segments_total: self
                .metrics
                .wal_reclaimed_segments
                .load(Ordering::Relaxed),
            wal_reclaimed_bytes_total: self.metrics.wal_reclaimed_bytes.load(Ordering::Relaxed),
            wal_reclaim_pending: self.metrics.wal_reclaim_pending.load(Ordering::Relaxed),
            recovery_pack_reclaimed_files_total: self
                .metrics
                .recovery_pack_reclaimed_files
                .load(Ordering::Relaxed),
            recovery_pack_reclaimed_bytes_total: self
                .metrics
                .recovery_pack_reclaimed_bytes
                .load(Ordering::Relaxed),
            recovery_pack_reclaim_pending: self
                .metrics
                .recovery_pack_reclaim_pending
                .load(Ordering::Relaxed),
            recovery_pack_namespace_capacity_admissions_total: recovery_pack_capacity
                .namespace_admissions,
            recovery_pack_growth_capacity_admissions_total: recovery_pack_capacity
                .growth_admissions,
            recovery_pack_capacity_rejections_total: recovery_pack_capacity.rejections,
            recovery_pack_capacity_last_growth_required_bytes: recovery_pack_capacity
                .last_growth_required_bytes,
            recovery_pack_capacity_max_growth_required_bytes: recovery_pack_capacity
                .max_growth_required_bytes,
            recovery_pack_inventory_scan_passes_total: recovery_pack_namespace
                .inventory_scan_passes,
            recovery_pack_inventory_entries_total: recovery_pack_namespace.inventory_entries,
            recovery_pack_inventory_quanta_total: recovery_pack_namespace.inventory_quanta,
            recovery_pack_reconcile_validation_passes_total: recovery_pack_namespace
                .reconcile_validation_passes,
            recovery_pack_reconcile_mutation_passes_total: recovery_pack_namespace
                .reconcile_mutation_passes,
            recovery_pack_reconcile_entries_total: recovery_pack_namespace.reconcile_entries,
            recovery_pack_reconcile_quanta_total: recovery_pack_namespace.reconcile_quanta,
            recovery_pack_verified_opens_total: recovery_pack_namespace.verified_opens,
            recovery_pack_namespace_admission_failures_total: recovery_pack_namespace
                .admission_failures,
            index_rebuild_pending,
            index_rebuild_oldest_lag,
            ready: self.is_ready(),
            index_delta_seq: claim_index_delta_seq,
            claim_index_generation,
            claim_vector_index_delta_seq,
            claim_vector_index_generation,
            claim_sparse_index_delta_seq,
            claim_sparse_index_generation,
            claim_graph_index_delta_seq,
            claim_graph_index_generation,
            resource_index_delta_seq,
            resource_index_generation,
            memory_fulltext_index_delta_seq,
            memory_fulltext_index_generation,
            memory_temporal_index_delta_seq,
            memory_temporal_index_generation,
            storage_head: storage.logical_head.0,
            storage_base_watermark: storage.base_watermark.0,
            storage_durable_delta_watermark: storage.durable_delta_watermark.0,
            storage_range_watermark_bands: storage.range_watermark_bands,
            storage_maximum_range_watermark: storage.maximum_range_watermark.0,
            storage_range_checkpoints_total: storage.range_checkpoints_total,
            storage_last_range_checkpoint: storage.last_range_checkpoint,
            storage_memtable_rows: storage.memtable_rows,
            storage_memtable_bytes: storage.memtable_bytes,
            storage_memtable_retained_bytes: storage.memtable_retained_bytes,
            storage_memtable_retained_peak_bytes: storage.memtable_retained_peak_bytes,
            storage_memtable_retained_limit_bytes: storage.memtable_retained_limit_bytes,
            storage_metadata_scan_memory: storage.metadata_scan_memory,
            storage_metadata_scan_memory_rejections: storage.metadata_scan_memory_rejections,
            storage_output_inventory_scans_total: storage.output_inventory_scans_total,
            storage_output_inventory_admissions_total: storage.output_inventory_admissions_total,
            storage_output_inventory_reused_admissions_total: storage
                .output_inventory_reused_admissions_total,
            storage_output_capacity_manifest_admissions_total: storage
                .output_capacity_manifest_admissions_total,
            storage_output_capacity_file_admissions_total: storage
                .output_capacity_file_admissions_total,
            storage_output_capacity_rejections_total: storage.output_capacity_rejections_total,
            storage_output_capacity_last_file_required_bytes: storage
                .output_capacity_last_file_required_bytes,
            storage_output_capacity_max_file_required_bytes: storage
                .output_capacity_max_file_required_bytes,
            storage_prepared_write_pending: storage.prepared_write_pending,
            storage_base_segments: storage.base_segments,
            storage_base_rows: storage.base_rows,
            storage_base_bytes: storage.base_bytes,
            storage_base_min_segment_rows: storage.base_min_segment_rows,
            storage_base_max_segment_rows: storage.base_max_segment_rows,
            storage_base_average_segment_rows: storage.base_average_segment_rows,
            storage_base_min_segment_bytes: storage.base_min_segment_bytes,
            storage_base_max_segment_bytes: storage.base_max_segment_bytes,
            storage_base_average_segment_bytes: storage.base_average_segment_bytes,
            storage_point_gets_total: storage.point_gets_total,
            storage_point_base_readers_touched_total: storage.point_base_readers_touched_total,
            storage_point_run_readers_touched_total: storage.point_run_readers_touched_total,
            storage_point_delta_hits_total: storage.point_delta_hits_total,
            storage_point_future_runs_pruned_total: storage.point_future_runs_pruned_total,
            storage_point_range_runs_pruned_total: storage.point_range_runs_pruned_total,
            storage_point_checkpoint_runs_pruned_total: storage.point_checkpoint_runs_pruned_total,
            storage_last_checkpoint_input_rows: storage.last_checkpoint_input_rows,
            storage_last_checkpoint_output_segments: storage.last_checkpoint_output_segments,
            storage_last_checkpoint_max_buffered_rows: storage.last_checkpoint_max_buffered_rows,
            storage_last_checkpoint_max_buffered_bytes: storage.last_checkpoint_max_buffered_bytes,
            storage_last_checkpoint_encoded_bytes: storage.last_checkpoint_encoded_bytes,
            storage_last_checkpoint_elapsed_micros: storage.last_checkpoint_elapsed_micros,
            storage_row_group_cache_registered_segments: storage
                .row_group_cache_registered_segments,
            storage_row_group_cache_registered_groups: storage.row_group_cache_registered_groups,
            storage_row_group_cache_registered_estimated_bytes: storage
                .row_group_cache_registered_estimated_bytes,
            storage_row_group_cache_groups: storage.row_group_cache_groups,
            storage_row_group_cache_estimated_bytes: storage.row_group_cache_estimated_bytes,
            storage_row_group_cache_pinned_groups: storage.row_group_cache_pinned_groups,
            storage_row_group_cache_authority_metadata_entries: storage
                .row_group_cache_authority_metadata_entries,
            storage_row_group_cache_authority_metadata_bytes: storage
                .row_group_cache_authority_metadata_bytes,
            storage_row_group_cache_authority_metadata_pinned_entries: storage
                .row_group_cache_authority_metadata_pinned_entries,
            storage_row_group_cache_authority_metadata_hits: storage
                .row_group_cache_authority_metadata_hits,
            storage_row_group_cache_authority_metadata_misses: storage
                .row_group_cache_authority_metadata_misses,
            storage_row_group_cache_authority_metadata_insertions: storage
                .row_group_cache_authority_metadata_insertions,
            storage_row_group_cache_authority_metadata_evictions: storage
                .row_group_cache_authority_metadata_evictions,
            storage_row_group_cache_authority_metadata_oversized_bypasses: storage
                .row_group_cache_authority_metadata_oversized_bypasses,
            storage_row_group_cache_authority_metadata_capacity_bypasses: storage
                .row_group_cache_authority_metadata_capacity_bypasses,
            storage_row_group_cache_authority_metadata_duplicate_loads: storage
                .row_group_cache_authority_metadata_duplicate_loads,
            storage_row_group_cache_authority_metadata_pinned_eviction_skips: storage
                .row_group_cache_authority_metadata_pinned_eviction_skips,
            storage_row_group_cache_authority_metadata_resident_loads: storage
                .row_group_cache_authority_metadata_resident_loads,
            storage_row_group_cache_authority_metadata_transient_loads: storage
                .row_group_cache_authority_metadata_transient_loads,
            storage_row_group_cache_authority_metadata_loader_failures: storage
                .row_group_cache_authority_metadata_loader_failures,
            storage_row_group_cache_authority_metadata_memory_rejections: storage
                .row_group_cache_authority_metadata_memory_rejections,
            storage_row_group_cache_hits: storage.row_group_cache_hits,
            storage_row_group_cache_misses: storage.row_group_cache_misses,
            storage_row_group_cache_insertions: storage.row_group_cache_insertions,
            storage_row_group_cache_evictions: storage.row_group_cache_evictions,
            storage_row_group_cache_oversized_bypasses: storage.row_group_cache_oversized_bypasses,
            storage_row_group_cache_capacity_bypasses: storage.row_group_cache_capacity_bypasses,
            storage_row_group_cache_duplicate_decodes: storage.row_group_cache_duplicate_decodes,
            storage_row_group_cache_pinned_eviction_skips: storage
                .row_group_cache_pinned_eviction_skips,
            storage_row_group_cache_resident_loads: storage.row_group_cache_resident_loads,
            storage_row_group_cache_transient_loads: storage.row_group_cache_transient_loads,
            storage_row_group_cache_loader_failures: storage.row_group_cache_loader_failures,
            storage_row_group_cache_memory_rejections: storage.row_group_cache_memory_rejections,
            storage_row_group_cache_resident_memory_used_bytes: storage
                .row_group_cache_resident_memory_used_bytes,
            storage_row_group_cache_resident_memory_peak_bytes: storage
                .row_group_cache_resident_memory_peak_bytes,
            storage_row_group_cache_resident_memory_limit_bytes: storage
                .row_group_cache_resident_memory_limit_bytes,
            storage_row_group_cache_transient_memory_used_bytes: storage
                .row_group_cache_transient_memory_used_bytes,
            storage_row_group_cache_transient_memory_peak_bytes: storage
                .row_group_cache_transient_memory_peak_bytes,
            storage_row_group_cache_transient_memory_limit_bytes: storage
                .row_group_cache_transient_memory_limit_bytes,
            storage_source_buffer_memory: storage.source_buffer_memory,
            storage_source_buffer_memory_rejections: storage.source_buffer_memory_rejections,
            storage_lazy_extent_memory: storage.lazy_extent_memory,
            storage_lazy_extent_memory_rejections: storage.lazy_extent_memory_rejections,
            storage_lazy_decode_memory: storage.lazy_decode_memory,
            storage_lazy_decode_memory_rejections: storage.lazy_decode_memory_rejections,
            storage_encode_buffered_memory: storage.encode_buffered_memory,
            storage_encode_buffered_memory_rejections: storage.encode_buffered_memory_rejections,
            storage_encode_scratch_memory: storage.encode_scratch_memory,
            storage_encode_scratch_memory_rejections: storage.encode_scratch_memory_rejections,
            storage_source_file_readers: storage.source_file_readers,
            storage_source_memory_readers: storage.source_memory_readers,
            storage_source_other_readers: storage.source_other_readers,
            storage_source_format_v2_readers: storage.source_format_v2_readers,
            storage_source_format_v3_readers: storage.source_format_v3_readers,
            storage_segment_full_opens: storage.segment_full_opens,
            storage_segment_deferred_opens: storage.segment_deferred_opens,
            storage_segment_full_verifications: storage.segment_full_verifications,
            storage_segment_full_verification_failures: storage.segment_full_verification_failures,
            storage_deferred_open_payload_pages: storage.deferred_open_payload_pages,
            storage_deferred_open_payload_bytes: storage.deferred_open_payload_bytes,
            storage_deferred_open_coalesced_groups: storage.deferred_open_coalesced_groups,
            storage_deferred_open_legacy_groups: storage.deferred_open_legacy_groups,
            storage_deferred_open_metadata_bytes: storage.deferred_open_metadata_bytes,
            storage_source_schema_summary_available_groups: storage
                .source_schema_summary_available_groups,
            storage_source_schema_summary_unavailable_groups: storage
                .source_schema_summary_unavailable_groups,
            storage_source_schema_summary_retained_bytes: storage
                .source_schema_summary_retained_bytes,
            storage_source_read_calls: storage.source_read_calls,
            storage_source_read_bytes: storage.source_read_bytes,
            storage_source_read_errors: storage.source_read_errors,
            storage_source_backend_calls: storage.source_backend_calls,
            storage_source_backend_interrupts: storage.source_backend_interrupts,
            storage_source_backend_short_progress: storage.source_backend_short_progress,
            storage_filter: storage.filter,
            storage_filter_cache: storage.filter_cache,
            storage_range_sources: storage.range_sources,
            storage_lazy_metadata_read_calls: storage.lazy_metadata_read_calls,
            storage_lazy_metadata_read_bytes: storage.lazy_metadata_read_bytes,
            storage_lazy_payload_materializations: storage.lazy_payload_materializations,
            storage_lazy_payload_read_pages: storage.lazy_payload_read_pages,
            storage_lazy_payload_read_extents: storage.lazy_payload_read_extents,
            storage_lazy_payload_extent_cache_hits: storage.lazy_payload_extent_cache_hits,
            storage_lazy_payload_read_bytes: storage.lazy_payload_read_bytes,
            storage_lazy_payload_decoded_bytes: storage.lazy_payload_decoded_bytes,
            storage_lazy_payload_available_bytes: storage.lazy_payload_available_bytes,
            storage_lazy_payload_materialized_bytes: storage.lazy_payload_materialized_bytes,
            storage_lazy_payload_errors: storage.lazy_payload_errors,
            storage_payload_codec: storage.payload_codec,
            storage_active_runs,
            storage_freezes_total: storage.freezes_total,
            storage_compactions_total: storage.compactions_total,
            storage_last_compaction_input_rows: storage.last_compaction_input_rows,
            storage_last_compaction_input_bytes: storage.last_compaction_input_bytes,
            storage_last_compaction_output_rows: storage.last_compaction_output_rows,
            storage_last_compaction_output_bytes: storage.last_compaction_output_bytes,
            storage_last_compaction_max_buffered_rows: storage.last_compaction_max_buffered_rows,
            storage_last_compaction_max_buffered_bytes: storage.last_compaction_max_buffered_bytes,
            storage_last_compaction_elapsed_micros: storage.last_compaction_elapsed_micros,
            storage_compaction_max_input_rows: storage.compaction_max_input_rows,
            storage_compaction_max_input_bytes: storage.compaction_max_input_bytes,
            storage_compaction_max_buffered_rows: storage.compaction_max_buffered_rows,
            storage_compaction_max_buffered_bytes: storage.compaction_max_buffered_bytes,
            storage_retired_pending: storage.retired_pending,
            storage_reclaim_lease_skips_total: storage.lease_skips_total,
            storage_quarantined_files_total: storage.quarantined_files_total,
            storage_quarantined_bytes_total: storage.quarantined_bytes_total,
            storage_purged_files_total: storage.purged_files_total,
            storage_purged_bytes_total: storage.purged_bytes_total,
            storage_orphan_reconciled_total: storage.orphan_reconciled_total,
            storage_active_bytes: storage.active_bytes,
            storage_managed_bytes: storage.managed_bytes,
            storage_physical_amplification_millis: storage.physical_amplification_millis,
            storage_maintenance_last_error_code: storage.last_error_code,
            storage_publication: storage.publication,
            wal,
            recovery: self.recovery_stats.clone(),
            resource_governor: self.resource_governor.snapshot().map_err(storage_error)?,
            page_codec_memory: self.page_codecs.memory_snapshot(),
            device_io_registry: self.device_io_runtime.snapshot()?,
        })
    }

    pub fn is_ready(&self) -> bool {
        self.metrics.ready.load(Ordering::Acquire)
            && self.storage.is_write_healthy()
            && self.wal_health.is_healthy()
    }

    pub fn is_writable(&self) -> bool {
        self.is_ready() && self.config.access_mode.writable()
    }

    pub fn verify(&self) -> Result<VerificationReport> {
        self.verify_internal(None)
    }

    pub(crate) fn verify_with_deadline(&self, deadline: Deadline) -> Result<VerificationReport> {
        self.verify_internal(Some(deadline))
    }

    fn verify_internal(&self, deadline: Option<Deadline>) -> Result<VerificationReport> {
        verification::check_deadline(deadline)?;
        let _commit_guard = self.lock_consistent_read()?;
        verification::check_deadline(deadline)?;
        let (expected, recovery_memory) = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            (wal.snapshot(), wal.recovery_memory().clone())
        };
        verification::check_deadline(deadline)?;
        let index_scrubs = verification::scrub_active_indexes(self, deadline)?;
        verification::check_deadline(deadline)?;
        match deadline {
            Some(deadline) => self
                .storage
                .verify_active_files_with_deadline(deadline)
                .map_err(|error| {
                    if error.code == "DEADLINE_EXCEEDED" || deadline.check().is_err() {
                        Error::DeadlineExceeded
                    } else {
                        storage_error(error)
                    }
                })?,
            None => self.storage.verify_active_files().map_err(storage_error)?,
        }
        verification::check_deadline(deadline)?;
        {
            let state = self.state.read().map_err(lock_error)?;
            authority::verify_identity_coverage(
                &self.storage,
                state.commit_seq,
                deadline.unwrap_or_else(|| Deadline::after(Duration::from_secs(30))),
            )?;
            match deadline {
                Some(deadline) => observation_quarantine::verify_persistent_schedule_with_deadline(
                    &self.storage,
                    &state,
                    deadline,
                )?,
                None => observation_quarantine::verify_persistent_schedule(&self.storage, &state)?,
            }
        }
        verification::check_deadline(deadline)?;
        let mut report = recovery::verify_stream(
            &self.config,
            &expected,
            recovery::VerifyResources {
                storage: &self.storage,
                catalog_memory: self.resource_governor.retained_memory(),
                device_io: self.resource_governor.device_io(),
                recovery_memory: &recovery_memory,
                page_codecs: &self.page_codecs,
                namespace_counters: Some(&self.recovery_pack_namespace),
                consolidation_replay_memory: &self.memory_consolidation_replay_memory,
            },
            deadline,
        )?;
        verification::check_deadline(deadline)?;
        report.index_checked_files = index_scrubs.checked_files;
        report.index_checked_entries = index_scrubs.checked_entries;
        report.index_checked_pages = index_scrubs.checked_pages;
        report.index_checked_bytes = index_scrubs.checked_bytes;
        report.index_scrubs = index_scrubs.indexes;
        Ok(report)
    }

    pub fn checkpoint(&self) -> Result<StorageCheckpointReport> {
        let _commit_guard = self.lock_commit()?;
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let mut wal = self.wal.lock().map_err(lock_error)?;
        wal.sync()?;
        let expected = wal.snapshot();
        if expected.head != seq {
            return Err(corrupt_message(
                "State and WAL heads disagree before checkpoint",
            ));
        }
        let checkpoint = self
            .storage
            .checkpoint(CommitSeq(seq))
            .map_err(storage_error)?;
        let (retention_anchor, recovery_pack_bytes, retired_wal_segments_pending) = if seq == 0 {
            (0, 0, 0)
        } else {
            let published = recovery::publish_checkpoint_pack(
                &self.config,
                &expected,
                &self.storage,
                recovery::CheckpointPackResources {
                    device_io: self.resource_governor.device_io(),
                    recovery_memory: wal.recovery_memory(),
                    proof_memory: &self.recovery_proof_memory,
                    page_codecs: &self.page_codecs,
                    capacity_counters: &self.recovery_pack_capacity,
                    namespace_counters: &self.recovery_pack_namespace,
                },
            )?;
            let anchor = recovery_pack::anchor_from_descriptor(&published.descriptor)?;
            let publication = wal.advance_retention(anchor)?;
            let pack_reclaim = recovery_pack::reconcile(
                &self.config.data_dir,
                &self.config.recovery.pack,
                Some(&published.descriptor),
                self.resource_governor.device_io(),
                cognivium_resource_governor::IoContext::maintenance(),
                &self.recovery_pack_namespace,
            )
            .unwrap_or_else(|_| cognivium_recovery_pack_local::ReclaimReport {
                pending_files: 1,
                last_error_code: Some("RECOVERY_PACK_RECLAIM_SCAN".into()),
                ..Default::default()
            });
            let wal_reclaim = wal.reconcile_unreferenced_segments().unwrap_or_else(|_| {
                cognivium_wal::WalReclaimReport {
                    pending_segments: 1,
                    last_error_code: Some("WAL_RECLAIM_SCAN".into()),
                    ..Default::default()
                }
            });
            self.metrics
                .wal_reclaimed_segments
                .fetch_add(wal_reclaim.deleted_segments, Ordering::Relaxed);
            self.metrics
                .wal_reclaimed_bytes
                .fetch_add(wal_reclaim.deleted_bytes, Ordering::Relaxed);
            self.metrics.wal_reclaim_pending.store(
                wal_reclaim
                    .pending_segments
                    .saturating_add(wal_reclaim.pending_temporaries)
                    .saturating_add(u64::from(wal_reclaim.directory_sync_pending)),
                Ordering::Relaxed,
            );
            self.metrics
                .recovery_pack_reclaimed_files
                .fetch_add(pack_reclaim.deleted_files, Ordering::Relaxed);
            self.metrics
                .recovery_pack_reclaimed_bytes
                .fetch_add(pack_reclaim.deleted_bytes, Ordering::Relaxed);
            self.metrics.recovery_pack_reclaim_pending.store(
                pack_reclaim
                    .pending_files
                    .saturating_add(u64::from(pack_reclaim.directory_sync_pending)),
                Ordering::Relaxed,
            );
            (
                publication.anchor.commit_seq,
                publication.anchor.artifact_bytes,
                usize::try_from(
                    wal_reclaim
                        .pending_segments
                        .saturating_add(wal_reclaim.pending_temporaries)
                        .saturating_add(u64::from(wal_reclaim.directory_sync_pending)),
                )
                .unwrap_or(usize::MAX),
            )
        };
        Ok(StorageCheckpointReport {
            commit_seq: checkpoint.commit_seq.0,
            manifest_digest: format!(
                "{}:{}",
                checkpoint.manifest_digest.algorithm, checkpoint.manifest_digest.value
            ),
            retention_anchor,
            recovery_pack_bytes,
            retired_wal_segments_pending,
        })
    }

    /// Administrative physical-key maintenance. This does not advance the WAL
    /// reclamation anchor and must not be exposed as a tenant object-ID API.
    pub fn checkpoint_range(
        &self,
        range: &cognivium_storage_api::CheckpointRange,
        through: Option<u64>,
    ) -> Result<cognivium_storage_api::RangeCheckpoint> {
        let _commit_guard = self.lock_commit()?;
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        self.storage
            .checkpoint_range(range, CommitSeq(through.unwrap_or(head)))
            .map_err(|error| match error.code.as_str() {
                "INVALID_CHECKPOINT_RANGE" | "SNAPSHOT_TOO_NEW" | "CHECKPOINT_REGRESSION" => {
                    Error::InvalidInput(format!("{}: {}", error.code, error.message))
                }
                _ => storage_error(error),
            })
    }
}

#[derive(Debug, Serialize)]
pub struct StorageCheckpointReport {
    pub commit_seq: u64,
    pub manifest_digest: String,
    pub retention_anchor: u64,
    pub recovery_pack_bytes: u64,
    pub retired_wal_segments_pending: usize,
}
