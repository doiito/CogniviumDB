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
        let authority =
            authority::AuthoritySnapshot::capture(&self.storage, state.commit_seq, snapshot)?;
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
                let supporting: Vec<_> = state
                    .claim_versions
                    .iter()
                    .filter(|claim| {
                        claim.tenant_id == tenant
                            && claim.visible_at(state.commit_seq, valid_time)
                            && claim.subject == input.subject
                            && claim.predicate == input.predicate
                            && claim.object == input.object
                    })
                    .map(|claim| claim.id.clone())
                    .collect();
                let contradicted = state.claim_versions.iter().any(|claim| {
                    claim.tenant_id == tenant
                        && claim.visible_at(state.commit_seq, valid_time)
                        && claim.subject == input.subject
                        && claim.predicate == input.predicate
                        && claim.object != input.object
                });
                let verdict = if !supporting.is_empty() {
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
                }
            })
            .collect())
    }

    pub fn outbox(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<OutboxEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .outbox
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > after_seq)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn audit(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<AuditEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .audits
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > after_seq)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn metrics(&self) -> Result<MetricsSnapshot> {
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
        let claim_graph_index = self.claim_graph_index.read().map_err(lock_error)?;
        let claim_graph_index_delta_seq = claim_graph_index.watermark().delta_seq.0;
        let claim_graph_index_generation = claim_graph_index.descriptor().generation.0;
        let resource_index = self.resource_index.read().map_err(lock_error)?;
        let resource_index_delta_seq = resource_index.watermark().delta_seq.0;
        let resource_index_generation = resource_index.descriptor().generation.0;
        let storage = self.storage.maintenance_snapshot().map_err(storage_error)?;
        let storage_active_runs = storage.levels.iter().try_fold(0usize, |total, level| {
            total
                .checked_add(level.runs)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "storage run metric overflow".into(),
                })
        })?;
        Ok(MetricsSnapshot {
            commit_seq: state.commit_seq,
            observations: state.observations.len(),
            claims: state.claims.len(),
            evidence: state.evidence.len(),
            resources: state
                .resources
                .values()
                .filter(|item| !item.deleted)
                .count(),
            memories: state
                .memories
                .values()
                .filter(|item| !item.deleted && item.expires_at.is_none_or(|expiry| now < expiry))
                .count(),
            provenance_refs: state.provenance.len(),
            execution_receipts: state.receipts.len(),
            semantic_documents: state
                .semantic_documents
                .values()
                .filter(|item| !item.deleted)
                .count(),
            derived_semantics: state
                .derived_semantics
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            projection_rows: state
                .projection_rows
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            outbox_pending: state.outbox.len(),
            outbox_consumer_lag_max: state
                .outbox_cursors
                .values()
                .map(|cursor| state.commit_seq.saturating_sub(cursor.acknowledged_seq))
                .max()
                .unwrap_or(0),
            ingested_total: self.metrics.ingested.load(Ordering::Relaxed),
            rejected_total: self.metrics.rejected.load(Ordering::Relaxed),
            reviewed_total: self.metrics.reviewed.load(Ordering::Relaxed),
            queries_total: self.metrics.queries.load(Ordering::Relaxed),
            recoveries_total: self.metrics.recoveries.load(Ordering::Relaxed),
            index_artifact_opens_total: self.metrics.index_artifact_opens.load(Ordering::Relaxed),
            index_artifact_fallbacks_total: self
                .metrics
                .index_artifact_fallbacks
                .load(Ordering::Relaxed),
            index_artifact_quarantines_total: self
                .metrics
                .index_artifact_quarantines
                .load(Ordering::Relaxed),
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
            index_rebuild_pending,
            index_rebuild_oldest_lag,
            ready: self.is_ready(),
            index_delta_seq: claim_index_delta_seq,
            claim_index_generation,
            claim_vector_index_delta_seq,
            claim_vector_index_generation,
            claim_graph_index_delta_seq,
            claim_graph_index_generation,
            resource_index_delta_seq,
            resource_index_generation,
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
            storage_row_group_cache_hits: storage.row_group_cache_hits,
            storage_row_group_cache_misses: storage.row_group_cache_misses,
            storage_row_group_cache_insertions: storage.row_group_cache_insertions,
            storage_row_group_cache_evictions: storage.row_group_cache_evictions,
            storage_row_group_cache_oversized_bypasses: storage.row_group_cache_oversized_bypasses,
            storage_row_group_cache_capacity_bypasses: storage.row_group_cache_capacity_bypasses,
            storage_row_group_cache_duplicate_decodes: storage.row_group_cache_duplicate_decodes,
            storage_row_group_cache_pinned_eviction_skips: storage
                .row_group_cache_pinned_eviction_skips,
            storage_source_file_readers: storage.source_file_readers,
            storage_source_memory_readers: storage.source_memory_readers,
            storage_source_other_readers: storage.source_other_readers,
            storage_source_format_v2_readers: storage.source_format_v2_readers,
            storage_source_format_v3_readers: storage.source_format_v3_readers,
            storage_source_read_calls: storage.source_read_calls,
            storage_source_read_bytes: storage.source_read_bytes,
            storage_source_read_errors: storage.source_read_errors,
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
        })
    }

    pub fn is_ready(&self) -> bool {
        self.metrics.ready.load(Ordering::Acquire)
            && self.storage.is_write_healthy()
            && self.wal_health.is_healthy()
    }

    pub fn verify(&self) -> Result<VerificationReport> {
        let _commit_guard = self.lock_commit()?;
        self.wal.lock().map_err(lock_error)?.sync()?;
        let records = wal::verify_with_config(&self.config.data_dir, &self.config.wal)?;
        verify_records(&records)
    }

    pub fn checkpoint(&self) -> Result<StorageCheckpointReport> {
        let _commit_guard = self.lock_commit()?;
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let checkpoint = self
            .storage
            .checkpoint(CommitSeq(seq))
            .map_err(storage_error)?;
        Ok(StorageCheckpointReport {
            commit_seq: checkpoint.commit_seq.0,
            manifest_digest: format!(
                "{}:{}",
                checkpoint.manifest_digest.algorithm, checkpoint.manifest_digest.value
            ),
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

    pub fn backup(&self, output: &Path) -> Result<BackupManifest> {
        let _commit_guard = self.lock_commit()?;
        let wal_files = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            wal.backup_files()?
        };
        let storage_backup = self.storage.backup_view().map_err(storage_error)?;
        fs::create_dir(output).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                Error::Conflict("backup target already exists".into())
            } else {
                error.into()
            }
        })?;
        fs::create_dir(output.join("wal"))?;
        if !storage_backup.files().is_empty() {
            fs::create_dir(output.join("base"))?;
        }
        let backup_artifact_store =
            LocalArtifactStore::open(output.join("index-artifacts")).map_err(index_error)?;
        let artifact_records = {
            let state = self.state.read().map_err(lock_error)?;
            ["claim-fulltext", "claim-vector", "claim-graph"]
                .into_iter()
                .map(|id| {
                    state
                        .index_catalog
                        .records(&IndexId::parse(id).map_err(index_error)?)
                        .map_err(index_error)
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .filter(|record| {
                    record.artifact.is_some() && record.state != LifecycleState::Reclaimed
                })
                .collect::<Vec<_>>()
        };
        for record in artifact_records {
            let binding = record.artifact.as_ref().expect("filtered artifact binding");
            let key = ArtifactKey {
                index_id: record.descriptor.id,
                generation: record.descriptor.generation,
            };
            let snapshot = self
                .artifact_store
                .open(&key, &binding.manifest_digest)
                .map_err(index_error)?;
            let copied = backup_artifact_store
                .publish(snapshot.manifest.body.seed, snapshot.files)
                .map_err(index_error)?;
            if copied.manifest_digest != binding.manifest_digest {
                return Err(corrupt_message(
                    "backup artifact manifest changed during replication",
                ));
            }
        }
        let mut files = vec![
            (self.config.data_dir.join("FORMAT"), output.join("FORMAT")),
            (self.config.data_dir.join("CURRENT"), output.join("CURRENT")),
        ];
        files.extend(wal_files.into_iter().map(|source| {
            let name = source.file_name().expect("WAL file has name");
            (source.clone(), output.join("wal").join(name))
        }));
        files.extend(storage_backup.files().iter().map(|source| {
            let name = source.file_name().expect("storage file has name");
            (source.clone(), output.join("base").join(name))
        }));
        let mut entries = BTreeMap::new();
        for (source, target) in files {
            fs::copy(&source, &target)?;
            let bytes = fs::read(&target)?;
            entries.insert(
                target
                    .strip_prefix(output)
                    .unwrap_or(&target)
                    .display()
                    .to_string(),
                BackupFile {
                    bytes: bytes.len() as u64,
                    blake3: blake3::hash(&bytes).to_hex().to_string(),
                },
            );
        }
        for target in regular_files_below(&output.join("index-artifacts/generations"))? {
            let bytes = fs::read(&target)?;
            entries.insert(
                target
                    .strip_prefix(output)
                    .unwrap_or(&target)
                    .display()
                    .to_string(),
                BackupFile {
                    bytes: bytes.len() as u64,
                    blake3: blake3::hash(&bytes).to_hex().to_string(),
                },
            );
        }
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let manifest = BackupManifest {
            format_version: 1,
            commit_seq: seq,
            created_at: now_millis(),
            files: entries,
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let temporary = output.join("BACKUP-MANIFEST.json.tmp");
        let final_path = output.join("BACKUP-MANIFEST.json");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(temporary, final_path)?;
        OpenOptions::new().read(true).open(output)?.sync_all()?;
        Ok(manifest)
    }
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub valid: bool,
    pub transaction_count: usize,
    pub commit_seq: u64,
    pub claims: usize,
    pub evidence: usize,
}

#[derive(Debug, Serialize)]
pub struct StorageCheckpointReport {
    pub commit_seq: u64,
    pub manifest_digest: String,
}
#[derive(Debug, Serialize)]
pub struct BackupFile {
    pub bytes: u64,
    pub blake3: String,
}
#[derive(Debug, Serialize)]
pub struct BackupManifest {
    pub format_version: u16,
    pub commit_seq: u64,
    pub created_at: TimestampMillis,
    pub files: BTreeMap<String, BackupFile>,
}

pub(super) fn regular_files_below(root: &Path) -> Result<Vec<PathBuf>> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut directories = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_symlink() {
                return Err(corrupt_message("backup tree contains a symbolic link"));
            }
            if metadata.is_dir() {
                directories.push(entry.path());
            } else if metadata.is_file() {
                files.push(entry.path());
            } else {
                return Err(corrupt_message("backup tree contains a special file"));
            }
        }
    }
    files.sort();
    Ok(files)
}
