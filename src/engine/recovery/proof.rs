//! Bounded recovery proof construction, checkpoint comparison and replay.
use super::proof_memory::CANONICAL_BUFFER_BYTES;
use super::*;
use cognivium_common::{
    MemoryReservation, StableError,
    ordinal_proof::OrdinalProofTable,
    stream_io::{BorrowedBufWriter, DigestWriter},
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    PackDescriptor, RecoveryPackCodecUsage, RecoveryPackNamespaceCounters, RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_api::{SnapshotReader, SnapshotRow};

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryConfig {
    pub proof_budget_bytes: usize,
    pub pack: RecoveryPackConfig,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            proof_budget_bytes: 64 * 1024 * 1024,
            pack: RecoveryPackConfig::default(),
        }
    }
}

impl RecoveryConfig {
    pub fn validate(&self) -> Result<()> {
        if !(64..=1024 * 1024 * 1024).contains(&self.proof_budget_bytes) {
            return Err(Error::InvalidInput(
                "recovery proof budget must be 64 bytes..1 GiB".into(),
            ));
        }
        self.pack
            .validate()
            .map_err(|error| Error::InvalidInput(error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security_history_backfill: Option<authority::SecurityHistoryBackfillReport>,
    pub wal_records: u64,
    pub retained_wal_records: u64,
    pub recovery_pack_records: u64,
    pub recovery_pack_bytes: u64,
    pub recovery_pack_pages: u64,
    pub recovery_pack_raw_pages: u64,
    pub recovery_pack_compressed_pages: u64,
    pub recovery_pack_codec: RecoveryPackCodecUsage,
    pub recovery_anchor: u64,
    pub checkpoint_records: u64,
    pub proof_capacity_bytes: usize,
    pub proof_budget_bytes: usize,
    pub wal_scan_passes: u64,
    pub recovery_pack_scan_passes: u64,
    pub canonical_bytes_hashed: u64,
    pub projection_source_digest: Digest,
    pub projection_event_shape: cognivium_external_sort::SourceShape,
    pub canonical_buffer_bytes: usize,
    pub proof_memory_charged_bytes: usize,
    pub proof_memory_peak_bytes: usize,
    pub proof_memory_limit_bytes: usize,
    pub proof_memory_allocation_admissions: u64,
    pub identity_prefix_scan_passes: u64,
    pub identity_prefix_migrated_head: Option<u64>,
}

pub(in crate::engine) struct RecoveryProof {
    prefix: Option<OrdinalProofTable>,
    tail: Option<OrdinalProofTable>,
    pack: Option<PackDescriptor>,
    pack_codec_usage: RecoveryPackCodecUsage,
    pub(super) canonical_bytes: u64,
    budget: usize,
    page_codecs: PageCodecRuntime,
    namespace_counters: Option<Arc<RecoveryPackNamespaceCounters>>,
    memory: RecoveryProofMemory,
    canonical_buffer: Vec<u8>,
    _canonical_reservation: MemoryReservation,
    observed_table_allocations: u64,
    completed: bool,
    contains_labels: bool,
}

impl RecoveryProof {
    #[cfg(test)]
    pub fn new(config: &RecoveryConfig) -> Result<Self> {
        let memory = RecoveryProofMemory::standalone(config)?;
        Self::new_with_resources(config, PageCodecRuntime::isolated_with_builtins(), memory)
    }

    pub fn new_with_resources(
        config: &RecoveryConfig,
        page_codecs: PageCodecRuntime,
        memory: RecoveryProofMemory,
    ) -> Result<Self> {
        config.validate()?;
        memory.begin();
        let mut canonical_reservation = memory.reserve_canonical_buffer()?;
        let mut canonical_buffer = Vec::new();
        canonical_buffer
            .try_reserve_exact(CANONICAL_BUFFER_BYTES)
            .map_err(|_| memory.allocation_failed())?;
        if canonical_buffer.capacity() > CANONICAL_BUFFER_BYTES {
            memory.grow_canonical_buffer(
                &mut canonical_reservation,
                canonical_buffer.capacity() - CANONICAL_BUFFER_BYTES,
            )?;
        }
        canonical_buffer.resize(CANONICAL_BUFFER_BYTES, 0);
        Ok(Self {
            prefix: None,
            tail: None,
            pack: None,
            pack_codec_usage: RecoveryPackCodecUsage::default(),
            canonical_bytes: 0,
            budget: config.proof_budget_bytes,
            page_codecs,
            namespace_counters: None,
            memory,
            canonical_buffer,
            _canonical_reservation: canonical_reservation,
            observed_table_allocations: 0,
            completed: false,
            contains_labels: false,
        })
    }

    pub fn with_namespace_counters(mut self, counters: Arc<RecoveryPackNamespaceCounters>) -> Self {
        self.namespace_counters = Some(counters);
        self
    }

    fn table_accounting(&self) -> (u64, usize) {
        [&self.prefix, &self.tail].into_iter().flatten().fold(
            (0_u64, 0_usize),
            |(count, maximum), table| {
                (
                    count.saturating_add(table.allocation_count()),
                    maximum.max(table.maximum_allocation_request_bytes()),
                )
            },
        )
    }

    fn observe_table_allocations(&mut self) {
        let (allocations, maximum) = self.table_accounting();
        let new = allocations.saturating_sub(self.observed_table_allocations);
        if new != 0 {
            self.memory.observe_table_allocations(new, maximum);
            self.observed_table_allocations = allocations;
        }
    }

    pub(in crate::engine) fn complete_verification(&mut self) {
        if !self.completed {
            self.observe_table_allocations();
            self.memory.complete();
            self.completed = true;
        }
    }

    pub(super) fn fingerprint(&mut self, record: &DurableRecord) -> Result<[u8; 32]> {
        self.contains_labels |= matches!(record,DurableRecord::Integration(r) if matches!(r.operation,IntegrationOperation::UpdateObjectLabels{..} | IntegrationOperation::CreateLabeledResource{..}));
        if !record.supported_format_pair() {
            return Err(Error::IncompatibleFormat(format!(
                "durable record version {}",
                record.format_version()
            )));
        }
        let mut sink = DigestWriter::default();
        {
            let mut writer = BorrowedBufWriter::new(&mut sink, &mut self.canonical_buffer)?;
            serde_json::to_writer(&mut writer, record)?;
            let _ = writer.finish()?;
        }
        let (digest, bytes) = sink.finish();
        self.canonical_bytes = self
            .canonical_bytes
            .checked_add(bytes)
            .ok_or_else(|| corrupt_message("recovery canonical byte counter overflow"))?;
        Ok(digest)
    }

    pub fn append(&mut self, record: DurableRecord) -> Result<()> {
        self.append_with_digest(&record).map(|_| ())
    }

    pub(in crate::engine) fn append_with_digest(
        &mut self,
        record: &DurableRecord,
    ) -> Result<[u8; 32]> {
        let digest = self.fingerprint(record)?;
        if self.tail.is_none() {
            self.tail = Some(
                OrdinalProofTable::with_first_and_memory(
                    record.commit_seq(),
                    self.budget,
                    self.memory.budget(),
                )
                .map_err(|error| observed_proof_error(&self.memory, error))?,
            );
            self.observe_table_allocations();
        }
        let result = self
            .tail
            .as_mut()
            .expect("tail initialized")
            .append(record.commit_seq(), digest)
            .map_err(|error| observed_proof_error(&self.memory, error));
        self.observe_table_allocations();
        result.map(|()| digest)
    }

    pub fn attach_anchor(
        &mut self,
        database_dir: &Path,
        config: &RecoveryConfig,
        anchor: Option<&cognivium_wal::WalRetentionAnchor>,
        device_io: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<authority::AuthorityProjectionSourceDigest> {
        let mut projection_source = authority::AuthorityProjectionSourceDigest::empty();
        let Some(anchor) = anchor else {
            if self
                .tail
                .as_ref()
                .is_some_and(|tail| tail.first_ordinal() != 1)
            {
                return Err(corrupt_message("unanchored WAL does not start at commit 1"));
            }
            return Ok(projection_source);
        };
        let descriptor = recovery_pack::descriptor_from_anchor(anchor)?;
        let expected_tail = anchor
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| corrupt_message("recovery anchor exhausts commit sequence"))?;
        if self
            .tail
            .as_ref()
            .is_some_and(|tail| tail.first_ordinal() != expected_tail)
        {
            return Err(corrupt_message(
                "retained WAL does not begin after the recovery anchor",
            ));
        }
        let tail_bytes = self
            .tail
            .as_ref()
            .map_or(0, OrdinalProofTable::allocated_bytes);
        let remaining = self.budget.checked_sub(tail_bytes).ok_or_else(|| {
            proof_error(StableError::new(
                "ORDINAL_PROOF_BUDGET",
                "retained WAL proof exceeds recovery budget",
            ))
        })?;
        let mut prefix = OrdinalProofTable::new_with_memory(remaining, self.memory.budget())
            .map_err(|error| observed_proof_error(&self.memory, error))?;
        let proof_memory = self.memory.clone();
        let mut observed_prefix_allocations = 0_u64;
        observe_table_growth(&proof_memory, &prefix, &mut observed_prefix_allocations);
        let page_codecs = self.page_codecs.clone();
        let namespace_counters = self.namespace_counters.clone();
        let mut resources = RecoveryPackResources::new(device_io, context, &page_codecs);
        if let Some(counters) = namespace_counters.as_deref() {
            resources = resources.with_namespace_counters(counters);
        }
        let inspection = recovery_pack::visit(
            database_dir,
            &config.pack,
            &descriptor,
            resources,
            |physical_seq, payload| {
                let record = decode_pack_record(physical_seq, payload, |bytes| {
                    self.memory.budget().reserve(bytes)
                })?;
                let digest = self.fingerprint(&record)?;
                projection_source.append_digest(physical_seq, digest)?;
                let result = prefix
                    .append(physical_seq, digest)
                    .map_err(|error| observed_proof_error(&proof_memory, error));
                observe_table_growth(&proof_memory, &prefix, &mut observed_prefix_allocations);
                result
            },
        )?;
        self.pack_codec_usage
            .saturating_merge(inspection.codec_usage);
        if prefix.last_ordinal() != Some(anchor.commit_seq)
            || prefix.len() != anchor.commit_seq
            || prefix
                .allocated_bytes()
                .checked_add(tail_bytes)
                .is_none_or(|bytes| bytes > self.budget)
        {
            return Err(corrupt_message(
                "recovery pack proof does not cover its retention anchor",
            ));
        }
        self.prefix = Some(prefix);
        self.observed_table_allocations = self.table_accounting().0;
        self.pack = Some(descriptor);
        Ok(projection_source)
    }

    fn anchor(&self) -> u64 {
        self.pack.as_ref().map_or(0, |pack| pack.last_commit_seq)
    }

    fn validated_head(&self) -> Result<u64> {
        let anchor = self.anchor();
        match &self.tail {
            Some(tail) => {
                let expected = anchor
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("recovery sequence exhausted"))?;
                if tail.first_ordinal() != expected {
                    return Err(corrupt_message("recovery proof has a sequence gap"));
                }
                anchor
                    .checked_add(tail.len())
                    .ok_or_else(|| corrupt_message("recovery sequence overflow"))
            }
            None => Ok(anchor),
        }
    }

    fn matches(&self, seq: u64, digest: &[u8; 32]) -> Result<()> {
        if seq <= self.anchor() {
            self.prefix
                .as_ref()
                .ok_or_else(|| corrupt_message("recovery pack proof is missing"))?
                .matches(seq, digest)
                .map_err(proof_error)
        } else {
            self.tail
                .as_ref()
                .ok_or_else(|| corrupt_message("retained WAL proof is missing"))?
                .matches(seq, digest)
                .map_err(proof_error)
        }
    }

    fn match_and_mark(&mut self, seq: u64, digest: &[u8; 32]) -> Result<()> {
        if seq <= self.anchor() {
            self.prefix
                .as_mut()
                .ok_or_else(|| corrupt_message("recovery pack proof is missing"))?
                .match_and_mark(seq, digest)
                .map_err(proof_error)
        } else {
            self.tail
                .as_mut()
                .ok_or_else(|| corrupt_message("retained WAL proof is missing"))?
                .match_and_mark(seq, digest)
                .map_err(proof_error)
        }
    }

    fn marked(&self) -> u64 {
        self.prefix
            .as_ref()
            .map_or(0, OrdinalProofTable::marked)
            .saturating_add(self.tail.as_ref().map_or(0, OrdinalProofTable::marked))
    }

    fn allocated_bytes(&self) -> usize {
        self.prefix
            .as_ref()
            .map_or(0, OrdinalProofTable::allocated_bytes)
            .saturating_add(
                self.tail
                    .as_ref()
                    .map_or(0, OrdinalProofTable::allocated_bytes),
            )
    }

    fn checkpoint_row(&mut self, row: &SnapshotRow, head: u64) -> Result<()> {
        let record = crate::security_wire::decode_with(&row.payload, |bytes| {
            self.memory.budget().reserve(bytes)
        })?;
        let seq = record.commit_seq();
        if seq == 0
            || seq > head
            || row.commit_seq.0 != seq
            || row.schema_version != 1
            || row.type_url != "cognivium.durable_record"
            || row.resource_id.as_str() != format!("system:wal-record:{seq}")
        {
            return Err(corrupt_message(format!(
                "checkpoint row identity, schema or sequence mismatch at commit {seq}"
            )));
        }
        let digest = self.fingerprint(&record)?;
        self.match_and_mark(seq, &digest).map_err(|error| {
            corrupt_message(format!(
                "checkpoint and WAL disagree at commit {seq}: {error}"
            ))
        })
    }

    pub(in crate::engine) fn checkpoint(
        &mut self,
        snapshot: &dyn SnapshotReader,
        head: u64,
    ) -> Result<()> {
        let validated_head = self.validated_head()?;
        if head < self.anchor() || head > validated_head {
            return Err(corrupt_message(
                "checkpoint head is outside recovery pack and WAL coverage",
            ));
        }
        snapshot
            .scan_type_batches("cognivium.durable_record", 1, &mut |rows| {
                for row in rows {
                    self.checkpoint_row(row, head).map_err(|error| {
                        StableError::new("RECOVERY_CHECKPOINT", error.to_string())
                    })?;
                }
                Ok(true)
            })
            .map_err(storage_error)?;
        if self.marked() != head {
            return Err(corrupt_message(format!(
                "checkpoint sequence mismatch: expected {head} records, verified {}",
                self.marked()
            )));
        }
        Ok(())
    }

    pub fn restore(
        mut self,
        config: &DatabaseConfig,
        wal: &Wal,
        storage: &LocalStorage,
        migration_runtime: Option<&ProjectionMigrationRuntime>,
        consolidation_replay_memory: &memory_consolidation_memory::MemoryConsolidationMemory,
        catalog_memory: &cognivium_common::SharedMemoryBudget,
    ) -> Result<(State, RecoveryStats)> {
        let head = storage.head().map_err(storage_error)?.0;
        let history_deadline = migration_runtime.map(ProjectionMigrationRuntime::deadline);
        self.checkpoint(
            storage
                .snapshot(CommitSeq(head))
                .map_err(storage_error)?
                .as_ref(),
            head,
        )?;
        let mut migrate = authority::needs_migration(storage, head)?;
        let mut review_events = if let Some(deadline) = history_deadline
            && config.access_mode.writable()
            && head != 0
            && (migrate || authority::review_directory_needs_backfill(storage, head, deadline)?)
        {
            Some(authority::ReviewDirectoryEventShape::default())
        } else {
            None
        };
        let prefix_migrated = migrate && self.contains_labels;
        if prefix_migrated {
            let runtime = migration_runtime.ok_or_else(|| {
                corrupt_message("identity prefix migration runtime is unavailable")
            })?;
            super::identity_prefix::migrate(
                config,
                wal,
                storage,
                head,
                runtime,
                consolidation_replay_memory,
                catalog_memory,
                super::HistoryResources {
                    device_io: wal.device_io(),
                    recovery_memory: wal.recovery_memory(),
                    context: IoContext::maintenance(),
                    page_codecs: &self.page_codecs,
                    namespace_counters: self.namespace_counters.as_deref(),
                },
            )?;
            migrate = false;
        }
        let mut state = State::for_retention_recovery(
            catalog_memory,
            config.retention_catalog_limits,
            config.history_directory_limit(),
            config.hook_trust_roots.clone(),
            config.hook_trust_snapshot.clone(),
        )?;
        let mut projection_source = authority::AuthorityProjectionSourceDigest::empty();
        let mut projection_events = authority::MigrationEventShape::default();
        if let Some(descriptor) = self.pack.clone() {
            let page_codecs = self.page_codecs.clone();
            let namespace_counters = self.namespace_counters.clone();
            let mut resources = RecoveryPackResources::new(
                wal.device_io(),
                IoContext::commit_recovery(),
                &page_codecs,
            );
            if let Some(counters) = namespace_counters.as_deref() {
                resources = resources.with_namespace_counters(counters);
            }
            let inspection = recovery_pack::visit(
                &config.data_dir,
                &config.recovery.pack,
                &descriptor,
                resources,
                |physical_seq, payload| {
                    let record = decode_pack_record(physical_seq, payload, |bytes| {
                        wal.recovery_memory().reserve_adapter_decode(bytes)
                    })?;
                    let digest = self.fingerprint(&record)?;
                    self.matches(physical_seq, &digest)?;
                    object_labels::validate_target_history(
                        storage,
                        &record,
                        projection_source.digest(),
                        Deadline::after(Duration::from_secs(30)),
                    )?;
                    projection_source.append_digest(physical_seq, digest)?;
                    if migrate {
                        projection_events.observe(&record)?;
                    }
                    if let Some(shape) = &mut review_events {
                        shape.observe(&record)?;
                    }
                    apply_durable_record_with_replay_memory(
                        &mut state,
                        record,
                        Some(consolidation_replay_memory),
                    )
                },
            )?;
            self.pack_codec_usage
                .saturating_merge(inspection.codec_usage);
        }
        let inspection = wal::visit_records_with_resources_and_context(
            &config.data_dir,
            &config.wal,
            wal.device_io(),
            wal.recovery_memory(),
            IoContext::commit_recovery(),
            |record| {
                let seq = record.commit_seq();
                let digest = self.fingerprint(&record)?;
                self.matches(seq, &digest)?;
                object_labels::validate_target_history(
                    storage,
                    &record,
                    projection_source.digest(),
                    Deadline::after(Duration::from_secs(30)),
                )?;
                projection_source.append_digest(seq, digest)?;
                if migrate {
                    projection_events.observe(&record)?;
                }
                if let Some(shape) = &mut review_events {
                    shape.observe(&record)?;
                }
                // Validate semantic/security transitions before allowing any
                // derived Storage publication. State is private until open ends.
                let _security_record_owner =
                    security_record_memory::reserve(&record, catalog_memory)?;
                let previous = match &record {
                    DurableRecord::Integration(r) if r.operation.is_security_transaction() => {
                        state.object_policies.security_state(&r.tenant_id)?
                    }
                    _ => None,
                };
                apply_durable_record_with_replay_memory(
                    &mut state,
                    record.clone(),
                    Some(consolidation_replay_memory),
                )?;
                if seq > head {
                    let history_link = match &record {
                        DurableRecord::Integration(r) if r.operation.is_security_transaction() => {
                            Some(state.object_policies.history_link(
                                &r.tenant_id,
                                previous,
                                digest,
                            )?)
                        }
                        _ => None,
                    };
                    publish_storage_record_with_memory(
                        storage,
                        &record,
                        !migrate,
                        !config.access_mode.writable(),
                        catalog_memory,
                        history_link,
                    )?;
                }
                Ok(())
            },
        )?;
        check_inspection(&inspection, &wal.snapshot())?;
        let validated_head = self.validated_head()?;
        if state.commit_seq != validated_head || projection_source.head() != validated_head {
            return Err(corrupt_message(
                "replay state or projection digest did not reach the validated WAL head",
            ));
        }
        state.finish_retention_recovery(config.retention_catalog_limits)?;
        memory_ttl::verify_expiration_projection(&state)?;
        let expected = wal.snapshot();
        let mut visit = |visitor: &mut dyn FnMut(DurableRecord) -> Result<()>| {
            super::visit_validated_records(
                config,
                &expected,
                super::HistoryResources {
                    device_io: wal.device_io(),
                    recovery_memory: wal.recovery_memory(),
                    context: IoContext::maintenance(),
                    page_codecs: &self.page_codecs,
                    namespace_counters: self.namespace_counters.as_deref(),
                },
                visitor,
            )
        };
        if migrate {
            let migration_runtime = migration_runtime.ok_or_else(|| {
                corrupt_message("projection migration runtime is unavailable during recovery")
            })?;
            authority::migrate(
                storage,
                state.commit_seq,
                migration_runtime,
                projection_events.source_shape(),
                projection_source.digest(),
                &mut visit,
            )?;
        }
        authority::validate_coverage(storage, validated_head, projection_source.digest())?;
        let security_history_backfill = if let Some(runtime) = migration_runtime {
            authority::ensure_security_history(
                storage,
                &state.object_policies,
                runtime,
                catalog_memory,
                projection_source.digest(),
                self.canonical_bytes,
                history_deadline
                    .ok_or_else(|| corrupt_message("security history deadline is unavailable"))?,
            )?
        } else {
            None
        };
        if let (Some(shape), Some(runtime), Some(deadline)) =
            (&review_events, migration_runtime, history_deadline)
            && authority::review_directory_needs_backfill(storage, validated_head, deadline)?
        {
            authority::backfill_review_directory(
                storage,
                runtime,
                shape,
                projection_source,
                &mut visit,
                deadline,
            )?;
        }
        self.complete_verification();
        let proof_memory = self.memory.snapshot();
        let stats = RecoveryStats {
            security_history_backfill,
            wal_records: validated_head,
            retained_wal_records: self.tail.as_ref().map_or(0, OrdinalProofTable::len),
            recovery_pack_records: self.anchor(),
            recovery_pack_bytes: self.pack.as_ref().map_or(0, |pack| pack.bytes),
            recovery_pack_pages: self.pack.as_ref().map_or(0, |pack| pack.page_count),
            recovery_pack_raw_pages: self.pack.as_ref().map_or(0, |pack| pack.raw_pages),
            recovery_pack_compressed_pages: self
                .pack
                .as_ref()
                .map_or(0, |pack| pack.compressed_pages),
            recovery_pack_codec: self.pack_codec_usage,
            recovery_anchor: self.anchor(),
            checkpoint_records: self.marked(),
            proof_capacity_bytes: self.allocated_bytes(),
            proof_budget_bytes: self.budget,
            wal_scan_passes: 2,
            recovery_pack_scan_passes: u64::from(self.pack.is_some()) * 2,
            canonical_bytes_hashed: self.canonical_bytes,
            projection_source_digest: Digest::from_blake3_bytes(projection_source.digest()),
            projection_event_shape: projection_events.source_shape(),
            canonical_buffer_bytes: CANONICAL_BUFFER_BYTES,
            proof_memory_charged_bytes: proof_memory.memory.used,
            proof_memory_peak_bytes: proof_memory.memory.peak,
            proof_memory_limit_bytes: proof_memory.memory.limit,
            proof_memory_allocation_admissions: proof_memory.allocation_admissions_total,
            identity_prefix_scan_passes: if prefix_migrated { 3 } else { 0 },
            identity_prefix_migrated_head: prefix_migrated.then_some(head),
        };
        Ok((state, stats))
    }
}

pub(super) fn decode_pack_record(
    physical_seq: u64,
    payload: &[u8],
    reserve: impl FnOnce(usize) -> cognivium_common::Result<MemoryReservation>,
) -> Result<DurableRecord> {
    let record = crate::security_wire::decode_with(payload, reserve)?;
    if record.commit_seq() != physical_seq || !record.supported_format_pair() {
        return Err(corrupt_message(
            "recovery pack physical and durable record sequences disagree",
        ));
    }
    Ok(record)
}

fn observe_table_growth(
    memory: &RecoveryProofMemory,
    table: &OrdinalProofTable,
    observed: &mut u64,
) {
    let allocations = table.allocation_count();
    let new = allocations.saturating_sub(*observed);
    if new != 0 {
        memory.observe_table_allocations(new, table.maximum_allocation_request_bytes());
        *observed = allocations;
    }
}

fn observed_proof_error(memory: &RecoveryProofMemory, error: StableError) -> Error {
    memory.observe_error(&error);
    proof_error(error)
}

fn proof_error(error: StableError) -> Error {
    if error.code == "ORDINAL_PROOF_BUDGET" {
        Error::RecoveryRequired {
            code: "RECOVERY_PROOF_BUDGET".into(),
            message: format!(
                "{}; raise recovery.proof_budget_bytes before retrying",
                error.message
            ),
        }
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        corrupt_message(error.to_string())
    }
}
