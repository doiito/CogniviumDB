//! Recovery coordination; proof memory is parent-governed, while business State
//! and decoded business objects remain a separate ownership domain.
use super::*;
use cognivium_common::{
    MemoryReservation, StableError,
    ordinal_proof::OrdinalProofTable,
    stream_io::{BorrowedBufWriter, DigestWriter},
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    PackDescriptor, RecoveryPackCapacityCounters, RecoveryPackCodecUsage,
    RecoveryPackNamespaceCounters, RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_api::{SnapshotReader, SnapshotRow};
mod proof_memory;
use proof_memory::CANONICAL_BUFFER_BYTES;
pub(super) use proof_memory::RecoveryProofMemory;
pub use proof_memory::RecoveryProofMemorySnapshot;

#[cfg(all(test, not(feature = "fault-injection")))]
mod hash_performance;
#[cfg(all(test, not(feature = "fault-injection")))]
mod performance;
#[cfg(test)]
mod tests;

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
    pub canonical_buffer_bytes: usize,
    pub proof_memory_charged_bytes: usize,
    pub proof_memory_peak_bytes: usize,
    pub proof_memory_limit_bytes: usize,
    pub proof_memory_allocation_admissions: u64,
}

pub(super) struct RecoveryProof {
    prefix: Option<OrdinalProofTable>,
    tail: Option<OrdinalProofTable>,
    pack: Option<PackDescriptor>,
    pack_codec_usage: RecoveryPackCodecUsage,
    canonical_bytes: u64,
    budget: usize,
    page_codecs: PageCodecRuntime,
    namespace_counters: Option<Arc<RecoveryPackNamespaceCounters>>,
    memory: RecoveryProofMemory,
    canonical_buffer: Vec<u8>,
    _canonical_reservation: MemoryReservation,
    observed_table_allocations: u64,
    completed: bool,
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

    pub(super) fn complete_verification(&mut self) {
        if !self.completed {
            self.observe_table_allocations();
            self.memory.complete();
            self.completed = true;
        }
    }

    fn fingerprint(&mut self, record: &DurableRecord) -> Result<[u8; 32]> {
        if record.format_version() != 1 {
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
        let digest = self.fingerprint(&record)?;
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
        result
    }

    pub fn attach_anchor(
        &mut self,
        database_dir: &Path,
        config: &RecoveryConfig,
        anchor: Option<&cognivium_wal::WalRetentionAnchor>,
        device_io: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        let Some(anchor) = anchor else {
            if self
                .tail
                .as_ref()
                .is_some_and(|tail| tail.first_ordinal() != 1)
            {
                return Err(corrupt_message("unanchored WAL does not start at commit 1"));
            }
            return Ok(());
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
                let record = decode_pack_record(physical_seq, payload)?;
                let digest = self.fingerprint(&record)?;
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
        Ok(())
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
        let record: DurableRecord = serde_json::from_slice(&row.payload).map_err(|error| {
            corrupt_message(format!(
                "checkpoint contains an invalid durable record: {error}"
            ))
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

    fn checkpoint(&mut self, snapshot: &dyn SnapshotReader, head: u64) -> Result<()> {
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
    ) -> Result<(State, RecoveryStats)> {
        let head = storage.head().map_err(storage_error)?.0;
        self.checkpoint(
            storage
                .snapshot(CommitSeq(head))
                .map_err(storage_error)?
                .as_ref(),
            head,
        )?;
        let migrate = authority::needs_migration(storage, head)?;
        let mut state = State::default();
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
                    let record = decode_pack_record(physical_seq, payload)?;
                    let digest = self.fingerprint(&record)?;
                    self.matches(physical_seq, &digest)?;
                    apply_durable_record(&mut state, record)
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
                if seq > head {
                    publish_storage_record(storage, &state, &record, !migrate)?;
                }
                apply_durable_record(&mut state, record)
            },
        )?;
        check_inspection(&inspection, &wal.snapshot())?;
        let validated_head = self.validated_head()?;
        if state.commit_seq != validated_head {
            return Err(corrupt_message(
                "replay did not reach the validated WAL head",
            ));
        }
        memory_ttl::verify_expiration_projection(&state)?;
        if migrate {
            authority::migrate(storage, &state)?;
        }
        self.complete_verification();
        let proof_memory = self.memory.snapshot();
        let stats = RecoveryStats {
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
            canonical_buffer_bytes: CANONICAL_BUFFER_BYTES,
            proof_memory_charged_bytes: proof_memory.memory.used,
            proof_memory_peak_bytes: proof_memory.memory.peak,
            proof_memory_limit_bytes: proof_memory.memory.limit,
            proof_memory_allocation_admissions: proof_memory.allocation_admissions_total,
        };
        Ok((state, stats))
    }
}

fn decode_pack_record(physical_seq: u64, payload: &[u8]) -> Result<DurableRecord> {
    let record: DurableRecord = serde_json::from_slice(payload).map_err(|error| {
        corrupt_message(format!(
            "recovery pack contains an invalid durable record: {error}"
        ))
    })?;
    if record.commit_seq() != physical_seq || record.format_version() != 1 {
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

fn check_inspection(
    actual: &cognivium_wal::WalStreamInspection,
    expected: &wal::WalSnapshot,
) -> Result<()> {
    if actual.recovered_head != expected.head
        || actual.valid_current_bytes != expected.current_bytes
        || actual.observed_current_bytes != actual.valid_current_bytes
        || actual.manifest.current_segment_id != expected.current_segment_id
        || actual.manifest.current_frame_version != expected.current_frame_version
        || actual.manifest.sealed.len() != expected.sealed_segments
        || actual.manifest.retention_anchor != expected.retention_anchor
    {
        return Err(corrupt_message(
            "WAL changed since validated open or contains an incomplete live tail",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct HistoryResources<'a> {
    pub(super) device_io: &'a DeviceIoGovernor,
    pub(super) recovery_memory: &'a cognivium_wal::WalRecoveryMemory,
    pub(super) context: IoContext,
    pub(super) page_codecs: &'a PageCodecRuntime,
    pub(super) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
}

pub(super) fn visit_validated_records(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    resources: HistoryResources<'_>,
    mut visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<()> {
    let HistoryResources {
        device_io,
        recovery_memory,
        context,
        page_codecs,
        namespace_counters,
    } = resources;
    let mut next_seq = 1_u64;
    if let Some(anchor) = &expected.retention_anchor {
        let descriptor = recovery_pack::descriptor_from_anchor(anchor)?;
        let mut resources = RecoveryPackResources::new(device_io, context, page_codecs);
        if let Some(counters) = namespace_counters {
            resources = resources.with_namespace_counters(counters);
        }
        recovery_pack::visit(
            &config.data_dir,
            &config.recovery.pack,
            &descriptor,
            resources,
            |physical_seq, payload| {
                if physical_seq != next_seq {
                    return Err(corrupt_message("recovery history contains a sequence gap"));
                }
                let record = decode_pack_record(physical_seq, payload)?;
                visitor(record)?;
                next_seq = next_seq
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("recovery sequence exhausted"))?;
                Ok(())
            },
        )?;
    }
    let inspection = wal::visit_records_with_resources_and_context(
        &config.data_dir,
        &config.wal,
        device_io,
        // The expected snapshot belongs to the writer, but this read-only helper
        // has no writer capability. Its caller supplies the same process child.
        recovery_memory,
        context,
        |record| {
            if record.commit_seq() != next_seq {
                return Err(corrupt_message("recovery history contains a sequence gap"));
            }
            visitor(record)?;
            next_seq = next_seq
                .checked_add(1)
                .ok_or_else(|| corrupt_message("recovery sequence exhausted"))?;
            Ok(())
        },
    )?;
    check_inspection(&inspection, expected)?;
    if next_seq.checked_sub(1) != Some(expected.head) {
        return Err(corrupt_message(
            "recovery history does not reach the validated WAL head",
        ));
    }
    Ok(())
}

pub(super) struct CheckpointPackResources<'a> {
    pub(super) device_io: &'a DeviceIoGovernor,
    pub(super) recovery_memory: &'a cognivium_wal::WalRecoveryMemory,
    pub(super) proof_memory: &'a RecoveryProofMemory,
    pub(super) page_codecs: &'a PageCodecRuntime,
    pub(super) capacity_counters: &'a RecoveryPackCapacityCounters,
    pub(super) namespace_counters: &'a Arc<RecoveryPackNamespaceCounters>,
}

pub(super) fn publish_checkpoint_pack(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    storage: &LocalStorage,
    resources: CheckpointPackResources<'_>,
) -> Result<cognivium_recovery_pack_local::PublishedPack> {
    let CheckpointPackResources {
        device_io,
        recovery_memory,
        proof_memory,
        page_codecs,
        capacity_counters,
        namespace_counters,
    } = resources;
    if expected.head == 0 {
        return Err(Error::InvalidInput(
            "an empty database does not require a recovery pack".into(),
        ));
    }
    let published = recovery_pack::publish(
        &config.data_dir,
        &config.recovery.pack,
        expected.head,
        RecoveryPackResources::new(device_io, IoContext::maintenance(), page_codecs)
            .with_capacity_counters(capacity_counters)
            .with_namespace_counters(namespace_counters.as_ref()),
        #[cfg(feature = "fault-injection")]
        config.recovery_pack_faults.clone(),
        |sink| {
            visit_validated_records(
                config,
                expected,
                HistoryResources {
                    device_io,
                    recovery_memory,
                    context: IoContext::maintenance(),
                    page_codecs,
                    namespace_counters: Some(namespace_counters.as_ref()),
                },
                |record| {
                    let seq = record.commit_seq();
                    let payload = serde_json::to_vec(&record)?;
                    sink(seq, &payload)
                },
            )
        },
    )?;
    let anchor = recovery_pack::anchor_from_descriptor(&published.descriptor)?;
    let mut proof = RecoveryProof::new_with_resources(
        &config.recovery,
        page_codecs.clone(),
        proof_memory.clone(),
    )?
    .with_namespace_counters(namespace_counters.clone());
    proof.attach_anchor(
        &config.data_dir,
        &config.recovery,
        Some(&anchor),
        device_io,
        IoContext::maintenance(),
    )?;
    proof.checkpoint(
        storage
            .snapshot(CommitSeq(expected.head))
            .map_err(storage_error)?
            .as_ref(),
        expected.head,
    )?;
    proof.complete_verification();
    Ok(published)
}

pub(super) fn verify_stream(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    device_io: &DeviceIoGovernor,
    recovery_memory: &cognivium_wal::WalRecoveryMemory,
    page_codecs: &PageCodecRuntime,
    namespace_counters: Option<&RecoveryPackNamespaceCounters>,
) -> Result<VerificationReport> {
    let mut state = State::default();
    visit_validated_records(
        config,
        expected,
        HistoryResources {
            device_io,
            recovery_memory,
            context: IoContext::maintenance(),
            page_codecs,
            namespace_counters,
        },
        |record| {
            validate_semantic_record(&record)?;
            apply_durable_record(&mut state, record)
        },
    )?;
    Ok(VerificationReport {
        valid: true,
        transaction_count: usize::try_from(state.commit_seq)
            .map_err(|_| corrupt_message("transaction count exceeds address space"))?,
        commit_seq: state.commit_seq,
        claims: state.claims.len(),
        evidence: state.evidence.len(),
    })
}

fn validate_semantic_record(record: &DurableRecord) -> Result<()> {
    if let DurableRecord::Knowledge(knowledge) = record
        && let Some(claim) = &knowledge.claim
    {
        let item = knowledge.evidence.as_ref().ok_or_else(|| {
            corrupt_message(format!("claim {} has no evidence transaction", claim.id))
        })?;
        if !claim.evidence_ids.contains(&item.id) || claim.tenant_id != item.tenant_id {
            return Err(corrupt_message(format!(
                "claim {} evidence linkage invalid",
                claim.id
            )));
        }
    }
    Ok(())
}
