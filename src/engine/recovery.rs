//! Recovery coordination; the proof budget excludes business State and indexes.
use super::*;
use cognivium_common::{StableError, ordinal_proof::OrdinalProofTable, stream_io::DigestWriter};
use cognivium_storage_api::{SnapshotReader, SnapshotRow};
use std::io::BufWriter;

const CANONICAL_BUFFER_BYTES: usize = 8 * 1024;

#[cfg(all(test, not(feature = "fault-injection")))]
mod hash_performance;
#[cfg(all(test, not(feature = "fault-injection")))]
mod performance;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryConfig {
    pub proof_budget_bytes: usize,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            proof_budget_bytes: 64 * 1024 * 1024,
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
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryStats {
    pub wal_records: u64,
    pub checkpoint_records: u64,
    pub proof_capacity_bytes: usize,
    pub proof_budget_bytes: usize,
    pub wal_scan_passes: u64,
    pub canonical_bytes_hashed: u64,
    pub canonical_buffer_bytes: usize,
}

pub(super) struct RecoveryProof {
    table: OrdinalProofTable,
    canonical_bytes: u64,
    budget: usize,
}

impl RecoveryProof {
    pub fn new(config: &RecoveryConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            table: OrdinalProofTable::new(config.proof_budget_bytes).map_err(proof_error)?,
            canonical_bytes: 0,
            budget: config.proof_budget_bytes,
        })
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
            let mut writer = BufWriter::with_capacity(CANONICAL_BUFFER_BYTES, &mut sink);
            serde_json::to_writer(&mut writer, record)?;
            writer.flush()?;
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
        self.table
            .append(record.commit_seq(), digest)
            .map_err(proof_error)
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
        self.table.match_and_mark(seq, &digest).map_err(|error| {
            corrupt_message(format!(
                "checkpoint and WAL disagree at commit {seq}: {error}"
            ))
        })
    }

    fn checkpoint(&mut self, snapshot: &dyn SnapshotReader, head: u64) -> Result<()> {
        if head > self.table.len() {
            return Err(corrupt_message(
                "checkpoint head is newer than WAL durable head",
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
        if self.table.marked() != head {
            return Err(corrupt_message(format!(
                "checkpoint sequence mismatch: expected {head} records, verified {}",
                self.table.marked()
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
        let inspection = wal::visit_records(&config.data_dir, &config.wal, |record| {
            let seq = record.commit_seq();
            let digest = self.fingerprint(&record)?;
            self.table.matches(seq, &digest).map_err(proof_error)?;
            if seq > head {
                publish_storage_record(storage, &state, &record, !migrate)?;
            }
            apply_durable_record(&mut state, record)
        })?;
        check_inspection(&inspection, &wal.snapshot())?;
        if state.commit_seq != self.table.len() {
            return Err(corrupt_message(
                "replay did not reach the validated WAL head",
            ));
        }
        if migrate {
            authority::migrate(storage, &state)?;
        }
        let stats = RecoveryStats {
            wal_records: self.table.len(),
            checkpoint_records: self.table.marked(),
            proof_capacity_bytes: self.table.allocated_bytes(),
            proof_budget_bytes: self.budget,
            wal_scan_passes: 2,
            canonical_bytes_hashed: self.canonical_bytes,
            canonical_buffer_bytes: CANONICAL_BUFFER_BYTES,
        };
        Ok((state, stats))
    }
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
    {
        return Err(corrupt_message(
            "WAL changed since validated open or contains an incomplete live tail",
        ));
    }
    Ok(())
}

pub(super) fn verify_stream(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
) -> Result<VerificationReport> {
    let mut state = State::default();
    let inspection = wal::visit_records(&config.data_dir, &config.wal, |record| {
        if let DurableRecord::Knowledge(knowledge) = &record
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
        apply_durable_record(&mut state, record)
    })?;
    check_inspection(&inspection, expected)?;
    Ok(VerificationReport {
        valid: true,
        transaction_count: usize::try_from(state.commit_seq)
            .map_err(|_| corrupt_message("transaction count exceeds address space"))?,
        commit_seq: state.commit_seq,
        claims: state.claims.len(),
        evidence: state.evidence.len(),
    })
}
