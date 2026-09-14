use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{
    Digest, MemoryReservation, MemoryUsage, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_types::CommitSeq;

use crate::format::{RetentionKey, RetentionRecord, RetentionTable, ScheduleValue};

use super::config::{RetentionDeltaConfig, contract, corrupt, limit, sequence};
use super::model::{RetentionDeltaBatch, RetentionDeltaMutation};
use super::state::{RetentionDeltaSnapshot, RetentionDeltaState};

const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();
const LINEAGE_CONTEXT: &[u8] = b"cognivium.retention.delta.lineage.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDeltaLineage {
    watermark: CommitSeq,
    digest: [u8; 32],
}

impl RetentionDeltaLineage {
    pub fn initial(base_seq: CommitSeq) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(LINEAGE_CONTEXT);
        hasher.update(&base_seq.0.to_be_bytes());
        Self {
            watermark: base_seq,
            digest: *hasher.finalize().as_bytes(),
        }
    }

    pub const fn watermark(self) -> CommitSeq {
        self.watermark
    }

    pub fn digest(self) -> Digest {
        Digest::from_blake3_bytes(self.digest)
    }

    pub fn advance(self, batch: &RetentionDeltaBatch) -> Result<Self> {
        validate_sequence(self.watermark, batch)?;
        let mut prepared = prepare_batch(batch)?;
        prepared.sort_by(|left, right| {
            left.table
                .cmp(&right.table)
                .then_with(|| left.encoded_key.cmp(&right.encoded_key))
        });
        advance_prepared_lineage(self, batch, &prepared)
    }
}

#[derive(Debug)]
pub struct RetentionDeltaStore {
    base_seq: CommitSeq,
    config: RetentionDeltaConfig,
    parent_memory: SharedMemoryBudget,
    memory: SharedMemoryBudget,
    watermark: AtomicU64,
    state: RwLock<RetentionDeltaState>,
}

impl RetentionDeltaStore {
    pub fn new(
        base_seq: CommitSeq,
        config: RetentionDeltaConfig,
        parent_memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        config.validate()?;
        let memory = parent_memory.child(config.maximum_overlay_bytes);
        Ok(Self {
            base_seq,
            config,
            parent_memory: parent_memory.clone(),
            watermark: AtomicU64::new(base_seq.0),
            state: RwLock::new(RetentionDeltaState::empty(
                base_seq,
                RetentionDeltaLineage::initial(base_seq).digest,
                memory.clone(),
            )),
            memory,
        })
    }

    pub fn snapshot(&self) -> Result<RetentionDeltaSnapshot> {
        Ok(RetentionDeltaSnapshot::new(self.read()?.clone()))
    }

    pub fn memory_usage(&self) -> MemoryUsage {
        self.memory.usage()
    }

    pub const fn base_seq(&self) -> CommitSeq {
        self.base_seq
    }

    pub fn watermark(&self) -> CommitSeq {
        CommitSeq(self.watermark.load(Ordering::Acquire))
    }

    pub fn config(&self) -> RetentionDeltaConfig {
        self.config
    }

    pub fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.parent_memory.shares_account(memory)
    }

    pub fn lineage(&self) -> Result<RetentionDeltaLineage> {
        let state = self.read()?;
        Ok(RetentionDeltaLineage {
            watermark: state.watermark(),
            digest: state.lineage_digest(),
        })
    }

    pub fn apply(&self, batch: &RetentionDeltaBatch) -> Result<CommitSeq> {
        if batch.mutations.len() > self.config.maximum_batch_mutations {
            return Err(limit("retention delta batch exceeds its mutation limit"));
        }
        let mut current = self.write()?;
        validate_sequence(current.watermark(), batch)?;
        let _scratch = self
            .parent_memory
            .reserve(self.config.apply_scratch_bytes(batch.mutations.len())?)?;
        let mut prepared = prepare_batch(batch)?;
        prepared.sort_by(|left, right| {
            left.table
                .cmp(&right.table)
                .then_with(|| left.encoded_key.cmp(&right.encoded_key))
        });
        let next_lineage = advance_prepared_lineage(
            RetentionDeltaLineage {
                watermark: current.watermark(),
                digest: current.lineage_digest(),
            },
            batch,
            &prepared,
        )?;
        let new_entries = prepared
            .iter()
            .filter(|mutation| {
                current
                    .table(mutation.table)
                    .get(&mutation.encoded_key)
                    .is_none()
            })
            .count();
        let final_entries = current
            .len()
            .checked_add(new_entries)
            .ok_or_else(|| limit("retention delta entry count overflow"))?;
        if final_entries > self.config.maximum_entries {
            return Err(limit("retention delta overlay exceeds its entry limit"));
        }

        let mut shadow = current.clone();
        for mutation in prepared {
            let table = shadow.table_mut(mutation.table);
            let key = mutation.encoded_key;
            let heap_bytes = mutation.heap_bytes;
            let record = mutation.record;
            table.try_insert_with(key, heap_bytes, || record)?;
        }
        shadow.set_watermark(batch.commit_seq);
        shadow.set_lineage_digest(next_lineage.digest);
        *current = shadow;
        self.watermark.store(batch.commit_seq.0, Ordering::Release);
        Ok(batch.commit_seq)
    }

    pub fn verify(&self, budget: &mut ResourceBudget) -> Result<()> {
        let snapshot = self.snapshot()?;
        self.verify_snapshot(&snapshot, budget)
    }

    pub(crate) fn verify_snapshot(
        &self,
        snapshot: &RetentionDeltaSnapshot,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let _scratch = self
            .parent_memory
            .reserve(self.config.verify_scratch_bytes()?)?;
        let mut checked = 0_usize;
        for table in [
            RetentionTable::Schedule,
            RetentionTable::Chunk,
            RetentionTable::Evidence,
            RetentionTable::Claim,
        ] {
            let range = crate::query::RetentionRange::all(table);
            let mut previous: Option<Vec<u8>> = None;
            for entry in snapshot.range(&range) {
                budget.check_deadline()?;
                budget.consume_candidates(1)?;
                let key = RetentionKey::decode(table, entry.encoded_key())?;
                if key.encode()?.as_slice() != entry.encoded_key()
                    || previous
                        .as_ref()
                        .is_some_and(|value| value.as_slice() >= entry.encoded_key())
                {
                    return Err(corrupt(
                        "retention delta keys are not canonical and ordered",
                    ));
                }
                if let Some(record) = entry.record() {
                    validate_record(record, snapshot.watermark())?;
                    if record.table() != table
                        || record.key() != &key
                        || record.encode_key()?.as_slice() != entry.encoded_key()
                    {
                        return Err(corrupt("retention delta record binding is invalid"));
                    }
                }
                previous = Some(entry.encoded_key().to_vec());
                checked = checked
                    .checked_add(1)
                    .ok_or_else(|| limit("retention delta verification count overflow"))?;
            }
        }
        if checked != snapshot.len() {
            return Err(corrupt("retention delta table counts disagree"));
        }
        Ok(())
    }

    pub(crate) fn reserve_read(&self, concurrent_cursors: usize) -> Result<MemoryReservation> {
        self.parent_memory
            .reserve(self.config.read_scratch_bytes(concurrent_cursors)?)
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, RetentionDeltaState>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "retention delta lock poisoned"))
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, RetentionDeltaState>> {
        self.state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "retention delta lock poisoned"))
    }
}

#[derive(Debug)]
struct PreparedMutation {
    table: RetentionTable,
    encoded_key: Vec<u8>,
    encoded_value: Option<Vec<u8>>,
    record: Option<RetentionRecord>,
    heap_bytes: usize,
}

fn validate_sequence(current: CommitSeq, batch: &RetentionDeltaBatch) -> Result<()> {
    let next = current
        .0
        .checked_add(1)
        .ok_or_else(|| sequence("retention delta sequence is exhausted"))?;
    if batch.expected_previous != current || batch.commit_seq != CommitSeq(next) {
        return Err(sequence(
            "retention delta batch is not the exact next durable commit",
        ));
    }
    Ok(())
}

fn prepare_batch(batch: &RetentionDeltaBatch) -> Result<Vec<PreparedMutation>> {
    let mut prepared = Vec::new();
    prepared
        .try_reserve_exact(batch.mutations.len())
        .map_err(|_| limit("retention delta preflight allocation failed"))?;
    let mut keys = BTreeSet::new();
    for mutation in &batch.mutations {
        let item = prepare_mutation(mutation, batch.commit_seq)?;
        if !keys.insert((item.table, item.encoded_key.clone())) {
            return Err(contract("retention delta batch contains a duplicate key"));
        }
        prepared.push(item);
    }
    Ok(prepared)
}

fn prepare_mutation(
    mutation: &RetentionDeltaMutation,
    commit_seq: CommitSeq,
) -> Result<PreparedMutation> {
    let (table, encoded_key, encoded_value, record, owned_allocations) = match mutation {
        RetentionDeltaMutation::Put(record) => {
            validate_record(record, commit_seq)?;
            let encoded_key = record.encode_key()?;
            let encoded_value = record.encode_value()?;
            let canonical = RetentionRecord::decode(record.table(), &encoded_key, &encoded_value)?;
            if &canonical != record {
                return Err(contract("retention delta record is not canonical"));
            }
            let allocations = record_owned_allocations(&canonical)?;
            (
                canonical.table(),
                encoded_key,
                Some(encoded_value),
                Some(canonical),
                allocations,
            )
        }
        RetentionDeltaMutation::Delete(key) => {
            let encoded_key = key.encode()?;
            if RetentionKey::decode(key.table(), &encoded_key)? != *key {
                return Err(contract("retention delta delete key is not canonical"));
            }
            (key.table(), encoded_key, None, None, (0, 0))
        }
    };
    let heap_bytes = encoded_key
        .capacity()
        .checked_add(owned_allocations.0)
        .and_then(|value| value.checked_add(owned_allocations.1.checked_mul(ALLOCATION_OVERHEAD)?))
        .ok_or_else(|| limit("retention delta entry memory overflow"))?;
    Ok(PreparedMutation {
        table,
        encoded_key,
        encoded_value,
        record,
        heap_bytes,
    })
}

fn advance_prepared_lineage(
    current: RetentionDeltaLineage,
    batch: &RetentionDeltaBatch,
    prepared: &[PreparedMutation],
) -> Result<RetentionDeltaLineage> {
    validate_sequence(current.watermark, batch)?;
    let count = u64::try_from(prepared.len())
        .map_err(|_| limit("retention delta lineage mutation count exceeds u64"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(LINEAGE_CONTEXT);
    hasher.update(&current.digest);
    hasher.update(&batch.expected_previous.0.to_be_bytes());
    hasher.update(&batch.commit_seq.0.to_be_bytes());
    hasher.update(&count.to_be_bytes());
    for mutation in prepared {
        hasher.update(&[mutation.table as u8]);
        update_lineage_bytes(&mut hasher, &mutation.encoded_key)?;
        match &mutation.encoded_value {
            Some(value) => {
                hasher.update(&[1]);
                update_lineage_bytes(&mut hasher, value)?;
            }
            None => {
                hasher.update(&[0]);
            }
        }
    }
    Ok(RetentionDeltaLineage {
        watermark: batch.commit_seq,
        digest: *hasher.finalize().as_bytes(),
    })
}

fn update_lineage_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<()> {
    let length = u64::try_from(bytes.len())
        .map_err(|_| limit("retention delta lineage field exceeds u64"))?;
    hasher.update(&length.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

fn validate_record(record: &RetentionRecord, watermark: CommitSeq) -> Result<()> {
    record.encode_key()?;
    record.encode_value()?;
    let latest = match record {
        RetentionRecord::Schedule { value, .. } => value.artifact_system_from,
        RetentionRecord::Chunk { value, .. } => value.chunk_system_from,
        RetentionRecord::Evidence { value, .. } => {
            value.artifact_system_from.max(value.evidence_system_from)
        }
        RetentionRecord::Claim { value, .. } => value.claim_system_from,
    };
    if latest > watermark.0 {
        return Err(contract(
            "retention delta record contains a future authority version",
        ));
    }
    Ok(())
}

fn record_owned_allocations(record: &RetentionRecord) -> Result<(usize, usize)> {
    let key = record.key();
    let (key_bytes, key_allocations) = match key {
        RetentionKey::Schedule {
            tenant,
            artifact_id,
            ..
        } => (add(tenant.capacity(), artifact_id.capacity())?, 2),
        RetentionKey::Chunk {
            tenant,
            artifact_id,
            chunk_id,
        } => (
            add(
                add(tenant.capacity(), artifact_id.capacity())?,
                chunk_id.capacity(),
            )?,
            3,
        ),
        RetentionKey::Evidence {
            tenant,
            artifact_id,
            evidence_id,
        } => (
            add(
                add(tenant.capacity(), artifact_id.capacity())?,
                evidence_id.capacity(),
            )?,
            3,
        ),
        RetentionKey::Claim {
            tenant,
            evidence_id,
            claim_id,
        } => (
            add(
                add(tenant.capacity(), evidence_id.capacity())?,
                claim_id.capacity(),
            )?,
            3,
        ),
    };
    if let RetentionRecord::Schedule {
        value: ScheduleValue {
            retention_class, ..
        },
        ..
    } = record
    {
        Ok((
            add(key_bytes, retention_class.capacity())?,
            key_allocations + 1,
        ))
    } else {
        Ok((key_bytes, key_allocations))
    }
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| limit("retention delta owned memory overflow"))
}
