use std::mem::size_of;

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_types::CommitSeq;

use crate::canonical::{MAX_KEY_BYTES, MAX_STRING_BYTES, MAX_VALUE_BYTES};
use crate::{RetentionKey, RetentionRecord, RetentionTable, ScheduleValue};

use super::{RetentionDeltaBatch, RetentionDeltaMutation, contract, limit, validate_sequence};

const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();

/// Conservative canonicalization peak, excluding caller-owned input and
/// provider-owned persistent nodes. Checked before any preparation allocation.
pub fn retention_delta_preparation_bytes(mutations: usize) -> Result<usize> {
    let per_mutation = [
        size_of::<PreparedMutation>(),
        3 * MAX_STRING_BYTES,
        2 * MAX_KEY_BYTES,
        MAX_VALUE_BYTES,
        10 * ALLOCATION_OVERHEAD,
    ]
    .into_iter()
    .try_fold(0_usize, |total, value| {
        total
            .checked_add(value)
            .ok_or_else(|| limit("retention delta apply scratch overflow"))
    })?;
    per_mutation
        .checked_mul(mutations)
        .ok_or_else(|| limit("retention delta apply scratch overflow"))
}

/// Validated, canonical and ordered mutations with inseparable working charge.
/// Not Clone: storage must acquire its own charge before retaining moved data.
pub struct PreparedRetentionDeltaBatch {
    mutations: Vec<PreparedMutation>,
    expected_previous: CommitSeq,
    commit_seq: CommitSeq,
    parent_memory: SharedMemoryBudget,
    reservation: MemoryReservation,
}

impl std::fmt::Debug for PreparedRetentionDeltaBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedRetentionDeltaBatch")
            .field("expected_previous", &self.expected_previous)
            .field("commit_seq", &self.commit_seq)
            .field("mutations", &self.len())
            .field("reserved_bytes", &self.reservation.bytes())
            .finish_non_exhaustive()
    }
}

impl PreparedRetentionDeltaBatch {
    pub fn prepare(
        batch: &RetentionDeltaBatch,
        maximum_mutations: usize,
        parent_memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        deadline.check()?;
        if batch.mutations.len() > maximum_mutations {
            return Err(limit("retention delta batch exceeds its mutation limit"));
        }
        validate_sequence(
            batch.expected_previous,
            batch.expected_previous,
            batch.commit_seq,
        )?;
        let reservation =
            parent_memory.reserve(retention_delta_preparation_bytes(batch.mutations.len())?)?;
        let mut mutations = Vec::new();
        mutations
            .try_reserve_exact(batch.mutations.len())
            .map_err(|_| limit("retention delta preflight allocation failed"))?;
        for mutation in &batch.mutations {
            deadline.check()?;
            mutations.push(prepare_mutation(mutation, batch.commit_seq)?);
        }
        deadline.check()?;
        mutations.sort_unstable_by(|left, right| {
            left.table
                .cmp(&right.table)
                .then_with(|| left.encoded_key.cmp(&right.encoded_key))
        });
        deadline.check()?;
        for pair in mutations.windows(2) {
            deadline.check()?;
            if pair[0].table == pair[1].table && pair[0].encoded_key == pair[1].encoded_key {
                return Err(contract("retention delta batch contains a duplicate key"));
            }
        }
        Ok(Self {
            mutations,
            expected_previous: batch.expected_previous,
            commit_seq: batch.commit_seq,
            parent_memory: parent_memory.clone(),
            reservation,
        })
    }

    pub const fn expected_previous(&self) -> CommitSeq {
        self.expected_previous
    }
    pub const fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }
    pub fn len(&self) -> usize {
        self.mutations.len()
    }
    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }
    pub fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.parent_memory.shares_account(memory)
    }
    pub fn mutations(&self) -> &[PreparedMutation] {
        &self.mutations
    }

    /// The preparation charge remains held until every callback completes.
    /// A provider must reserve its retained entry before moving key/record into
    /// a persistent root. On failure, it must discard its unpublished shadow.
    pub fn visit_owned(
        mut self,
        mut visitor: impl FnMut(RetentionTable, Vec<u8>, Option<RetentionRecord>, usize) -> Result<()>,
    ) -> Result<()> {
        for mutation in self.mutations.drain(..) {
            visitor(
                mutation.table,
                mutation.encoded_key,
                mutation.record,
                mutation.heap_bytes,
            )?;
        }
        Ok(())
    }
}

/// Immutable view; only canonical preparation can construct these entries.
pub struct PreparedMutation {
    table: RetentionTable,
    encoded_key: Vec<u8>,
    encoded_value: Option<Vec<u8>>,
    record: Option<RetentionRecord>,
    heap_bytes: usize,
}

impl std::fmt::Debug for PreparedMutation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedMutation")
            .field("table", &self.table)
            .field("key_bytes", &self.encoded_key.len())
            .field("put", &self.record.is_some())
            .finish_non_exhaustive()
    }
}

impl PreparedMutation {
    pub const fn table(&self) -> RetentionTable {
        self.table
    }
    pub fn encoded_key(&self) -> &[u8] {
        &self.encoded_key
    }
    pub fn encoded_value(&self) -> Option<&[u8]> {
        self.encoded_value.as_deref()
    }
    pub fn record(&self) -> Option<&RetentionRecord> {
        self.record.as_ref()
    }
    pub const fn retained_heap_bytes(&self) -> usize {
        self.heap_bytes
    }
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
        .and_then(|value| {
            // The encoded key is a separate allocation, including tombstones.
            let allocations = owned_allocations.1.checked_add(1)?;
            value.checked_add(allocations.checked_mul(ALLOCATION_OVERHEAD)?)
        })
        .ok_or_else(|| limit("retention delta entry memory overflow"))?;
    Ok(PreparedMutation {
        table,
        encoded_key,
        encoded_value,
        record,
        heap_bytes,
    })
}

#[doc(hidden)]
pub fn validate_record(record: &RetentionRecord, watermark: CommitSeq) -> Result<()> {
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
