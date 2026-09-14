use cognivium_persistent_map::{Cursor, PersistentMap, SharedEntry};
use cognivium_types::CommitSeq;

use crate::format::{RetentionRecord, RetentionTable};
use crate::query::RetentionRange;

type Entries = PersistentMap<Vec<u8>, Option<RetentionRecord>>;

#[derive(Debug, Clone)]
pub(super) struct RetentionDeltaState {
    watermark: CommitSeq,
    lineage_digest: [u8; 32],
    schedule: Entries,
    chunk: Entries,
    evidence: Entries,
    claim: Entries,
}

impl RetentionDeltaState {
    pub(super) fn empty(
        watermark: CommitSeq,
        lineage_digest: [u8; 32],
        memory: cognivium_common::SharedMemoryBudget,
    ) -> Self {
        Self {
            watermark,
            lineage_digest,
            schedule: Entries::new(memory.clone()),
            chunk: Entries::new(memory.clone()),
            evidence: Entries::new(memory.clone()),
            claim: Entries::new(memory),
        }
    }

    pub(super) const fn watermark(&self) -> CommitSeq {
        self.watermark
    }

    pub(super) fn set_watermark(&mut self, watermark: CommitSeq) {
        self.watermark = watermark;
    }

    pub(super) const fn lineage_digest(&self) -> [u8; 32] {
        self.lineage_digest
    }

    pub(super) fn set_lineage_digest(&mut self, digest: [u8; 32]) {
        self.lineage_digest = digest;
    }

    pub(super) fn table(&self, table: RetentionTable) -> &Entries {
        match table {
            RetentionTable::Schedule => &self.schedule,
            RetentionTable::Chunk => &self.chunk,
            RetentionTable::Evidence => &self.evidence,
            RetentionTable::Claim => &self.claim,
        }
    }

    pub(super) fn table_mut(&mut self, table: RetentionTable) -> &mut Entries {
        match table {
            RetentionTable::Schedule => &mut self.schedule,
            RetentionTable::Chunk => &mut self.chunk,
            RetentionTable::Evidence => &mut self.evidence,
            RetentionTable::Claim => &mut self.claim,
        }
    }

    pub(super) fn len(&self) -> usize {
        [
            self.schedule.len(),
            self.chunk.len(),
            self.evidence.len(),
            self.claim.len(),
        ]
        .into_iter()
        .sum()
    }
}

#[derive(Debug, Clone)]
pub struct RetentionDeltaSnapshot {
    state: RetentionDeltaState,
}

impl RetentionDeltaSnapshot {
    pub(super) fn new(state: RetentionDeltaState) -> Self {
        Self { state }
    }

    pub const fn watermark(&self) -> CommitSeq {
        self.state.watermark()
    }

    pub fn len(&self) -> usize {
        self.state.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn range(&self, range: &RetentionRange) -> RetentionDeltaCursor {
        RetentionDeltaCursor {
            entries: self
                .state
                .table(range.table())
                .lower_bound_cursor(&range.start().to_vec()),
            end_exclusive: range.end().to_vec(),
            finished: false,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RetentionDeltaEntry {
    inner: SharedEntry<Vec<u8>, Option<RetentionRecord>>,
}

impl RetentionDeltaEntry {
    pub(crate) fn encoded_key(&self) -> &[u8] {
        &self.inner.key
    }

    pub(crate) fn record(&self) -> Option<&RetentionRecord> {
        self.inner.value.as_ref()
    }
}

#[derive(Debug)]
pub(crate) struct RetentionDeltaCursor {
    entries: Cursor<Vec<u8>, Option<RetentionRecord>>,
    end_exclusive: Vec<u8>,
    finished: bool,
}

impl Iterator for RetentionDeltaCursor {
    type Item = RetentionDeltaEntry;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let entry = self.entries.next()?;
        if entry.key.as_slice() >= self.end_exclusive.as_slice() {
            self.finished = true;
            return None;
        }
        Some(RetentionDeltaEntry { inner: entry })
    }
}
