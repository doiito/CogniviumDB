//! Payload slices share the validated segment/group identity and lifetime of
//! the metadata entry. Readers hold only a weak reference across lazy reads.
use std::ops::Range;
use std::sync::Mutex;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget};
use cognivium_types::{CommitSeq, ResourceId};

use crate::ColumnarLimits;
use crate::codec::VisibleHeader;

const SLOTS: usize = 16;
const BYTES: usize = 16 * 1024;

#[derive(Debug)]
pub(crate) struct SparsePayloads {
    state: Mutex<Contents>,
    _owner: MemoryReservation,
}

#[derive(Debug, Default)]
struct Contents {
    entries: [Option<(usize, Box<[u8]>)>; SLOTS],
    count: u8,
    used: usize,
    full: bool,
    headers: Option<Box<Headers>>,
}

#[derive(Debug)]
struct Headers {
    snapshot: CommitSeq,
    limits: [usize; 3],
    rows: Box<[VisibleHeader]>,
    bytes: usize,
}

impl Headers {
    fn charge(rows: &[VisibleHeader]) -> usize {
        // Boxed record, array, and two independently allocated strings per row.
        let base = size_of::<Self>() + 64 + size_of_val(rows);
        rows.iter().fold(base, |bytes, row| {
            bytes
                .saturating_add(64)
                .saturating_add(row.header.resource_id.allocation_bytes())
                .saturating_add(row.header.type_url.capacity())
        })
    }

    fn matches(
        &self,
        candidates: &[(usize, &ResourceId)],
        snapshot: CommitSeq,
        limits: [usize; 3],
    ) -> bool {
        self.snapshot == snapshot
            && self.limits == limits
            && self.rows.len() == candidates.len()
            && self
                .rows
                .iter()
                .zip(candidates)
                .all(|(row, (_, id))| &row.header.resource_id == *id)
    }
}

impl SparsePayloads {
    // Allow for the box and each separately allocated byte slice.
    pub(super) const CHARGE: usize = size_of::<Self>() + BYTES + 32 * (SLOTS + 1);

    pub(super) fn reserve(pool: &SharedMemoryBudget) -> Option<Box<Self>> {
        let owner = pool.reserve(Self::CHARGE).ok()?;
        Some(Box::new(Self {
            state: Mutex::new(Contents::default()),
            _owner: owner,
        }))
    }

    pub(crate) fn full(&self) -> bool {
        self.state.lock().map_or(true, |state| state.full)
    }

    // Only cache a complete, validated selection. The current batch may place the
    // same keys at different output offsets, e.g. when previous groups differ.
    pub(crate) fn select(
        &self,
        candidates: &[(usize, &ResourceId)],
        snapshot: CommitSeq,
        limits: &ColumnarLimits,
        decode: impl FnOnce() -> Result<Vec<VisibleHeader>>,
    ) -> Result<Vec<VisibleHeader>> {
        if candidates.is_empty()
            || candidates.len() > 8
            || candidates.len() > limits.max_lazy_materializations_per_batch
        {
            return decode();
        }
        let limits = [
            limits.max_resource_id_bytes,
            limits.max_type_url_bytes,
            limits.max_payload_bytes,
        ];
        if let Ok(state) = self.state.lock()
            && let Some(hit) = &state.headers
            && hit.matches(candidates, snapshot, limits)
        {
            return Ok(hit
                .rows
                .iter()
                .zip(candidates)
                .map(|(row, (index, _))| VisibleHeader {
                    output_index: *index,
                    header: row.header.clone(),
                    payload_range: row.payload_range.clone(),
                })
                .collect());
        }
        let rows = decode()?;
        if rows.len() == candidates.len()
            && Headers::charge(&rows) <= BYTES / 4
            && let Ok(mut state) = self.state.lock()
            && !state.full
            && Headers::charge(&rows) <= BYTES - state.used
        {
            state.headers = None;
            let copy: Box<[_]> = rows
                .iter()
                .map(|row| VisibleHeader {
                    output_index: row.output_index,
                    header: row.header.clone(),
                    payload_range: row.payload_range.clone(),
                })
                .collect();
            let bytes = Headers::charge(&copy);
            if bytes <= (BYTES / 4).min(BYTES - state.used) {
                state.headers = Some(Box::new(Headers {
                    snapshot,
                    limits,
                    rows: copy,
                    bytes,
                }));
            }
        }
        Ok(rows)
    }

    pub(crate) fn get(&self, range: &Range<usize>) -> Option<Vec<u8>> {
        let state = self.state.lock().ok()?;
        state.find(range).map(<[u8]>::to_vec)
    }

    pub(crate) fn remember(&self, range: &Range<usize>, bytes: &[u8]) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.full
            || bytes.is_empty()
            || range.len() != bytes.len()
            || state.find(range).is_some()
        {
            return;
        }
        let slot = usize::from(state.count);
        if slot == SLOTS || bytes.len() > BYTES - state.used {
            state.full = true;
            return;
        }
        if state
            .headers
            .as_ref()
            .is_some_and(|h| h.bytes > BYTES - state.used - bytes.len())
        {
            state.headers = None;
        }
        state.entries[slot] = Some((range.start, bytes.into()));
        state.used += bytes.len();
        state.count += 1;
    }
}

impl Contents {
    fn find(&self, range: &Range<usize>) -> Option<&[u8]> {
        self.entries[..usize::from(self.count)]
            .iter()
            .flatten()
            .find(|(start, data)| *start == range.start && data.len() == range.len())
            .map(|(_, data)| data.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RowHeader, RowOperation};

    fn selection(id: &ResourceId) -> VisibleHeader {
        VisibleHeader {
            output_index: 0,
            header: RowHeader {
                resource_id: id.clone(),
                commit_seq: CommitSeq(10),
                type_url: "test".into(),
                schema_version: 1,
                operation: RowOperation::Put,
            },
            payload_range: 12..32,
        }
    }

    #[test]
    fn memo_requires_complete_selection_and_exact_snapshot_limits_and_ids() {
        let pool = SharedMemoryBudget::new(SparsePayloads::CHARGE);
        let cache = SparsePayloads::reserve(&pool).unwrap();
        let (a, b) = (
            ResourceId::parse("a").unwrap(),
            ResourceId::parse("b").unwrap(),
        );
        let at = CommitSeq(12);
        let limits = ColumnarLimits::default();
        let both = [(0, &a), (1, &b)];
        cache
            .select(&both, at, &limits, || Ok(vec![selection(&a)]))
            .unwrap();
        assert!(cache.state.lock().unwrap().headers.is_none());
        cache
            .select(&[(0, &a)], at, &limits, || Ok(vec![selection(&a)]))
            .unwrap();
        let forbid = || panic!("unexpected decode");
        let hit = cache.select(&[(5, &a)], at, &limits, forbid).unwrap();
        assert_eq!(hit[0].output_index, 5);
        assert_eq!(hit[0].header, selection(&a).header);
        assert_eq!(hit[0].payload_range, 12..32);
        let stricter = ColumnarLimits {
            max_payload_bytes: 4,
            ..limits.clone()
        };
        for (id, seq, bound) in [
            (&b, at, &limits),
            (&a, CommitSeq(9), &limits),
            (&a, at, &stricter),
        ] {
            let err = cache
                .select(&[(0, id)], seq, bound, || {
                    Err(cognivium_common::StableError::new("TEST_DECODE", "reject"))
                })
                .unwrap_err();
            assert_eq!(err.code, "TEST_DECODE");
        }
        assert_eq!(
            cache.select(&[(4, &a)], at, &limits, forbid).unwrap()[0].output_index,
            4
        );
    }

    #[test]
    fn memo_yields_to_payload_and_shares_the_prepaid_limit() {
        let pool = SharedMemoryBudget::new(SparsePayloads::CHARGE);
        let cache = SparsePayloads::reserve(&pool).unwrap();
        assert_eq!(pool.available_bytes(), 0);
        let limits = ColumnarLimits::default();
        let at = CommitSeq(10);
        let large = ResourceId::parse("x".repeat(4096)).unwrap();
        let small = ResourceId::parse("x").unwrap();
        let read = |id: &ResourceId| {
            cache
                .select(&[(0, id)], at, &limits, || Ok(vec![selection(id)]))
                .unwrap();
        };
        read(&large);
        assert!(cache.state.lock().unwrap().headers.is_none());
        read(&small);
        assert!(cache.state.lock().unwrap().headers.is_some());
        cache.remember(&(0..BYTES), &vec![42; BYTES]);
        read(&small);
        assert!(cache.state.lock().unwrap().headers.is_none());
        assert!(!cache.full());
        assert_eq!(cache.get(&(0..BYTES)).unwrap(), vec![42; BYTES]);
        drop(cache);
        assert_eq!(pool.available_bytes(), SparsePayloads::CHARGE);
    }
}
