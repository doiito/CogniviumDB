//! Bounded, paged fingerprints for a dense sequence with an explicit origin.
//! No payload retention.
use crate::{Result, StableError};
use std::mem::size_of;

const PAGE_ENTRIES: usize = 4096;

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct Entry {
    digest: [u8; 32],
    marked: bool,
}

#[derive(Debug)]
pub struct OrdinalProofTable {
    pages: Vec<Vec<Entry>>,
    entries: u64,
    marked: u64,
    allocated_bytes: usize,
    limit_bytes: usize,
    first_ordinal: u64,
}

impl OrdinalProofTable {
    pub fn new(limit_bytes: usize) -> Result<Self> {
        Self::with_first(1, limit_bytes)
    }

    pub fn with_first(first_ordinal: u64, limit_bytes: usize) -> Result<Self> {
        if first_ordinal == 0 {
            return Err(invalid("fingerprint sequence must be 1-based"));
        }
        let page_count = limit_bytes.div_ceil(PAGE_ENTRIES * size_of::<Entry>());
        let mut pages = Vec::<Vec<Entry>>::new();
        if page_count == 0
            || page_count.saturating_mul(size_of::<Vec<Entry>>())
                > limit_bytes.saturating_sub(size_of::<Entry>())
        {
            return Err(budget());
        }
        pages.try_reserve_exact(page_count).map_err(|_| budget())?;
        let allocated_bytes = pages.capacity().saturating_mul(size_of::<Vec<Entry>>());
        if allocated_bytes > limit_bytes.saturating_sub(size_of::<Entry>()) {
            return Err(budget());
        }
        Ok(Self {
            pages,
            entries: 0,
            marked: 0,
            allocated_bytes,
            limit_bytes,
            first_ordinal,
        })
    }

    pub fn append(&mut self, ordinal: u64, digest: [u8; 32]) -> Result<()> {
        if self
            .first_ordinal
            .checked_add(self.entries)
            .is_none_or(|expected| expected != ordinal)
        {
            return Err(invalid(
                "fingerprint append must be a contiguous sequence from its declared origin",
            ));
        }
        if self
            .pages
            .last()
            .is_none_or(|page| page.len() == page.capacity() || page.len() == PAGE_ENTRIES)
        {
            let capacity =
                ((self.limit_bytes - self.allocated_bytes) / size_of::<Entry>()).min(PAGE_ENTRIES);
            if capacity == 0 || self.pages.len() == self.pages.capacity() {
                return Err(budget());
            }
            let mut page = Vec::new();
            page.try_reserve_exact(capacity).map_err(|_| budget())?;
            let bytes = page.capacity().saturating_mul(size_of::<Entry>());
            if bytes > self.limit_bytes - self.allocated_bytes {
                return Err(budget());
            }
            self.allocated_bytes += bytes;
            self.pages.push(page);
        }
        self.pages.last_mut().expect("admitted page").push(Entry {
            digest,
            marked: false,
        });
        self.entries = self
            .entries
            .checked_add(1)
            .ok_or_else(|| invalid("fingerprint entry count overflow"))?;
        Ok(())
    }

    fn position(&self, ordinal: u64) -> Result<(usize, usize)> {
        let Some(relative) = ordinal.checked_sub(self.first_ordinal) else {
            return Err(invalid("fingerprint ordinal outside validated sequence"));
        };
        if relative >= self.entries {
            return Err(invalid("fingerprint ordinal outside validated sequence"));
        }
        let index = usize::try_from(relative)
            .map_err(|_| invalid("fingerprint ordinal exceeds address space"))?;
        Ok((index / PAGE_ENTRIES, index % PAGE_ENTRIES))
    }

    pub fn matches(&self, ordinal: u64, digest: &[u8; 32]) -> Result<()> {
        let (page, slot) = self.position(ordinal)?;
        if self.pages[page][slot].digest != *digest {
            return Err(invalid("fingerprint mismatch"));
        }
        Ok(())
    }

    pub fn match_and_mark(&mut self, ordinal: u64, digest: &[u8; 32]) -> Result<()> {
        self.matches(ordinal, digest)?;
        let (page, slot) = self.position(ordinal)?;
        let entry = &mut self.pages[page][slot];
        if entry.marked {
            return Err(invalid("duplicate fingerprint coverage"));
        }
        entry.marked = true;
        self.marked += 1;
        Ok(())
    }

    pub fn len(&self) -> u64 {
        self.entries
    }
    pub fn first_ordinal(&self) -> u64 {
        self.first_ordinal
    }
    pub fn last_ordinal(&self) -> Option<u64> {
        self.entries
            .checked_sub(1)
            .and_then(|offset| self.first_ordinal.checked_add(offset))
    }
    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }
    pub fn marked(&self) -> u64 {
        self.marked
    }
    /// Requested allocator capacities, excluding allocator bookkeeping and this struct.
    pub fn allocated_bytes(&self) -> usize {
        self.allocated_bytes
    }
}

fn budget() -> StableError {
    StableError::new(
        "ORDINAL_PROOF_BUDGET",
        "fingerprint table allocation exceeds its budget or failed",
    )
}
fn invalid(message: &str) -> StableError {
    StableError::new("ORDINAL_PROOF_INVALID", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(seq: u64) -> [u8; 32] {
        *blake3::hash(&seq.to_le_bytes()).as_bytes()
    }

    #[test]
    fn paged_proofs_accept_reverse_coverage_without_payloads() {
        let limit = 2 * PAGE_ENTRIES * size_of::<Entry>() + 128;
        let mut table = OrdinalProofTable::new(limit).unwrap();
        assert!(table.is_empty());
        for seq in 1..=8193 {
            table.append(seq, digest(seq)).unwrap();
            assert!(table.allocated_bytes() <= limit);
        }
        for seq in (1..=8193).rev() {
            table.match_and_mark(seq, &digest(seq)).unwrap();
            assert!(table.match_and_mark(seq, &digest(seq)).is_err());
            table.matches(seq, &digest(seq)).unwrap();
        }
        assert_eq!(table.marked(), table.len());
    }

    #[test]
    fn invalid_or_exhausted_operations_preserve_admitted_entries() {
        assert!(OrdinalProofTable::new(0).is_err());
        assert!(OrdinalProofTable::new(32).is_err());
        let mut table = OrdinalProofTable::new(64).unwrap();
        assert!(table.append(0, digest(1)).is_err());
        assert!(table.append(2, digest(1)).is_err());
        table.append(1, digest(1)).unwrap();
        let before = table.allocated_bytes();
        for seq in [0, 2, u64::MAX] {
            assert!(table.matches(seq, &digest(1)).is_err());
        }
        assert!(table.match_and_mark(1, &digest(2)).is_err());
        assert_eq!(table.marked(), 0);
        assert_eq!(
            table.append(2, digest(2)).unwrap_err().code,
            "ORDINAL_PROOF_BUDGET"
        );
        assert_eq!(table.len(), 1);
        assert_eq!(table.allocated_bytes(), before);
        table.match_and_mark(1, &digest(1)).unwrap();
    }

    #[test]
    fn every_small_budget_is_bounded_through_exhaustion() {
        for limit in 57..1024 {
            let mut table = OrdinalProofTable::new(limit).unwrap();
            while table.append(table.len() + 1, [0; 32]).is_ok() {
                assert!(table.allocated_bytes() <= limit);
            }
            for seq in 1..=table.len() {
                table.matches(seq, &[0; 32]).unwrap();
            }
            assert!(table.allocated_bytes() <= limit);
        }
    }

    #[test]
    fn nonzero_dense_origin_preserves_lookup_and_budget_contract() {
        let mut table = OrdinalProofTable::with_first(10_000, 4096).unwrap();
        assert_eq!(
            (table.first_ordinal(), table.last_ordinal()),
            (10_000, None)
        );
        for ordinal in 10_000..10_100 {
            table.append(ordinal, digest(ordinal)).unwrap();
        }
        assert_eq!(table.last_ordinal(), Some(10_099));
        assert!(table.append(10_101, digest(10_101)).is_err());
        for ordinal in 10_000..10_100 {
            table.matches(ordinal, &digest(ordinal)).unwrap();
        }
        for ordinal in [0, 1, 9_999, 10_100] {
            assert!(table.matches(ordinal, &[0; 32]).is_err());
        }
        assert!(OrdinalProofTable::with_first(0, 4096).is_err());
    }
}
