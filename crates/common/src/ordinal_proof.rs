//! Bounded, paged fingerprints for a dense sequence with an explicit origin.
//! No payload retention.
use crate::{Result, SharedMemoryBudget, StableError};
use std::mem::size_of;

mod memory;
use memory::{ALLOCATION_ENVELOPE_BYTES, AllocationOwner};

#[cfg(test)]
mod bench;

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
    allocation_owner: Option<AllocationOwner>,
}

impl OrdinalProofTable {
    pub fn new(limit_bytes: usize) -> Result<Self> {
        Self::with_first(1, limit_bytes)
    }

    pub fn with_first(first_ordinal: u64, limit_bytes: usize) -> Result<Self> {
        Self::build(first_ordinal, limit_bytes, None)
    }

    pub fn new_with_memory(limit_bytes: usize, memory: &SharedMemoryBudget) -> Result<Self> {
        Self::with_first_and_memory(1, limit_bytes, memory)
    }

    pub fn with_first_and_memory(
        first_ordinal: u64,
        limit_bytes: usize,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        Self::build(first_ordinal, limit_bytes, Some(memory))
    }

    fn build(
        first_ordinal: u64,
        limit_bytes: usize,
        memory: Option<&SharedMemoryBudget>,
    ) -> Result<Self> {
        if first_ordinal == 0 {
            return Err(invalid("fingerprint sequence must be 1-based"));
        }
        let page_count = limit_bytes.div_ceil(PAGE_ENTRIES * size_of::<Entry>());
        let mut pages = Vec::<Vec<Entry>>::new();
        let requested_directory_bytes = page_count
            .checked_mul(size_of::<Vec<Entry>>())
            .ok_or_else(budget)?;
        if page_count == 0
            || requested_directory_bytes > limit_bytes.saturating_sub(size_of::<Entry>())
        {
            return Err(budget());
        }
        let mut allocation_owner = memory
            .map(|memory| AllocationOwner::new(memory, requested_directory_bytes))
            .transpose()?;
        pages.try_reserve_exact(page_count).map_err(|_| {
            allocation_owner
                .as_ref()
                .map_or_else(budget, |_| memory::allocation_failed())
        })?;
        let allocated_bytes = pages.capacity().saturating_mul(size_of::<Vec<Entry>>());
        if allocated_bytes > limit_bytes.saturating_sub(size_of::<Entry>()) {
            return Err(budget());
        }
        if let Some(owner) = allocation_owner.as_mut() {
            owner.reconcile_payload(requested_directory_bytes, allocated_bytes)?;
        }
        Ok(Self {
            pages,
            entries: 0,
            marked: 0,
            allocated_bytes,
            limit_bytes,
            first_ordinal,
            allocation_owner,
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
            let requested_bytes = capacity
                .checked_mul(size_of::<Entry>())
                .ok_or_else(budget)?;
            let growth = self
                .allocation_owner
                .as_mut()
                .map(|owner| owner.grow(requested_bytes))
                .transpose()?;
            let mut page = Vec::new();
            if page.try_reserve_exact(capacity).is_err() {
                if let (Some(owner), Some(growth)) = (self.allocation_owner.as_mut(), growth) {
                    owner.rollback_growth(growth);
                    return Err(memory::allocation_failed());
                }
                return Err(budget());
            }
            let bytes = page.capacity().saturating_mul(size_of::<Entry>());
            if bytes > self.limit_bytes - self.allocated_bytes {
                if let (Some(owner), Some(growth)) = (self.allocation_owner.as_mut(), growth) {
                    owner.rollback_growth(growth);
                }
                return Err(budget());
            }
            if let (Some(owner), Some(growth)) = (self.allocation_owner.as_mut(), growth) {
                if let Err(error) = owner.reconcile_payload(requested_bytes, bytes) {
                    owner.rollback_growth(growth);
                    return Err(error);
                }
                owner.commit_growth(
                    memory::charge(bytes).expect("proof page charge was checked before allocation"),
                );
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

    pub fn charged_bytes(&self) -> usize {
        self.allocation_owner
            .as_ref()
            .map_or(0, AllocationOwner::charged_bytes)
    }

    pub fn allocation_count(&self) -> u64 {
        self.allocation_owner
            .as_ref()
            .map_or(0, AllocationOwner::allocations)
    }

    pub fn maximum_allocation_request_bytes(&self) -> usize {
        self.allocation_owner
            .as_ref()
            .map_or(0, AllocationOwner::maximum_request_bytes)
    }

    pub fn maximum_governed_charge(logical_bytes: usize, table_count: usize) -> Result<usize> {
        if table_count == 0 {
            return Err(invalid("proof table count must be nonzero"));
        }
        let page_bytes = PAGE_ENTRIES
            .checked_mul(size_of::<Entry>())
            .ok_or_else(budget)?;
        let page_allocations = logical_bytes
            .div_ceil(page_bytes)
            .checked_add(table_count)
            .ok_or_else(budget)?;
        let allocations = page_allocations
            .checked_add(table_count)
            .ok_or_else(budget)?;
        logical_bytes
            .checked_add(
                allocations
                    .checked_mul(ALLOCATION_ENVELOPE_BYTES)
                    .ok_or_else(budget)?,
            )
            .ok_or_else(budget)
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

    #[test]
    fn governed_growth_competes_with_parent_and_releases_exactly() {
        let logical = 2 * PAGE_ENTRIES * size_of::<Entry>() + 256;
        let limit = OrdinalProofTable::maximum_governed_charge(logical, 1).unwrap();
        let parent = SharedMemoryBudget::new(limit);
        let child = parent.child(limit);
        let mut table = OrdinalProofTable::new_with_memory(logical, &child).unwrap();
        assert_eq!(table.allocation_count(), 1);
        assert_eq!(table.charged_bytes(), child.usage().used);
        assert_eq!(parent.usage().used, child.usage().used);

        let remaining = parent.usage().limit - parent.usage().used;
        let competitor = parent.reserve(remaining).unwrap();
        let error = table.append(1, digest(1)).unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert!(error.retryable);
        assert_eq!(table.len(), 0);
        assert_eq!(table.allocation_count(), 1);
        drop(competitor);

        for ordinal in 1..=PAGE_ENTRIES as u64 + 1 {
            table.append(ordinal, digest(ordinal)).unwrap();
        }
        assert_eq!(table.allocation_count(), 3);
        assert_eq!(table.charged_bytes(), child.usage().used);
        assert_eq!(parent.usage().used, child.usage().used);
        assert!(table.allocated_bytes() <= logical);
        assert!(table.charged_bytes() <= limit);
        drop(table);
        assert_eq!(child.usage().used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn maximum_governed_charge_covers_two_table_splits() {
        for logical in [114_usize, 4096, 1 << 20] {
            let limit = OrdinalProofTable::maximum_governed_charge(logical, 2).unwrap();
            for left in [57, logical / 3, logical / 2, logical - 57] {
                let right = logical - left;
                if left < 57 || right < 57 {
                    continue;
                }
                let parent = SharedMemoryBudget::new(limit);
                let left_table = OrdinalProofTable::new_with_memory(left, &parent).unwrap();
                let right_table = OrdinalProofTable::new_with_memory(right, &parent).unwrap();
                assert!(parent.usage().used <= limit);
                drop((left_table, right_table));
                assert_eq!(parent.usage().used, 0);
            }
        }
    }
}
