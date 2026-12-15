//! The parser's allocation and admission move together into the shared reader.
use std::ops::Deref;
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, StableError};

use crate::model::GroupMetadata;

#[derive(Debug)]
pub(crate) struct ParsedDirectory {
    entries: Vec<GroupMetadata>,
    reservation: Option<MemoryReservation>,
}

#[derive(Debug)]
pub(crate) struct GroupDirectory {
    entries: Box<[GroupMetadata]>,
    _reservation: Option<MemoryReservation>,
}

/// Empty directories own no heap allocation or shared reservation token.
#[derive(Debug, Clone)]
pub(crate) struct SharedGroupDirectory(Option<Arc<GroupDirectory>>);

impl SharedGroupDirectory {
    pub(crate) fn freeze(parsed: ParsedDirectory) -> Result<Self> {
        let directory = parsed.freeze()?;
        Ok(Self(
            (!directory.entries.is_empty()).then(|| Arc::new(directory)),
        ))
    }

    #[cfg(test)]
    pub(crate) fn owner_for_test(&self) -> &Arc<GroupDirectory> {
        self.0.as_ref().expect("nonempty test directory")
    }

    #[cfg(test)]
    pub(crate) fn unique_entries_mut(&mut self) -> &mut [GroupMetadata] {
        Arc::get_mut(self.0.as_mut().expect("nonempty test directory"))
            .expect("unique test directory")
            .unique_entries_mut()
    }

    #[cfg(test)]
    pub(crate) fn heap_capacity_bytes(&self) -> usize {
        self.0.as_ref().map_or(0, |d| d.heap_capacity_bytes())
    }
}

impl AsRef<[GroupMetadata]> for SharedGroupDirectory {
    #[inline]
    fn as_ref(&self) -> &[GroupMetadata] {
        self.0.as_ref().map_or(&[], |d| d.entries.as_ref())
    }
}

impl Deref for SharedGroupDirectory {
    type Target = [GroupMetadata];
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

pub(crate) fn allocation_plan(count: usize) -> Result<(usize, usize)> {
    if count == 0 {
        return Ok((0, 0));
    }
    let array = count
        .checked_mul(size_of::<GroupMetadata>())
        .ok_or_else(overflow)?;
    let retained = array
        .checked_add(size_of::<GroupDirectory>())
        .and_then(|n| n.checked_add(4 * size_of::<usize>()))
        .ok_or_else(overflow)?;
    Ok((retained, array))
}

impl ParsedDirectory {
    pub(crate) fn new(entries: Vec<GroupMetadata>, reservation: Option<MemoryReservation>) -> Self {
        Self {
            entries,
            reservation,
        }
    }

    pub(crate) fn freeze(self) -> Result<GroupDirectory> {
        let capacity = self.entries.capacity();
        let len = self.entries.len();
        let entries = self.entries.into_boxed_slice();
        let mut reservation = self.reservation;
        // Exact-capacity parser buffers convert without allocating. The test
        // spare-capacity path prepays both buffers before growing its Vec.
        if let Some(reservation) = &mut reservation
            && capacity > len
        {
            let release = capacity
                .checked_mul(2)
                .and_then(|n| n.checked_sub(len))
                .and_then(|n| n.checked_mul(size_of::<GroupMetadata>()))
                .ok_or_else(overflow)?;
            reservation.shrink(release)?;
        }
        Ok(GroupDirectory {
            entries,
            _reservation: reservation,
        })
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.entries.capacity()
    }

    #[cfg(test)]
    pub(crate) fn reserve_for_test(&mut self, additional: usize) -> Result<()> {
        let next = self
            .entries
            .len()
            .checked_add(additional)
            .ok_or_else(overflow)?;
        if next <= self.entries.capacity() {
            return Ok(());
        }
        let prepaid = self
            .entries
            .capacity()
            .checked_mul(if self.entries.capacity() == self.entries.len() {
                1
            } else {
                2
            })
            .ok_or_else(overflow)?;
        let extra = next
            .checked_mul(2)
            .and_then(|n| n.checked_sub(prepaid))
            .and_then(|n| n.checked_mul(size_of::<GroupMetadata>()))
            .ok_or_else(overflow)?;
        if let Some(reservation) = &mut self.reservation {
            reservation.grow(extra)?;
        }
        if self.entries.try_reserve_exact(additional).is_err() {
            if let Some(reservation) = &mut self.reservation {
                reservation.shrink(extra)?;
            }
            return Err(overflow());
        }
        if self.entries.capacity() != next {
            return Err(overflow());
        }
        Ok(())
    }
}

impl Deref for ParsedDirectory {
    type Target = [GroupMetadata];
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl Deref for GroupDirectory {
    type Target = [GroupMetadata];
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl AsRef<[GroupMetadata]> for GroupDirectory {
    fn as_ref(&self) -> &[GroupMetadata] {
        &self.entries
    }
}

impl GroupDirectory {
    #[cfg(test)]
    pub(crate) fn unique_entries_mut(&mut self) -> &mut [GroupMetadata] {
        &mut self.entries
    }

    #[cfg(test)]
    pub(crate) fn heap_capacity_bytes(&self) -> usize {
        size_of::<Self>()
            + 2 * size_of::<usize>()
            + size_of_val(self.entries.as_ref())
            + self._reservation.as_ref().map_or(0, |r| {
                r.metadata_heap_bytes().expect("validated token ancestry")
            })
    }
}

fn overflow() -> StableError {
    StableError::new(
        "COLUMNAR_LIMIT",
        "group directory allocation plan exceeds address space",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fence_directory::GroupDirectoryBuilder;
    use crate::read_memory::ReadMemoryPool;
    use cognivium_common::SharedMemoryBudget;

    #[test]
    fn empty_shared_directory_has_no_owner_allocation_or_budget_charge() {
        let parent = SharedMemoryBudget::new(0);
        let pool = ReadMemoryPool::new(&parent);
        let parsed = GroupDirectoryBuilder::new(0, Some(&pool))
            .unwrap()
            .finish()
            .unwrap();
        let directory = SharedGroupDirectory::freeze(parsed).unwrap();
        let clone = directory.clone();
        assert!(directory.0.is_none() && clone.0.is_none());
        assert!(directory.is_empty() && clone.as_ref().is_empty());
        assert_eq!(directory.heap_capacity_bytes(), 0);
        assert_eq!(pool.usage().directory.used, 0);
        assert_eq!(pool.usage().directory_scratch.used, 0);
        drop((directory, clone));
        assert_eq!(parent.usage().used, 0);
    }
}
