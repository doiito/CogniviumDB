//! Borrowed traversal storage: reserve before allocation, retain old/new owners.
use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::{Result, memory_error, overflow};

pub(super) struct Workspace<T> {
    // Field order matters: data is destroyed before its allocation charge.
    values: Vec<T>,
    _owner: Option<MemoryReservation>,
}

impl<T> Workspace<T> {
    pub(super) fn new() -> Self {
        Self {
            values: Vec::new(),
            _owner: None,
        }
    }

    pub(super) fn reserve(&mut self, additional: usize, memory: &SharedMemoryBudget) -> Result<()> {
        let needed = self
            .values
            .len()
            .checked_add(additional)
            .ok_or_else(overflow)?;
        if needed <= self.values.capacity() {
            return Ok(());
        }
        let capacity = needed.max(self.values.capacity().checked_mul(2).ok_or_else(overflow)?);
        // Include allocation slack and the control object. Old storage remains
        // separately charged until append has moved its elements and it drops.
        let bytes = capacity
            .checked_mul(std::mem::size_of::<T>())
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(128))
            .ok_or_else(overflow)?;
        let owner = memory.reserve(bytes).map_err(|_| memory_error())?;
        let mut next = Self {
            values: Vec::new(),
            _owner: Some(owner),
        };
        next.values
            .try_reserve_exact(capacity)
            .map_err(|_| memory_error())?;
        if next
            .values
            .capacity()
            .checked_mul(std::mem::size_of::<T>())
            .is_none_or(|n| n > bytes)
        {
            return Err(memory_error());
        }
        next.values.append(&mut self.values);
        let old = std::mem::replace(self, next);
        drop(old);
        Ok(())
    }

    pub(super) fn push(&mut self, value: T, memory: &SharedMemoryBudget) -> Result<()> {
        self.reserve(1, memory)?;
        self.values.push(value);
        Ok(())
    }

    pub(super) fn pop(&mut self) -> Option<T> {
        self.values.pop()
    }

    pub(super) fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.values
    }

    pub(super) fn iter(&self) -> std::slice::Iter<'_, T> {
        self.values.iter()
    }

    #[cfg(test)]
    pub(super) fn owned_bytes(&self) -> usize {
        self._owner.as_ref().map_or(0, MemoryReservation::bytes)
    }
}
