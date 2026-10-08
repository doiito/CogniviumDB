//! Bounded, parent-charged ownership retained through actual backup publication.
use std::fmt::Debug;
use std::mem::size_of;
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};

pub(crate) type SourceOwner = Arc<dyn Debug + Send + Sync>;

#[derive(Debug)]
pub(crate) struct SourceOwners {
    owners: Vec<SourceOwner>,
    maximum: usize,
    memory: MemoryReservation,
}

impl SourceOwners {
    pub(crate) fn new(parent: &SharedMemoryBudget, maximum: usize) -> Result<Self> {
        if !(1..=65_536).contains(&maximum) {
            return Err(crate::limit("backup source owner limit"));
        }
        Ok(Self {
            owners: Vec::new(),
            maximum,
            memory: parent.reserve(size_of::<Self>())?,
        })
    }

    pub(crate) fn push(&mut self, owner: SourceOwner) -> Result<()> {
        if self.owners.len() >= self.maximum {
            return Err(crate::limit("backup source owner count exceeds file limit"));
        }
        if self.owners.len() == self.owners.capacity() {
            self.grow()?;
        }
        self.owners.push(owner);
        Ok(())
    }

    fn grow(&mut self) -> Result<()> {
        let old_bytes = Self::bytes(self.owners.capacity())?;
        let next = self
            .owners
            .capacity()
            .max(4)
            .checked_mul(2)
            .ok_or_else(|| crate::limit("backup source owner capacity overflows"))?
            .min(self.maximum);
        let requested = Self::bytes(next)?;
        // Old and replacement arrays coexist. Never temporarily lose existing
        // pins or allocate an uncharged new array when the parent is pressured.
        self.memory.grow(requested)?;
        let mut replacement = Vec::new();
        if replacement.try_reserve_exact(next).is_err() {
            self.memory.shrink(requested)?;
            return Err(memory_error());
        }
        let actual = Self::bytes(replacement.capacity())?;
        if actual > requested {
            if let Err(error) = self.memory.grow(actual - requested) {
                drop(replacement);
                self.memory.shrink(requested)?;
                return Err(error);
            }
        } else {
            self.memory.shrink(requested - actual)?;
        }
        replacement.append(&mut self.owners);
        let previous = std::mem::replace(&mut self.owners, replacement);
        drop(previous);
        self.memory.shrink(old_bytes)?;
        Ok(())
    }

    fn bytes(capacity: usize) -> Result<usize> {
        capacity
            .checked_mul(size_of::<SourceOwner>())
            .ok_or_else(|| crate::limit("backup source owner bytes overflow"))
    }
}

fn memory_error() -> StableError {
    StableError {
        code: "BACKUP_SOURCE_OWNER_MEMORY".into(),
        message: "backup source owner allocation failed".into(),
        retryable: true,
    }
}

#[cfg(test)]
mod tests;
