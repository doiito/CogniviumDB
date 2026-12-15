//! Per-generation logical protection; final release never takes Catalog locks.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Debug)]
pub(crate) struct Cell {
    count: AtomicUsize,
    invalid: AtomicBool,
    _memory: MemoryReservation,
}

impl Cell {
    pub(super) fn new(memory: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let retained = memory.reserve(Self::charge())?;
        Ok(Arc::new(Self {
            count: AtomicUsize::new(0),
            invalid: AtomicBool::new(false),
            _memory: retained,
        }))
    }
    pub(crate) const fn charge() -> usize {
        size_of::<Self>() + 2 * size_of::<usize>() + 128
    }
    pub(crate) fn require_healthy(&self) -> Result<()> {
        if self.invalid.load(Ordering::Acquire) {
            Err(poisoned())
        } else {
            Ok(())
        }
    }
    pub(crate) fn require_unpinned(&self) -> Result<()> {
        self.require_healthy()?;
        if self.count.load(Ordering::Acquire) != 0 {
            Err(busy())
        } else {
            Ok(())
        }
    }
}

#[derive(Debug)]
pub(super) struct Pin(Arc<Cell>);
impl Pin {
    pub(super) fn acquire(cell: &Arc<Cell>) -> Result<Self> {
        cell.require_healthy()?;
        cell.count
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| {
                cell.invalid.store(true, Ordering::Release);
                poisoned()
            })?;
        Ok(Self(cell.clone()))
    }
    pub(super) fn require_healthy(&self) -> Result<()> {
        self.0.require_healthy()
    }
}
impl Drop for Pin {
    fn drop(&mut self) {
        if self
            .0
            .count
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_err()
        {
            self.0.invalid.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn logical_pin_overflow_and_underflow_never_wrap_or_reauthorize_destruction() {
        let parent = SharedMemoryBudget::new(4096);
        let cell = Cell::new(&parent).unwrap();
        cell.count.store(usize::MAX, Ordering::Release);
        assert_eq!(
            Pin::acquire(&cell).unwrap_err().code,
            "RETENTION_ARTIFACT_SNAPSHOT_POISONED"
        );
        assert_eq!(cell.count.load(Ordering::Acquire), usize::MAX);
        assert!(cell.require_unpinned().is_err());
        drop(cell);
        assert_eq!(parent.usage().used, 0);
        let cell = Cell::new(&parent).unwrap();
        let pin = Pin::acquire(&cell).unwrap();
        cell.count.store(0, Ordering::Release);
        drop(pin);
        assert_eq!(cell.count.load(Ordering::Acquire), 0);
        assert_eq!(
            cell.require_unpinned().unwrap_err().code,
            "RETENTION_ARTIFACT_SNAPSHOT_POISONED"
        );
        drop(cell);
        assert_eq!(parent.usage().used, 0);
    }
}
