//! Parent-charged ownership for WAL-derived Claim and relationship ordinals.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget, StableError};

/// Conservative charge for one BTree entry, its node slack and owner metadata.
pub(in crate::engine) const HISTORY_ENTRY_CHARGE: usize = 1024;

#[derive(Debug)]
pub(in crate::engine) struct HistoryDirectoryAdmission {
    owner: MemoryReservation,
    remaining: usize,
}

#[derive(Debug)]
pub(super) struct HistoryDirectoryMemory {
    budget: SharedMemoryBudget,
    owned: MemoryReservation,
    pending: Option<HistoryDirectoryAdmission>,
    live: bool,
}

impl HistoryDirectoryMemory {
    pub(super) fn new(parent: &SharedMemoryBudget, hard_bytes: usize) -> Result<Self> {
        if hard_bytes == 0 {
            return Err(Error::InvalidInput(
                "history directory memory limit is invalid".into(),
            ));
        }
        let budget = parent.child(hard_bytes);
        let owned = budget.reserve(0).map_err(memory_error)?;
        Ok(Self {
            budget,
            owned,
            pending: None,
            live: false,
        })
    }

    pub(super) fn admit(&self, entries: usize) -> Result<Option<HistoryDirectoryAdmission>> {
        if self.pending.is_some() {
            return Err(corrupt_message(
                "history directory has an unfinished durable admission",
            ));
        }
        if entries == 0 {
            return Ok(None);
        }
        let bytes = entries.checked_mul(HISTORY_ENTRY_CHARGE).ok_or_else(|| {
            Error::InvalidInput("history directory admission size overflow".into())
        })?;
        Ok(Some(HistoryDirectoryAdmission {
            owner: self.budget.reserve(bytes).map_err(memory_error)?,
            remaining: entries,
        }))
    }

    pub(super) fn install(&mut self, admission: HistoryDirectoryAdmission) -> Result<()> {
        if !self.live || self.pending.is_some() || admission.remaining == 0 {
            return Err(corrupt_message(
                "history directory admission state is invalid",
            ));
        }
        self.pending = Some(admission);
        Ok(())
    }

    pub(super) fn consume(&mut self) -> Result<()> {
        if let Some(pending) = self.pending.as_mut() {
            if pending.remaining == 0 {
                return Err(corrupt_message("history directory admission is exhausted"));
            }
            pending.remaining -= 1;
            if pending.remaining == 0 {
                let admission = self.pending.take().expect("checked pending admission");
                self.owned
                    .absorb(admission.owner)
                    .map_err(|_| corrupt_message("history directory admission lineage changed"))?;
            }
            return Ok(());
        }
        if self.live {
            return Err(corrupt_message(
                "history directory write lacks pre-WAL admission",
            ));
        }
        // Recovery and verification have no WAL preparation stage. Their
        // transient States are still charged to the same process parent.
        self.owned.grow(HISTORY_ENTRY_CHARGE).map_err(memory_error)
    }

    pub(super) fn activate_live(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return Err(corrupt_message(
                "history directory recovery left an admission",
            ));
        }
        self.live = true;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn usage(&self) -> cognivium_common::MemoryUsage {
        self.budget.usage()
    }
}

fn memory_error(_: StableError) -> Error {
    Error::Backpressure {
        code: "HISTORY_DIRECTORY_MEMORY".into(),
        message: "history directory retained memory allowance exhausted".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abandoned_preparation_refunds_and_committed_owner_survives_transfer() {
        let parent = SharedMemoryBudget::new(4096);
        let mut memory = HistoryDirectoryMemory::new(&parent, 2048).unwrap();
        memory.activate_live().unwrap();
        drop(memory.admit(1).unwrap());
        assert_eq!(memory.usage().used, 0);
        let admission = memory.admit(2).unwrap().unwrap();
        memory.install(admission).unwrap();
        memory.consume().unwrap();
        assert_eq!(memory.usage().used, 2048);
        memory.consume().unwrap();
        assert_eq!(memory.usage().used, 2048);
        assert!(matches!(
            memory.admit(1),
            Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
        ));
        drop(memory);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn recovery_charge_is_bounded_and_online_append_requires_original_admission() {
        let parent = SharedMemoryBudget::new(4096);
        let mut memory = HistoryDirectoryMemory::new(&parent, 1024).unwrap();
        memory.consume().unwrap();
        assert_eq!(memory.usage().used, 1024);
        assert!(matches!(
            memory.consume(),
            Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
        ));
        memory.activate_live().unwrap();
        assert!(matches!(memory.consume(), Err(Error::Corruption { .. })));
        drop(memory);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn separate_directory_children_compete_for_one_process_parent() {
        let parent = SharedMemoryBudget::new(2048);
        let mut first = HistoryDirectoryMemory::new(&parent, 2048).unwrap();
        let mut second = HistoryDirectoryMemory::new(&parent, 2048).unwrap();
        first.consume().unwrap();
        second.consume().unwrap();
        assert_eq!(parent.usage().used, 2048);
        assert!(matches!(
            first.consume(),
            Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
        ));
        drop(second);
        first.consume().unwrap();
        drop(first);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn borrowed_recovery_parent_may_be_smaller_than_configured_child() {
        let parent = SharedMemoryBudget::new(1024);
        let mut memory = HistoryDirectoryMemory::new(&parent, 2048).unwrap();
        memory.consume().unwrap();
        assert!(matches!(
            memory.consume(),
            Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
        ));
    }
}
