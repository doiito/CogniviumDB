//! One move-only registration in the actual WAL owner. This is not a durable
//! format fence and grants no permission to append encrypted Retention records.
use super::*;
use cognivium_common::Deadline;

pub(in crate::engine::initialization::encrypted_bootstrap) struct RootUpgradeLease {
    owner: Arc<Owner>,
    original_head: u64,
    deadline: Deadline,
    // Keep the original owner/root alive until all lease data has been dropped.
    _memory: MemoryReservation,
}

impl WalOwnerSlot {
    pub(in crate::engine::initialization::encrypted_bootstrap) fn capture_root_upgrade(
        &self,
        expected: u64,
        parent: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<RootUpgradeLease> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !self.0.parent.shares_account(parent) {
            return Err(account());
        }
        let physical = self.access()?;
        if self.head() != expected || physical.head() != expected {
            return Err(stale());
        }
        if self.0.root_upgrade.load(Ordering::Acquire) {
            return Err(registered());
        }
        let memory = parent.reserve(lease_bytes()).map_err(memory_error)?;
        self.0
            .root_upgrade
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| registered())?;
        // From the successful CAS onward every exit, including unwind, owns
        // this RAII registration. No allocation, I/O or callback follows it.
        let lease = RootUpgradeLease {
            owner: self.0.clone(),
            original_head: expected,
            deadline,
            _memory: memory,
        };
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        drop(physical);
        Ok(lease)
    }
}

impl RootUpgradeLease {
    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_reserved_task(
        &self,
        task: &WalIoTask,
    ) -> Result<()> {
        task.require_identity()?;
        if !Arc::ptr_eq(&self.owner, &task.owner)
            || task.original_head != self.original_head
            || self.owner.phase.load(Ordering::Acquire) != RESERVED
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_unchanged(
        &self,
    ) -> Result<()> {
        self.require_current(
            &WalOwnerSlot(self.owner.clone()),
            &self.owner.parent,
            self.original_head,
        )
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn directory(
        &self,
    ) -> &std::fs::File {
        self.owner._root.directory()
    }

    /// Pure-memory handoff validation. Ordinary writes remain allowed while
    /// format I/O runs outside Engine; advancing its head makes this ticket stale.
    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_current(
        &self,
        slot: &WalOwnerSlot,
        parent: &SharedMemoryBudget,
        expected: u64,
    ) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !self.owner.parent.shares_account(parent) {
            return Err(account());
        }
        if !Arc::ptr_eq(&self.owner, &slot.0) || self.original_head != expected {
            return Err(stale());
        }
        let physical = slot.access()?;
        if slot.head() != self.original_head || physical.head() != self.original_head {
            return Err(stale());
        }
        Ok(())
    }
}

impl Drop for RootUpgradeLease {
    fn drop(&mut self) {
        self.owner.root_upgrade.store(false, Ordering::Release);
    }
}

const fn lease_bytes() -> usize {
    // The Arc allocation/root descriptor was paid by Owner; only the actual
    // lease and fixed alignment/stack-envelope margin are newly retained here.
    size_of::<RootUpgradeLease>() + 128
}

fn registered() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_ROOT_UPGRADE_BUSY".into(),
        message: "the original WAL owner already has a root upgrade".into(),
    }
}

fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_ROOT_UPGRADE_STALE".into(),
        message: "root upgrade no longer matches its original WAL owner and head".into(),
    }
}

fn account() -> Error {
    Error::CodedConflict {
        code: "ENCRYPTED_ROOT_UPGRADE_ACCOUNT".into(),
        message: "root upgrade requires the original catalog memory account".into(),
    }
}
