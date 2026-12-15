//! Only short metadata critical sections; slots never contain public owners.
use super::*;
use std::sync::{Mutex, MutexGuard};

struct Slot {
    token: u64,
    data: Arc<SnapshotData>,
}
#[derive(Default)]
struct Leases {
    slots: Vec<Option<Slot>>,
    slot_memory: Option<MemoryReservation>,
    owners: usize,
    bindings: usize,
    epoch: u64,
    invalid: bool,
}

pub(crate) struct Registry {
    leases: Mutex<Leases>,
    parent: SharedMemoryBudget,
    _memory: MemoryReservation,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArtifactSnapshotRegistry")
            .finish_non_exhaustive()
    }
}

pub(super) struct Registration {
    registry: Arc<Registry>,
    slot: usize,
    token: u64,
}
impl Registration {
    pub(super) fn require_healthy(&self) -> Result<()> {
        self.registry.audit().map(|_| ())
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.registry.release(self.slot, self.token);
    }
}

impl Registry {
    pub(super) fn new(parent: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let memory = parent.reserve(size_of::<Self>() + 2 * size_of::<usize>() + 128)?;
        Ok(Arc::new(Self {
            leases: Mutex::new(Leases::default()),
            parent: parent.clone(),
            _memory: memory,
        }))
    }

    pub(super) fn require_parent(&self, parent: &SharedMemoryBudget) -> Result<()> {
        if !self.parent.shares_account(parent) {
            return Err(StableError::new(
                "INDEX_ARTIFACT_SNAPSHOT_PARENT",
                "artifact snapshot must use the catalog's original account",
            ));
        }
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Leases>> {
        let leases = self.leases.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => busy("artifact snapshot registry is busy"),
            TryLockError::Poisoned(_) => corrupt(),
        })?;
        if leases.invalid {
            return Err(corrupt());
        }
        Ok(leases)
    }

    pub(super) fn audit(&self) -> Result<(u64, usize, usize)> {
        let leases = self.lock()?;
        Ok((leases.epoch, leases.owners, leases.bindings))
    }

    pub(super) fn register(
        self: &Arc<Self>,
        data: &Arc<SnapshotData>,
        deadline: Deadline,
    ) -> Result<Registration> {
        let mut leases = self.lock()?;
        deadline.check()?;
        let Some(next_epoch) = leases.epoch.checked_add(1) else {
            leases.invalid = true;
            return Err(corrupt());
        };
        let Some(next_owners) = leases.owners.checked_add(1) else {
            leases.invalid = true;
            return Err(corrupt());
        };
        let Some(next_bindings) = leases.bindings.checked_add(data.bindings.len()) else {
            leases.invalid = true;
            return Err(corrupt());
        };
        let mut retired = None;
        let slot = if let Some(slot) = leases.slots.iter().position(Option::is_none) {
            slot
        } else {
            let slot = leases.slots.len();
            if slot == leases.slots.capacity() {
                let capacity = slot
                    .checked_mul(2)
                    .map(|v| v.max(1))
                    .ok_or_else(allocation_failed)?;
                let bytes = capacity
                    .checked_mul(size_of::<Option<Slot>>())
                    .and_then(|v| v.checked_add(128))
                    .ok_or_else(allocation_failed)?;
                // Admit the complete replacement while the old buffer remains paid.
                let memory = self.parent.reserve(bytes)?;
                let mut slots = Vec::new();
                slots
                    .try_reserve_exact(capacity)
                    .map_err(|_| allocation_failed())?;
                if slots.capacity() != capacity {
                    return Err(allocation_failed());
                }
                slots.extend(leases.slots.iter_mut().map(Option::take));
                let old = std::mem::replace(&mut leases.slots, slots);
                retired = Some((old, leases.slot_memory.replace(memory)));
            }
            leases.slots.push(None);
            slot
        };
        leases.slots[slot] = Some(Slot {
            token: next_epoch,
            data: data.clone(),
        });
        leases.epoch = next_epoch;
        leases.owners = next_owners;
        leases.bindings = next_bindings;
        drop(leases);
        drop(retired);
        Ok(Registration {
            registry: self.clone(),
            slot,
            token: next_epoch,
        })
    }

    pub(super) fn require_unpinned(
        &self,
        index_id: &IndexId,
        generations: &[Generation],
    ) -> Result<()> {
        let leases = self.lock()?;
        for slot in leases.slots.iter().flatten() {
            for generation in generations {
                if slot
                    .data
                    .bindings
                    .binary_search_by(|binding| {
                        binding
                            .index_id
                            .cmp(index_id)
                            .then(binding.generation.cmp(generation))
                    })
                    .is_ok()
                {
                    return Err(busy(
                        "index artifact binding is retained by an owned snapshot",
                    ));
                }
            }
        }
        Ok(())
    }

    fn release(&self, index: usize, token: u64) {
        // Does not touch Catalog state. Poison/overflow leaves the registry
        // fenced, with old bindings retained until its Catalog/root is dropped.
        let Ok(mut leases) = self.leases.lock() else {
            return;
        };
        if leases.invalid {
            return;
        }
        let Some(slot) = leases.slots.get(index).and_then(Option::as_ref) else {
            leases.invalid = true;
            return;
        };
        if slot.token != token {
            leases.invalid = true;
            return;
        }
        let count = slot.data.bindings.len();
        let next = leases
            .epoch
            .checked_add(1)
            .zip(leases.owners.checked_sub(1))
            .zip(leases.bindings.checked_sub(count));
        let Some(((epoch, owners), bindings)) = next else {
            leases.invalid = true;
            return;
        };
        let removed = leases.slots[index].take();
        leases.epoch = epoch;
        leases.owners = owners;
        leases.bindings = bindings;
        let retired = if owners == 0 {
            Some((std::mem::take(&mut leases.slots), leases.slot_memory.take()))
        } else {
            None
        };
        drop(leases);
        // No potentially large snapshot or allocation sponsor drops under lock.
        drop(removed);
        drop(retired);
    }
}

#[cfg(test)]
mod tests;
