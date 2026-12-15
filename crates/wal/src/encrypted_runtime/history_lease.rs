//! Same-owner history intervals, admitted in the original recovery account.
use std::sync::{Arc, Mutex};

use cognivium_common::MemoryReservation;

use super::*;
use crate::deadline_io::WalIo;

const ALLOCATION_ENVELOPE: usize = size_of::<[usize; 8]>();

#[derive(Clone, Copy)]
struct Entry {
    serial: u64,
    first: u64,
    last: u64,
    historical_objects: u64,
}

struct Entries {
    values: Vec<Entry>,
    capacity_owner: Option<MemoryReservation>,
    next_serial: u64,
}

pub(super) struct HistoryPins {
    entries: Mutex<Entries>,
    memory: WalRecoveryMemory,
    _owner: MemoryReservation,
}

/// Owns one selected WAL history interval without holding per-file handles.
/// Keep the original live runtime, exclusive database root lock and active key
/// policy for its entire lifetime. This does not own Storage or recovery packs
/// and is not by itself a complete online backup snapshot.
pub struct EncryptedWalHistoryLease {
    pins: Arc<HistoryPins>,
    serial: u64,
    head: u64,
    _owner: MemoryReservation,
}

impl fmt::Debug for EncryptedWalHistoryLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalHistoryLease")
            .field("head", &self.head)
            .finish_non_exhaustive()
    }
}

pub(super) const fn registry_charge() -> usize {
    size_of::<HistoryPins>() + 2 * size_of::<usize>() + ALLOCATION_ENVELOPE
}

fn capacity_charge(capacity: usize) -> Result<usize> {
    capacity
        .checked_mul(size_of::<Entry>())
        .and_then(|bytes| bytes.checked_add(ALLOCATION_ENVELOPE))
        .ok_or_else(|| limit("encrypted WAL snapshot registry size exhausted"))
}

impl HistoryPins {
    fn new(memory: &WalRecoveryMemory) -> Result<Arc<Self>> {
        let owner = memory.reserve_adapter_decode(registry_charge())?;
        Ok(Arc::new(Self {
            entries: Mutex::new(Entries {
                values: Vec::new(),
                capacity_owner: None,
                next_serial: 1,
            }),
            memory: memory.clone(),
            _owner: owner,
        }))
    }

    fn register(
        self: &Arc<Self>,
        mut entry: Entry,
        head: u64,
        io: WalIo<'_>,
    ) -> Result<EncryptedWalHistoryLease> {
        let owner = self
            .memory
            .reserve_adapter_decode(size_of::<EncryptedWalHistoryLease>())?;
        let mut entries = self.entries.lock().map_err(|_| poisoned())?;
        io.check()?;
        if entry.first == 0
            || entry.first > entry.last
            || entries.values.last().is_some_and(|previous| {
                entry.first < previous.first
                    || entry.last < previous.last
                    || entry.historical_objects > previous.historical_objects
            })
        {
            return Err(corrupt("encrypted WAL snapshot owner interval regressed"));
        }
        let next = entries
            .next_serial
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL snapshot serial exhausted"))?;
        if entries.values.len() == entries.values.capacity() {
            let capacity = entries
                .values
                .capacity()
                .max(1)
                .checked_mul(if entries.values.is_empty() { 1 } else { 2 })
                .ok_or_else(|| limit("encrypted WAL snapshot capacity exhausted"))?;
            // Keep the old allocation and its charge until the replacement
            // has been allocated, admitted and installed in full.
            let mut capacity_owner = self
                .memory
                .reserve_adapter_decode(capacity_charge(capacity)?)?;
            let mut replacement = Vec::new();
            replacement
                .try_reserve_exact(capacity)
                .map_err(|_| self.memory.allocation_failed())?;
            let actual = capacity_charge(replacement.capacity())?;
            if actual > capacity_owner.bytes() {
                capacity_owner.grow(actual - capacity_owner.bytes())?;
            }
            io.check()?;
            replacement.extend_from_slice(&entries.values);
            let previous = std::mem::replace(&mut entries.values, replacement);
            let previous_owner = entries.capacity_owner.replace(capacity_owner);
            drop(previous);
            drop(previous_owner);
        }
        entry.serial = entries.next_serial;
        entries.values.push(entry);
        entries.next_serial = next;
        Ok(EncryptedWalHistoryLease {
            pins: self.clone(),
            serial: entry.serial,
            head,
            _owner: owner,
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        drop(self.entries.lock().map_err(|_| poisoned())?);
        Ok(())
    }

    pub(super) fn contains(&self, id: u64) -> bool {
        match self.entries.lock() {
            Ok(entries) => {
                // Both interval endpoints grow monotonically in this live
                // owner. The latest eligible interval has the greatest end.
                let end = entries.values.partition_point(|e| e.first <= id);
                end != 0 && id <= entries.values[end - 1].last
            }
            // Never turn a poisoned ownership ledger into deletion authority.
            Err(_) => true,
        }
    }

    pub(super) fn historical_objects(&self) -> Result<u64> {
        Ok(self
            .entries
            .lock()
            .map_err(|_| poisoned())?
            .values
            .first()
            .map_or(0, |e| e.historical_objects))
    }
}

impl EncryptedWalRuntime {
    /// Captures a range before later retention publication. The mutable owner
    /// borrow orders registration against publication, including a previously
    /// prepared retention request. No KMS, namespace or I/O admission occurs.
    pub fn capture_history_lease(&mut self) -> Result<EncryptedWalHistoryLease> {
        self.require_active()?;
        let io = WalIo::unbounded(&self.resources.governor, IoContext::maintenance());
        io.check()?;
        let historical =
            key_dependency_snapshot(&self.manifest, self.resources.root.key_id.as_str())?;
        let entry = Entry {
            serial: 0,
            first: self
                .manifest
                .sealed
                .first()
                .map_or(self.manifest.current.id, |s| s.identity.id),
            last: self.manifest.current.id,
            historical_objects: historical.historical_objects,
        };
        let pins = match &self.history_pins {
            Some(pins) => pins.clone(),
            None => HistoryPins::new(&self.resources.memory)?,
        };
        let lease = pins.register(entry, self.head, io)?;
        self.history_pins = Some(pins);
        Ok(lease)
    }
}

impl EncryptedWalHistoryLease {
    pub(super) fn belongs_to(&self, pins: &Arc<HistoryPins>) -> bool {
        Arc::ptr_eq(&self.pins, pins)
    }
    pub const fn head(&self) -> u64 {
        self.head
    }
}

impl Drop for EncryptedWalHistoryLease {
    fn drop(&mut self) {
        let Ok(mut entries) = self.pins.entries.lock() else {
            // Retain the range on poison; reports reject and reclaim retains.
            return;
        };
        if let Ok(index) = entries
            .values
            .binary_search_by_key(&self.serial, |e| e.serial)
        {
            entries.values.remove(index);
        }
        if entries.values.is_empty() {
            let allocation = std::mem::take(&mut entries.values);
            drop(allocation);
            entries.capacity_owner = None;
        }
    }
}

fn poisoned() -> StableError {
    StableError::new(
        "WAL_SNAPSHOT_LEASE_POISONED",
        "encrypted WAL snapshot ownership ledger is poisoned",
    )
}

#[cfg(test)]
mod tests;
