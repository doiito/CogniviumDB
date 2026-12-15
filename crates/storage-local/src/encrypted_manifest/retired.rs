//! Paid immutable Control debt; cloning a model never copies the old catalog.
mod entry;
#[cfg(test)]
mod tests;
mod validation;

use super::EncryptedFileBinding;
use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;
use entry::Entry;
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::mem::size_of;
use std::sync::Arc;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetirementRecord {
    pub name: String,
    pub physical: EncryptedFileBinding,
    pub retired_generation: u64,
    pub phase: RetirementPhase,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RetirementPhase {
    Published,
    MoveIntent,
    Quarantined { started_unix_millis: u64 },
}

struct Records {
    entries: Vec<Entry>,
    next: Option<Arc<Self>>,
    count: usize,
    account: Option<SharedMemoryBudget>,
    memory: Option<MemoryReservation>,
}

impl Drop for Records {
    fn drop(&mut self) {
        while let Some(next) = self.next.take() {
            match Arc::try_unwrap(next) {
                Ok(mut unique) => self.next = unique.next.take(),
                Err(shared) => {
                    drop(shared);
                    break;
                }
            }
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct RetirementCatalog(Option<Arc<Records>>);

/// Read-only record reference. The original entry fee follows its last owner;
/// only the catalog's private phase-copy path can obtain mutable records.
#[derive(Clone)]
pub(crate) struct RetirementEntry(Entry);

impl std::ops::Deref for RetirementEntry {
    type Target = RetirementRecord;
    fn deref(&self) -> &Self::Target {
        self.0.record()
    }
}

impl std::fmt::Debug for RetirementCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RetirementCatalog")
            .field("records", &self.len())
            .finish_non_exhaustive()
    }
}

impl RetirementCatalog {
    /// Share paid immutable entries; prepay independent copies only where a
    /// phase may change. Removals need no record copy. Never mutate the source.
    pub(crate) fn phase_candidate(
        &self,
        memory: &SharedMemoryBudget,
        may_change: impl Fn(usize) -> bool,
    ) -> Result<Self> {
        if !self.is_paid_on(memory) {
            return Err(fee_error());
        }
        if self.is_empty() {
            return Ok(Self::default());
        }
        let copies = (0..self.len()).filter(|index| may_change(*index)).count();
        let mut charge = reserve(memory, self.len(), copies)?;
        let mut remaining_copies = copies;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(self.len())
            .map_err(|_| fee_error())?;
        for (index, entry) in self.entries().enumerate() {
            entries.push(if may_change(index) {
                // A stateful selector cannot spend the node/vector portion of
                // the original admission on extra copied records.
                remaining_copies = remaining_copies.checked_sub(1).ok_or_else(fee_error)?;
                Entry::paid(
                    entry.record().clone(),
                    memory,
                    charge.split_off(record_bytes()?)?,
                )
            } else {
                entry.clone()
            });
        }
        if remaining_copies != 0 {
            return Err(fee_error());
        }
        Ok(Self(Some(Arc::new(Records {
            entries,
            next: None,
            count: self.len(),
            account: Some(memory.clone()),
            memory: Some(charge),
        }))))
    }

    /// Only phases or removals can change; immutable identities stay bound.
    pub(crate) fn advance_unique(
        &mut self,
        mut advance: impl FnMut(usize, &RetirementRecord) -> Option<RetirementPhase>,
    ) -> Result<()> {
        let Some(node) = &mut self.0 else {
            return Ok(());
        };
        let node = Arc::get_mut(node).ok_or_else(fee_error)?;
        if node.next.is_some() || node.memory.is_none() {
            return Err(fee_error());
        }
        let mut index = 0;
        let mut refused = None;
        node.entries.retain_mut(|entry| {
            let phase = advance(index, entry.record());
            index += 1;
            if let Some(phase) = phase {
                if let Err(error) = entry.advance(phase) {
                    refused = Some(error);
                }
                true
            } else {
                false
            }
        });
        node.count = node.entries.len();
        if let Some(error) = refused {
            return Err(error);
        }
        if node.count == 0 {
            self.0 = None;
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |node| node.count)
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &RetirementRecord> + Clone {
        self.entries().map(Entry::record)
    }

    pub(crate) fn shared_entries(
        &self,
        memory: &SharedMemoryBudget,
    ) -> Result<impl Iterator<Item = RetirementEntry> + Clone> {
        if !self.is_paid_on(memory) {
            return Err(fee_error());
        }
        Ok(self.entries().cloned().map(RetirementEntry))
    }

    fn entries(&self) -> impl Iterator<Item = &Entry> + Clone {
        std::iter::successors(self.0.as_deref(), |node| node.next.as_deref())
            .flat_map(|node| node.entries.iter())
    }

    pub(crate) fn is_paid_on(&self, memory: &SharedMemoryBudget) -> bool {
        std::iter::successors(self.0.as_deref(), |node| node.next.as_deref()).all(|node| {
            node.memory.is_some()
                && node
                    .account
                    .as_ref()
                    .is_some_and(|account| account.shares_account(memory))
                && node.entries.iter().all(|entry| entry.is_paid_on(memory))
        })
    }

    /// Called before a decoded model escapes its original Control input fee.
    pub(crate) fn pay_decoded(&mut self, memory: &SharedMemoryBudget) -> Result<()> {
        let Some(node) = &mut self.0 else {
            return Ok(());
        };
        let node = Arc::get_mut(node).ok_or_else(fee_error)?;
        if node.next.is_some() || node.memory.is_some() || node.account.is_some() {
            return Err(fee_error());
        }
        if !node.entries.iter().all(Entry::is_unpaid_unique) {
            return Err(fee_error());
        }
        let mut charge = reserve(memory, node.entries.capacity(), node.entries.len())?;
        for entry in &mut node.entries {
            entry.pay(memory, charge.split_off(record_bytes()?)?)?;
        }
        node.account = Some(memory.clone());
        node.memory = Some(charge);
        Ok(())
    }

    /// Evaluate the iterator only after the original account pays for all
    /// slots, bounded strings, allocator envelopes and the new Arc node.
    pub(crate) fn append(
        &self,
        memory: &SharedMemoryBudget,
        count: usize,
        records: impl Iterator<Item = RetirementRecord>,
    ) -> Result<Self> {
        if !self.is_paid_on(memory) {
            return Err(fee_error());
        }
        if count == 0 {
            return Ok(self.clone());
        }
        let total = self.len().checked_add(count).ok_or_else(fee_error)?;
        let mut charge = reserve(memory, count, count)?;
        let mut entries = Vec::new();
        entries.try_reserve_exact(count).map_err(|_| fee_error())?;
        for record in records.take(count.checked_add(1).ok_or_else(fee_error)?) {
            if entries.len() == count {
                return Err(fee_error());
            }
            entries.push(Entry::paid(
                record,
                memory,
                charge.split_off(record_bytes()?)?,
            ));
        }
        if entries.len() != count {
            return Err(fee_error());
        }
        Ok(Self(Some(Arc::new(Records {
            entries,
            next: self.0.clone(),
            count: total,
            account: Some(memory.clone()),
            memory: Some(charge),
        }))))
    }
}

impl PartialEq for RetirementCatalog {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}
impl Eq for RetirementCatalog {}

impl Serialize for RetirementCatalog {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.len()))?;
        for record in self.iter() {
            sequence.serialize_element(record)?;
        }
        sequence.end()
    }
}

impl<'de> Deserialize<'de> for RetirementCatalog {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let entries = Vec::<Entry>::deserialize(deserializer)?;
        if entries.is_empty() {
            return Ok(Self::default());
        }
        Ok(Self(Some(Arc::new(Records {
            count: entries.len(),
            entries,
            next: None,
            account: None,
            memory: None,
        }))))
    }
}

fn record_bytes() -> Result<usize> {
    size_of::<entry::PaidRecord>()
        .checked_add(64 + 25 + MAX_KEY_ID_BYTES)
        .and_then(|n| n.checked_add(32 * size_of::<usize>()))
        .ok_or_else(fee_error)
}

fn reserve(memory: &SharedMemoryBudget, slots: usize, copies: usize) -> Result<MemoryReservation> {
    let records = copies.checked_mul(record_bytes()?).ok_or_else(fee_error)?;
    let bytes = slots
        .checked_mul(size_of::<Entry>())
        .and_then(|n| n.checked_add(records))
        .and_then(|n| n.checked_add(size_of::<Records>() + size_of::<[usize; 8]>()))
        .ok_or_else(fee_error)?;
    memory.reserve(bytes).map_err(|_| fee_error())
}

fn fee_error() -> StableError {
    StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "persistent retirement metadata exceeds its original account".into(),
        retryable: true,
    }
}
