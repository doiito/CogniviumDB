//! Prepaid publication debt; namespace reclamation is a separate owned step.
mod admission;
mod namespace;
mod online;
mod restore;
mod verify;

#[cfg(test)]
pub(in crate::encrypted_manifest::files) use namespace::test_clock::ClockGuard;
pub(super) use namespace::{RetiredNamespace, is_quarantine_name, quarantine_parts};

use std::mem::{align_of, size_of};
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_storage_columnar::SegmentReader;
use cognivium_storage_delta::ImmutableRun;

use super::{EncryptedManifest, EncryptedManifestFiles, corrupt, limit, reserve_memory};
use crate::encrypted_manifest::EncryptedFileBinding;
use crate::lifecycle::ReaderLease;
use crate::physical_metrics::PhysicalMetrics;
use crate::read_view::FileReadView;

#[derive(Debug)]
struct RetiredInput {
    index: usize,
    name: String,
    physical: EncryptedFileBinding,
    retired_generation: u64,
    lease: Option<ReaderLease>,
}

#[derive(Debug)]
pub(super) struct RetirementBatch {
    entries: Vec<RetiredInput>,
    next: Option<Box<Self>>,
    _memory: MemoryReservation,
}

#[derive(Debug, Default)]
pub(super) struct RetirementLedger {
    head: Option<Box<RetirementBatch>>,
    pending: usize,
}

impl RetirementLedger {
    fn iter(&self) -> impl Iterator<Item = &RetiredInput> {
        std::iter::successors(self.head.as_deref(), |node| node.next.as_deref())
            .flat_map(|node| node.entries.iter())
    }

    fn acknowledge(&mut self, mut removed: impl FnMut(usize) -> bool) {
        let mut index = 0;
        let mut link = &mut self.head;
        while let Some(mut batch) = link.take() {
            batch.entries.retain(|_| {
                let remove = removed(index);
                index += 1;
                !remove
            });
            if batch.entries.is_empty() {
                *link = batch.next.take();
            } else {
                *link = Some(batch);
                link = &mut link.as_mut().expect("installed retirement batch").next;
            }
        }
        self.pending = self.iter().count();
    }
    pub(super) fn pending(&self) -> usize {
        self.pending
    }

    pub(super) fn install(&mut self, batch: Option<Box<RetirementBatch>>) -> Result<usize> {
        if let Some(mut batch) = batch {
            self.pending = self
                .pending
                .checked_add(batch.entries.len())
                .ok_or_else(limit)?;
            // The node and every retained allocation were paid before I/O.
            batch.next = self.head.take();
            self.head = Some(batch);
        }
        Ok(self.pending)
    }
}

impl Drop for RetirementLedger {
    fn drop(&mut self) {
        while let Some(mut batch) = self.head.take() {
            self.head = batch.next.take();
        }
    }
}

/// Linear ticket over the exact original view and original metadata account.
#[derive(Debug)]
pub(crate) struct RetirementAdmission {
    origin: Arc<PhysicalMetrics>,
    account: SharedMemoryBudget,
    parent: Option<[u8; 32]>,
    view: Option<Arc<FileReadView>>,
    batch: Option<Box<RetirementBatch>>,
    next_bound: usize,
    _work: Option<MemoryReservation>,
    catalog: crate::encrypted_manifest::retired::RetirementCatalog,
}

pub(super) struct RetirementContext<'a> {
    pub(super) config: &'a crate::LocalStorageConfig,
    pub(super) memory: &'a SharedMemoryBudget,
    pub(super) physical_metrics: &'a Arc<PhysicalMetrics>,
    pub(super) parent: Option<[u8; 32]>,
    pub(super) view: &'a Arc<FileReadView>,
    pub(super) pending: usize,
}

fn logical_at(manifest: &EncryptedManifest, index: usize) -> Result<&crate::manifest::FileBinding> {
    if index < manifest.logical.bases.len() {
        Ok(&manifest.logical.bases[index].file)
    } else {
        manifest
            .logical
            .runs
            .get(index - manifest.logical.bases.len())
            .map(|run| &run.file)
            .ok_or_else(corrupt)
    }
}

fn preserved_prefix(old: &crate::manifest::Manifest, next: &EncryptedManifest) -> bool {
    next.logical.bases.starts_with(&old.bases) && next.logical.runs.starts_with(&old.runs)
}

fn lookup_bytes(bound: usize) -> Result<usize> {
    bound
        .checked_mul(128)
        .and_then(|n| n.checked_add(4096))
        .ok_or_else(limit)
}

fn record_bytes(
    previous: &EncryptedManifest,
    mut indices: impl Iterator<Item = usize>,
) -> Result<usize> {
    let outer = size_of::<SegmentReader>()
        .max(size_of::<ImmutableRun>())
        .checked_add(
            size_of::<[usize; 8]>() + align_of::<SegmentReader>().max(align_of::<ImmutableRun>()),
        )
        .ok_or_else(limit)?;
    indices.try_fold(
        size_of::<RetirementBatch>() + size_of::<[usize; 8]>(),
        |total, index| {
            let logical = logical_at(previous, index)?;
            let physical = previous.physical.get(index).ok_or_else(corrupt)?;
            [
                size_of::<RetiredInput>(),
                outer,
                logical.name.len(),
                physical.file_id.len(),
                physical.key_id.len(),
                16 * size_of::<usize>(),
            ]
            .into_iter()
            .try_fold(total, |n, bytes| n.checked_add(bytes).ok_or_else(limit))
        },
    )
}

fn stale() -> StableError {
    StableError::new(
        "STORAGE_RETIREMENT_STALE",
        "retirement lost its original owner, account, parent, view or exact removed inputs",
    )
}
