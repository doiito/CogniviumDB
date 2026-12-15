//! Private, prepaid operational handles; no filesystem reopen or new accounts.
use std::mem::size_of;
use std::ops::Deref;

use cognivium_common::{ResourceBudget, Result};
use cognivium_resource_governor::directory_io::MAX_DIRECTORY_PATH_BYTES;

use super::SweepOwner;
use crate::{LocalArtifactStore, error, quarantine_purge::map_error};

#[derive(Debug)]
pub(super) enum StoreOwner<'a> {
    Borrowed(&'a LocalArtifactStore),
    Owned(Box<LocalArtifactStore>),
}

impl Deref for StoreOwner<'_> {
    type Target = LocalArtifactStore;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(store) => store,
            Self::Owned(store) => store,
        }
    }
}

impl SweepOwner<'static> {
    pub(crate) fn begin_owned(
        store: &LocalArtifactStore,
        cutoff: u64,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let mut owner = SweepOwner::begin(store, cutoff, limit, budget)?;
        let charge = size_of::<LocalArtifactStore>()
            .checked_add(MAX_DIRECTORY_PATH_BYTES + 512)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "owned sweep charge overflows"))?;
        // Grow the original reservation before cloning a path or allocating a
        // store. Failure drops the already-reserved borrowed owner atomically.
        owner.memory.grow(charge).map_err(map_error)?;
        let handle = LocalArtifactStore {
            root: store.root.clone(),
            max_file_bytes: store.max_file_bytes,
            max_generation_bytes: store.max_generation_bytes,
            capacity_emergency_reserve_bytes: store.capacity_emergency_reserve_bytes,
            device_io: store.device_io.clone(),
            capacity_counters: store.capacity_counters.clone(),
            range_read_metrics: store.range_read_metrics.clone(),
            load_memory: store.load_memory.clone(),
            fallback_io_context: store.fallback_io_context,
            read_only: store.read_only,
            #[cfg(any(test, feature = "fault-injection"))]
            publication_faults: store.publication_faults.clone(),
            #[cfg(any(test, feature = "fault-injection"))]
            reclamation_faults: store.reclamation_faults.clone(),
            #[cfg(test)]
            cleanup_fault: store.cleanup_fault.clone(),
            #[cfg(test)]
            tree_cleanup_fault: store.tree_cleanup_fault.clone(),
        };
        Ok(Self {
            store: StoreOwner::Owned(Box::new(handle)),
            governor: owner.governor,
            context: owner.context,
            root: owner.root,
            identity: owner.identity,
            reader: owner.reader,
            pending: owner.pending,
            pending_index: owner.pending_index,
            heap: owner.heap,
            selected: owner.selected,
            active: owner.active,
            cutoff: owner.cutoff,
            limit: owner.limit,
            phase: owner.phase,
            mode: owner.mode,
            root_eof: owner.root_eof,
            deferred_busy: owner.deferred_busy,
            fenced: owner.fenced,
            report: owner.report,
            memory: owner.memory,
        })
    }

    pub(crate) fn begin_background(
        store: &LocalArtifactStore,
        cutoff: u64,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let mut owner = Self::begin_owned(store, cutoff, limit, budget)?;
        owner.mode = super::Mode::Background;
        Ok(owner)
    }
}
