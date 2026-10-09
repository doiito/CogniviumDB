//! Charged root traversal; namespace locks are held for one window only.
use std::collections::BinaryHeap;
use std::mem::size_of;
use std::path::PathBuf;
use std::time::SystemTime;

use cognivium_common::{MemoryReservation, ResourceBudget, Result};
use cognivium_index_api::{ArtifactQuarantineSweep, ArtifactSweepProgress, ArtifactSweepReport};
use cognivium_resource_governor::directory_io::{
    DirectoryBatch, GovernedDirectory, MAX_DIRECTORY_NAME_BYTES, MAX_DIRECTORY_PATH_BYTES,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, tree_cleanup::TreeCleanup};

use crate::protected_directory::DirectoryIdentity;
use crate::quarantine_namespace::QuarantineNamespace;
use crate::{
    LocalArtifactStore, MAX_SWEEP_ENTRIES, error, io, quarantine_purge, system_time_millis,
};

#[cfg(test)]
mod background_tests;
mod deletion;
mod owned;
#[cfg(test)]
mod owned_tests;
#[cfg(test)]
mod protection_tests;
mod scanning;
mod selection;
#[cfg(test)]
mod tests;
use owned::StoreOwner;
use selection::Candidate;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Opening,
    Scanning,
    Sorting,
    Deleting,
    Complete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Oldest,
    Background,
}

#[derive(Debug)]
struct Active {
    candidate: Candidate,
    path: PathBuf,
    cleanup: TreeCleanup,
    // Background mutation keeps its original paid inode pin until the durable
    // receipt; strict oldest mode still releases every generation per window.
    protection: Option<std::sync::Arc<crate::generation_lock::GenerationProtection>>,
}

#[derive(Debug)]
pub(crate) struct SweepOwner<'a> {
    store: StoreOwner<'a>,
    governor: DeviceIoGovernor,
    context: IoContext,
    root: PathBuf,
    identity: Option<DirectoryIdentity>,
    reader: Option<GovernedDirectory>,
    pending: Option<DirectoryBatch>,
    pending_index: usize,
    heap: BinaryHeap<Candidate>,
    selected: Vec<Candidate>,
    active: Option<Active>,
    cutoff: u64,
    limit: usize,
    phase: Phase,
    mode: Mode,
    root_eof: bool,
    deferred_busy: u32,
    fenced: bool,
    report: ArtifactSweepReport,
    // Every allocation, path, cursor and retained plan drops before this fee.
    memory: MemoryReservation,
}

impl<'a> SweepOwner<'a> {
    pub(crate) fn begin(
        store: &'a LocalArtifactStore,
        cutoff: u64,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        store.require_writable()?;
        if limit == 0 || limit > MAX_SWEEP_ENTRIES {
            return Err(error(
                "INVALID_SWEEP_LIMIT",
                "sweep limit is outside 1..=4096",
            ));
        }
        if cutoff > system_time_millis(SystemTime::now())? {
            return Err(error("INVALID_SWEEP_TIME", "sweep cutoff is in the future"));
        }
        preflight(budget)?;
        let path_bytes = store.root.as_os_str().len();
        if path_bytes + "/quarantine".len() > MAX_DIRECTORY_PATH_BYTES {
            return Err(error("ARTIFACT_LIMIT", "sweep root path exceeds its limit"));
        }
        let slots = (limit as usize + 1)
            .checked_mul(size_of::<Candidate>() + 2 * MAX_DIRECTORY_NAME_BYTES + 128)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "sweep candidate charge overflows"))?;
        let charge = QuarantineNamespace::charge(store)?
            .checked_add(slots)
            .and_then(|value| {
                value.checked_add(size_of::<Self>() + 4 * MAX_DIRECTORY_PATH_BYTES + 4096)
            })
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "sweep owner charge overflows"))?;
        let governor = store.device_io.capture_write_operation()?;
        let memory = store.load_memory.reserve_reconcile(charge)?.into_memory();
        let mut heap = BinaryHeap::new();
        heap.try_reserve_exact(limit as usize)
            .map_err(|_| error("ARTIFACT_MEMORY", "sweep candidate allocation failed"))?;
        Ok(Self {
            store: StoreOwner::Borrowed(store),
            governor,
            context: store.io_context(),
            root: store.root.join("quarantine"),
            identity: None,
            reader: None,
            pending: None,
            pending_index: 0,
            heap,
            selected: Vec::new(),
            active: None,
            cutoff,
            limit: limit as usize,
            phase: Phase::Opening,
            mode: Mode::Oldest,
            root_eof: false,
            deferred_busy: 0,
            fenced: false,
            report: ArtifactSweepReport {
                scanned: 0,
                purged: 0,
                purged_bytes: 0,
            },
            memory,
        })
    }
}

impl ArtifactQuarantineSweep for SweepOwner<'_> {
    fn reserved_memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    fn progress(&self) -> ArtifactSweepProgress {
        ArtifactSweepProgress {
            scan_complete: self.root_eof,
            complete: self.phase == Phase::Complete,
            deferred_busy: self.deferred_busy,
            report: self.report,
        }
    }
    fn advance(&mut self, budget: &mut ResourceBudget) -> Result<ArtifactSweepProgress> {
        preflight(budget)?;
        let deadline = self.governor.write_operation_deadline(budget.deadline())?;
        if self.fenced {
            return Err(error("ARTIFACT_SWEEP_FENCED", "root traversal is fenced"));
        }
        if self.phase == Phase::Complete {
            return Ok(self.progress());
        }
        let namespace = QuarantineNamespace::acquire(
            &self.store,
            io::OperationIo {
                governor: &self.governor,
                context: self.context,
                deadline: Some(deadline),
            },
            self.memory.bytes(),
        )?;
        let identity = namespace.quarantine_identity();
        if self.identity.is_some_and(|previous| previous != identity) {
            self.fenced = true;
            return Err(error(
                "ARTIFACT_NAMESPACE_CHANGED",
                "sweep root identity changed",
            ));
        }
        self.identity = Some(identity);
        while budget.remaining_candidates() != 0 && self.phase != Phase::Complete {
            match self.phase {
                Phase::Opening | Phase::Scanning => {
                    if let Err(error) = self.scan_step(budget) {
                        self.fenced = true;
                        return Err(error);
                    }
                }
                Phase::Sorting => {
                    budget.consume_candidates(1)?;
                    self.selected = std::mem::take(&mut self.heap).into_sorted_vec();
                    self.selected.reverse();
                    self.phase = Phase::Deleting;
                }
                Phase::Deleting => self.delete_step(&namespace, budget)?,
                Phase::Complete => unreachable!(),
            }
        }
        budget.check_deadline()?;
        Ok(self.progress())
    }
}

fn preflight(budget: &ResourceBudget) -> Result<()> {
    budget.check_deadline()?;
    if budget.remaining_candidates() == 0 {
        return Err(error("BUDGET_EXCEEDED", "sweep requires a work allowance"));
    }
    Ok(())
}

pub(crate) fn legacy(
    store: &LocalArtifactStore,
    cutoff: u64,
    limit: u32,
) -> Result<ArtifactSweepReport> {
    store.require_writable()?;
    let mut budget = quarantine_purge::budget(store, limit)?;
    let mut owner = SweepOwner::begin(store, cutoff, limit, &mut budget)?;
    let progress = owner.advance(&mut budget)?;
    if !progress.complete {
        return Err(error(
            "BUDGET_EXCEEDED",
            "sweep left unfinished root or tree work",
        ));
    }
    Ok(progress.report)
}
