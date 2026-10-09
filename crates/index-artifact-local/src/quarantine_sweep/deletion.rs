use std::fs;
use std::path::Path;

use cognivium_common::{ResourceBudget, Result};
use cognivium_file_lock::FileLockMode;
use cognivium_resource_governor::tree_cleanup::TreeCleanup;

use super::{Active, Mode, Phase, SweepOwner};
use crate::{
    MANIFEST_FILE, MAX_ARTIFACT_FILES, error, generation_lock::GenerationProtection, io,
    quarantine_namespace::QuarantineNamespace, quarantine_purge::map_error,
};

impl SweepOwner<'_> {
    pub(super) fn delete_step(
        &mut self,
        namespace: &QuarantineNamespace,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let mut protected = None;
        if self.active.is_none() {
            budget.consume_candidates(1)?;
            let Some(candidate) = self.selected.last() else {
                if self.mode == Mode::Background && !self.root_eof {
                    // Reuse the emptied candidate allocation for the next
                    // bounded batch, without restarting the root cursor.
                    self.heap =
                        std::collections::BinaryHeap::from(std::mem::take(&mut self.selected));
                    self.phase = Phase::Scanning;
                } else {
                    self.phase = Phase::Complete;
                }
                return Ok(());
            };
            let path = self.root.join(&candidate.name);
            let Some(metadata) = self.named(&path, budget)? else {
                self.selected.pop();
                return Ok(());
            };
            if !candidate.identity.matches(&metadata) {
                return Err(error(
                    "ARTIFACT_GENERATION_CHANGED",
                    "sweep candidate identity changed",
                ));
            }
            if self.mode == Mode::Background {
                match self.protect(&path, budget) {
                    Ok(guard) => protected = Some(guard),
                    Err(error) if error.code == "ARTIFACT_GENERATION_BUSY" => {
                        self.defer_busy()?;
                        self.selected.pop();
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                }
            }
            let cleanup = TreeCleanup::new(
                &path,
                MAX_ARTIFACT_FILES + 1,
                Some(MANIFEST_FILE.as_ref()),
                self.store.load_memory.budget(),
            )
            .map_err(map_error)?;
            self.active = Some(Active {
                candidate: self.selected.pop().expect("candidate remained selected"),
                path,
                cleanup,
                protection: None,
            });
            if budget.remaining_candidates() == 0 {
                return Ok(());
            }
        }
        let active = self.active.as_ref().expect("active tree");
        // Fresh named identity is still governed in every window, including
        // when we retain only the old lock (not its old I/O deadline).
        let named = self.named(&active.path, budget)?;
        if named
            .as_ref()
            .is_some_and(|metadata| !active.candidate.identity.matches(metadata))
        {
            return Err(error(
                "ARTIFACT_GENERATION_CHANGED",
                "active tree identity changed",
            ));
        }
        let guard = if let Some(guard) = protected {
            Some(guard)
        } else if let Some(guard) = &active.protection {
            Some(guard.clone())
        } else if named.is_some() {
            match self.protect(&active.path, budget) {
                Ok(guard) => Some(guard),
                Err(error)
                    if self.mode == Mode::Background
                        && error.code == "ARTIFACT_GENERATION_BUSY"
                        && active.cleanup.progress().removed_members == 0
                        && !active.cleanup.progress().removed_directory =>
                {
                    self.defer_busy()?;
                    self.active = None;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        } else {
            // A retained RootRemoved/ParentSync owner must finish its barrier,
            // not reacquire a vanished root or invent a new deletion receipt.
            None
        };
        if guard
            .as_ref()
            .is_some_and(|guard| guard.directory_identity() != active.candidate.identity)
        {
            return Err(error(
                "ARTIFACT_GENERATION_CHANGED",
                "protected candidate identity changed",
            ));
        }
        namespace.revalidate()?;
        let active = self.active.as_mut().expect("retained active tree");
        if self.mode == Mode::Background {
            // Store before the first possible unlink/hook: errors and unwinds
            // must not allow readers into an already partially removed tree.
            active.protection = guard;
        }
        let result = active
            .cleanup
            .advance(&self.governor, self.context, budget, |_event| {
                #[cfg(test)]
                self.store
                    .tree_cleanup_fault
                    .hit(_event)
                    .map_err(crate::io_error)?;
                Ok(())
            });
        let progress = active.cleanup.progress();
        if self.mode == Mode::Background
            && progress.removed_members == 0
            && !progress.removed_directory
        {
            active.protection = None;
        }
        let report = result.map_err(map_error)?;
        if report.complete {
            namespace.sync_quarantine(&self.store)?;
            budget.check_deadline()?;
            let purged = self
                .report
                .purged
                .checked_add(u32::from(report.removed_directory))
                .ok_or_else(|| error("ARTIFACT_LIMIT", "purged count overflows"))?;
            let bytes = self
                .report
                .purged_bytes
                .checked_add(report.removed_bytes)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "purged bytes overflow"))?;
            self.report.purged = purged;
            self.report.purged_bytes = bytes;
            self.active = None;
        }
        Ok(())
    }

    fn defer_busy(&mut self) -> Result<()> {
        self.deferred_busy = self
            .deferred_busy
            .checked_add(1)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "busy count overflows"))?;
        Ok(())
    }

    fn protect(
        &self,
        path: &Path,
        budget: &ResourceBudget,
    ) -> Result<std::sync::Arc<GenerationProtection>> {
        let memory = self.store.load_memory.reserve_generation_guard(
            GenerationProtection::charge_exclusive_path_bytes(path.as_os_str().len())?,
        )?;
        GenerationProtection::acquire_prepaid_with_io(
            path,
            FileLockMode::Exclusive,
            memory,
            io::OperationIo {
                governor: &self.governor,
                context: self.context,
                deadline: Some(budget.deadline()),
            },
        )
    }

    fn named(&self, path: &Path, budget: &ResourceBudget) -> Result<Option<fs::Metadata>> {
        io::metadata_with_deadline(
            &self.governor,
            self.context,
            Some(budget.deadline()),
            || match fs::symlink_metadata(path) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            },
        )
    }
}
