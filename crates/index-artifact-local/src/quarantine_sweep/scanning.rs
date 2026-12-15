use std::fs;

use cognivium_common::{ResourceBudget, Result};
use cognivium_resource_governor::directory_io::{GovernedDirectory, MAX_DIRECTORY_PATH_BYTES};

use super::{Mode, Phase, SweepOwner, selection};
use crate::{error, io, protected_directory::DirectoryIdentity, quarantine};

impl SweepOwner<'_> {
    pub(super) fn scan_step(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        if self.phase == Phase::Opening {
            budget.consume_candidates(1)?;
            self.reader = Some(GovernedDirectory::open_for_window(
                &self.root,
                &self.governor,
                self.context,
                self.store.load_memory.budget(),
                budget.deadline(),
            )?);
            self.phase = Phase::Scanning;
            return Ok(());
        }
        if let Some(batch) = &self.pending {
            let entry = &batch.entries()[self.pending_index];
            if self.root.as_os_str().len() + 1 + entry.name().len() > MAX_DIRECTORY_PATH_BYTES {
                return Err(error(
                    "ARTIFACT_LIMIT",
                    "sweep member path exceeds its limit",
                ));
            }
            budget.consume_candidates(1)?;
            let path = self.root.join(entry.name());
            let metadata = io::metadata_with_deadline(
                &self.governor,
                self.context,
                Some(budget.deadline()),
                || fs::symlink_metadata(&path),
            )?;
            if metadata.file_type().is_symlink()
                || !metadata.is_dir()
                || !entry.file_type().is_dir()
            {
                return Err(error(
                    "ARTIFACT_CORRUPT",
                    "quarantine contains an unsafe entry",
                ));
            }
            let identity = DirectoryIdentity::from_opened(&metadata).ok_or_else(|| {
                error(
                    "ARTIFACT_CORRUPT",
                    "sweep candidate identity is unsupported",
                )
            })?;
            self.report.scanned = self
                .report
                .scanned
                .checked_add(1)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "quarantine entry count overflows"))?;
            if let Some(age) =
                quarantine::transition_millis(entry.name()).filter(|age| *age <= self.cutoff)
            {
                selection::consider(&mut self.heap, self.limit, age, entry.name(), identity);
            }
            self.pending_index += 1;
            if self.pending_index == batch.entries().len() {
                self.pending = None;
                self.pending_index = 0;
            }
            if self.mode == Mode::Background && self.heap.len() == self.limit {
                self.phase = Phase::Sorting;
            }
            return Ok(());
        }
        let batch = self
            .reader
            .as_mut()
            .expect("opened reader")
            .next_batch_with_budget(64, budget)?;
        if let Some(batch) = batch {
            self.pending = Some(batch);
        } else {
            self.reader = None;
            self.root_eof = true;
            self.phase = Phase::Sorting;
        }
        Ok(())
    }
}
