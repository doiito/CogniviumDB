use std::fs;

use cognivium_common::{ResourceBudget, Result};

use super::{Identity, Node, Phase, TreeCleanup, invalid, normal_last};
use crate::directory_io::{GovernedDirectory, MAX_DIRECTORY_PATH_BYTES};
use crate::stream_io::metadata_operation_until;
use crate::{DeviceIoGovernor, IoContext};

impl TreeCleanup {
    pub(super) fn plan_step(
        &mut self,
        governor: &DeviceIoGovernor,
        context: IoContext,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        if self.phase == Phase::Start {
            budget.consume_candidates(1)?;
            let metadata = metadata_operation_until(governor, context, budget.deadline(), || {
                match fs::symlink_metadata(&self.root) {
                    Ok(value) => Ok(Some(value)),
                    Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(value) => Err(value),
                }
            })?;
            let Some(metadata) = metadata else {
                self.phase = Phase::ParentSync;
                return Ok(());
            };
            if !metadata.is_dir() || metadata.file_type().is_symlink() {
                return Err(invalid("tree cleanup root is not a real directory"));
            }
            self.nodes.push(Node {
                path: self.root.clone(),
                identity: Identity::capture(&metadata)?,
                is_directory: true,
                bytes: 0,
                synced: false,
                removed: false,
            });
            self.phase = Phase::Planning;
            return Ok(());
        }
        if let Some(batch) = self.pending.as_ref() {
            let entry = &batch.entries()[0];
            if self.nodes.len() > self.maximum_entries {
                return Err(invalid("tree contains too many members"));
            }
            let directory = &self.nodes[self.scan_index].path;
            let bytes = directory.as_os_str().as_encoded_bytes().len()
                + 1
                + entry.name().as_encoded_bytes().len();
            if bytes > MAX_DIRECTORY_PATH_BYTES || !normal_last(entry.name().as_ref()) {
                return Err(invalid("tree member path exceeds its admitted limit"));
            }
            self._memory.grow(
                bytes
                    .checked_mul(2)
                    .and_then(|v| v.checked_add(128))
                    .ok_or_else(|| invalid("tree member path charge overflows"))?,
            )?;
            let path = directory.join(entry.name());
            budget.consume_candidates(1)?;
            let metadata = metadata_operation_until(governor, context, budget.deadline(), || {
                fs::symlink_metadata(&path)
            })?;
            let identity = Identity::capture(&metadata)?;
            if entry.file_type().is_dir() != metadata.is_dir()
                || entry.file_type().is_file() != metadata.is_file()
            {
                return Err(invalid("tree member changed during enumeration"));
            }
            let bytes = if metadata.is_file() {
                metadata.len()
            } else {
                0
            };
            self.total_bytes = self
                .total_bytes
                .checked_add(bytes)
                .ok_or_else(|| invalid("tree byte inventory overflows"))?;
            if self.scan_index == 0 && self.marker.as_deref() == Some(entry.name()) {
                if !metadata.is_file() {
                    return Err(invalid("root marker is not a regular file"));
                }
                self.marker_index = Some(self.nodes.len());
            }
            self.nodes.push(Node {
                path,
                identity,
                is_directory: metadata.is_dir(),
                bytes,
                synced: false,
                removed: false,
            });
            self.report.validated_entries += 1;
            self.pending = None;
            return Ok(());
        }
        if self.scan_index == self.nodes.len() {
            budget.consume_candidates(1)?;
            self.phase = Phase::Removing(self.nodes.len() - 1);
            return Ok(());
        }
        if !self.nodes[self.scan_index].is_directory {
            budget.consume_candidates(1)?;
            self.scan_index += 1;
            return Ok(());
        }
        if self.reader.is_none() {
            budget.consume_candidates(1)?;
            let node = &self.nodes[self.scan_index];
            let metadata = metadata_operation_until(governor, context, budget.deadline(), || {
                fs::symlink_metadata(&node.path)
            })?;
            if !node.identity.matches(&metadata) {
                return Err(invalid(
                    "tree directory identity changed before enumeration",
                ));
            }
            self.reader = Some(GovernedDirectory::open_for_window(
                &node.path,
                governor,
                context,
                &self.memory,
                budget.deadline(),
            )?);
            return Ok(());
        }
        let batch = self
            .reader
            .as_mut()
            .expect("reader was opened")
            .next_batch_with_budget(1, budget)?;
        if let Some(batch) = batch {
            self.pending = Some(batch);
        } else {
            self.reader = None;
            self.scan_index += 1;
        }
        Ok(())
    }
}
