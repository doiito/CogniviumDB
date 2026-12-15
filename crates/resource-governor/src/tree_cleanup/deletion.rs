use std::fs;
use std::path::Path;

use cognivium_common::{Deadline, Result};

use super::{Identity, Phase, TreeCleanup, TreeCleanupEvent as Event, invalid, io_error};
use crate::stream_io::{metadata_operation_until, metadata_result_operation_until};
use crate::{DeviceIoGovernor, IoContext};

impl TreeCleanup {
    pub(super) fn delete_step(
        &mut self,
        governor: &DeviceIoGovernor,
        context: IoContext,
        deadline: Deadline,
        event: &mut impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        match self.phase {
            Phase::Removing(0) => self.phase = Phase::RootSync,
            Phase::Removing(index) => {
                if self.marker_index == Some(index) || self.nodes[index].removed {
                    self.phase = Phase::Removing(index - 1);
                    return Ok(());
                }
                let node = &mut self.nodes[index];
                let metadata = metadata_operation_until(governor, context, deadline, || {
                    match fs::symlink_metadata(&node.path) {
                        Ok(value) => Ok(Some(value)),
                        Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
                        Err(value) => Err(value),
                    }
                })?;
                let Some(metadata) = metadata else {
                    node.removed = true;
                    self.phase = Phase::Removing(index - 1);
                    return Ok(());
                };
                if !node.identity.matches(&metadata) {
                    return Err(invalid(
                        "tree member identity or length changed before removal",
                    ));
                }
                if node.is_directory && !node.synced {
                    sync_directory(&node.path, Some(node.identity), governor, context, deadline)?;
                    node.synced = true;
                    return Ok(());
                }
                event(if node.is_directory {
                    Event::BeforeChildDirectoryRemove
                } else {
                    Event::BeforeMemberRemove
                })?;
                metadata_result_operation_until(governor, context, deadline, || {
                    if node.is_directory {
                        fs::remove_dir(&node.path)
                    } else {
                        fs::remove_file(&node.path)
                    }
                    .map_err(io_error)?;
                    // Record the syscall fact before callbacks/late admission verdicts.
                    node.removed = true;
                    self.report.removed_members += 1;
                    self.report.removed_bytes += node.bytes; // bounded by validated checked total
                    Ok(())
                })?;
                event(if node.is_directory {
                    Event::ChildDirectoryRemoved
                } else {
                    Event::MemberRemoved
                })?;
                self.phase = Phase::Removing(index - 1);
            }
            Phase::RootSync => {
                sync_directory(
                    &self.root,
                    Some(self.nodes[0].identity),
                    governor,
                    context,
                    deadline,
                )?;
                self.phase = Phase::MarkerRemove;
                event(Event::RootMembersSynced)?;
            }
            Phase::MarkerRemove => {
                if let Some(index) = self.marker_index {
                    let node = &mut self.nodes[index];
                    if !node.removed {
                        let metadata =
                            metadata_operation_until(governor, context, deadline, || {
                                fs::symlink_metadata(&node.path)
                            })?;
                        if !node.identity.matches(&metadata) {
                            return Err(invalid("root marker identity or length changed"));
                        }
                        event(Event::BeforeMarkerRemove)?;
                        metadata_result_operation_until(governor, context, deadline, || {
                            fs::remove_file(&node.path).map_err(io_error)?;
                            node.removed = true;
                            self.report.removed_members += 1;
                            self.report.removed_bytes += node.bytes;
                            self.phase = Phase::RootFinalSync;
                            Ok(())
                        })?;
                        event(Event::MarkerRemoved)?;
                    }
                }
                self.phase = Phase::RootFinalSync;
            }
            Phase::RootFinalSync => {
                sync_directory(
                    &self.root,
                    Some(self.nodes[0].identity),
                    governor,
                    context,
                    deadline,
                )?;
                self.phase = Phase::RootRemove;
                event(Event::RootDirectorySynced)?;
            }
            Phase::RootRemove => {
                let metadata = metadata_operation_until(governor, context, deadline, || {
                    fs::symlink_metadata(&self.root)
                })?;
                if !self.nodes[0].identity.matches(&metadata) {
                    return Err(invalid("tree root identity changed before rmdir"));
                }
                event(Event::BeforeRootRemove)?;
                metadata_result_operation_until(governor, context, deadline, || {
                    fs::remove_dir(&self.root).map_err(io_error)?;
                    self.report.removed_directory = true;
                    self.nodes[0].removed = true;
                    self.phase = Phase::ParentSync;
                    Ok(())
                })?;
                event(Event::RootRemoved)?;
            }
            Phase::ParentSync => {
                sync_directory(&self.parent, None, governor, context, deadline)?;
                self.phase = Phase::Complete;
                self.report.complete = true;
                event(Event::ParentSynced)?;
            }
            _ => return Err(invalid("tree cleanup has an invalid mutation state")),
        }
        Ok(())
    }
}

fn sync_directory(
    path: &Path,
    expected: Option<Identity>,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    let file = metadata_operation_until(governor, context, deadline, || {
        super::identity::open_directory(path)
    })?;
    let metadata = metadata_operation_until(governor, context, deadline, || file.metadata())?;
    if !metadata.is_dir() || expected.is_some_and(|identity| !identity.matches(&metadata)) {
        return Err(invalid("tree sync directory identity changed"));
    }
    metadata_operation_until(governor, context, deadline, || file.sync_all())
}
