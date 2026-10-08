//! Single-tree deletion under the original store pool and one sweep work account.
use std::path::Path;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_resource_governor::{DeviceIoGovernor, tree_cleanup::TreeCleanup};

use crate::{LocalArtifactStore, MANIFEST_FILE, MAX_ARTIFACT_FILES, error};

pub(crate) fn budget(store: &LocalArtifactStore, limit: u32) -> Result<ResourceBudget> {
    let candidates = (MAX_ARTIFACT_FILES + 2)
        .checked_mul(8)
        .and_then(|value| value.checked_add(24))
        .and_then(|value| value.checked_mul(limit as usize))
        .ok_or_else(|| error("ARTIFACT_LIMIT", "tree sweep work bound overflows"))?;
    let deadline =
        store
            .device_io
            .write_operation_deadline(Deadline::after(Duration::from_millis(
                store.device_io.config().default_wait_millis,
            )))?;
    Ok(ResourceBudget::new(candidates, 0, deadline))
}

pub(crate) fn remove(
    store: &LocalArtifactStore,
    path: &Path,
    governor: &DeviceIoGovernor,
    budget: &mut ResourceBudget,
) -> Result<u64> {
    budget.check_deadline()?;
    let mut cleanup = TreeCleanup::new(
        path,
        MAX_ARTIFACT_FILES + 1,
        Some(MANIFEST_FILE.as_ref()),
        store.load_memory.budget(),
    )
    .map_err(map_error)?;
    let report = cleanup
        .advance(governor, store.io_context(), budget, |_event| {
            #[cfg(test)]
            store
                .tree_cleanup_fault
                .hit(_event)
                .map_err(crate::io_error)?;
            Ok(())
        })
        .map_err(map_error)?;
    if !report.complete {
        return Err(error(
            "BUDGET_EXCEEDED",
            "quarantine tree cleanup left unfinished work",
        ));
    }
    Ok(report.removed_bytes)
}

fn map_error(mut error: cognivium_common::StableError) -> cognivium_common::StableError {
    match error.code.as_str() {
        "IO_ERROR" => error.code = "ARTIFACT_IO".into(),
        "TREE_CLEANUP_INVALID" | "TREE_CLEANUP_FENCED" => error.code = "ARTIFACT_CORRUPT".into(),
        "MEMORY_BUDGET_EXCEEDED" => error.code = "ARTIFACT_MEMORY".into(),
        _ => {}
    }
    error
}

#[cfg(test)]
mod tests;
