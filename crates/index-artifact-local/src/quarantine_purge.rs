//! Single-tree deletion under the original store pool and one sweep work account.
use std::time::Duration;

use crate::{LocalArtifactStore, MAX_ARTIFACT_FILES, error};
use cognivium_common::{Deadline, ResourceBudget, Result};

pub(crate) fn budget(store: &LocalArtifactStore, limit: u32) -> Result<ResourceBudget> {
    let candidates = (MAX_ARTIFACT_FILES + 2)
        .checked_mul(8)
        .and_then(|value| value.checked_add(24))
        .and_then(|value| value.checked_mul(limit as usize))
        // Legacy scan count was u32: next/metadata plus finite control headroom.
        .and_then(|value| value.checked_add((u32::MAX as usize + 1) * 3 + 24))
        .ok_or_else(|| error("ARTIFACT_LIMIT", "tree sweep work bound overflows"))?;
    let deadline =
        store
            .device_io
            .write_operation_deadline(Deadline::after(Duration::from_millis(
                store.device_io.config().default_wait_millis,
            )))?;
    Ok(ResourceBudget::new(candidates, 0, deadline))
}

pub(crate) fn map_error(mut error: cognivium_common::StableError) -> cognivium_common::StableError {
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
