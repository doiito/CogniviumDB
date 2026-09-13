use std::cmp::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_retention_api::{
    ArtifactRetentionCursor, RetentionDependency, RetentionDependencyLimits,
    RetentionDependencySummary, validate_dependency_stream,
};
use cognivium_types::ResourceId;

use super::config::{contract, limit};

pub(super) fn validate_due_request(
    cutoff: i64,
    after: Option<&ArtifactRetentionCursor>,
    requested: usize,
    maximum: usize,
) -> Result<()> {
    if cutoff <= 0 || requested == 0 || requested > maximum {
        return Err(limit("paged retention due request exceeds its hard limit"));
    }
    if let Some(cursor) = after
        && (cursor.retention_until <= 0 || ResourceId::parse(cursor.artifact_id.clone()).is_err())
    {
        return Err(contract("paged retention due cursor is invalid"));
    }
    Ok(())
}

pub(super) fn push_dependency(
    output: &mut Vec<RetentionDependency>,
    maximum: usize,
    dependency: RetentionDependency,
) -> Result<()> {
    if output.len().cmp(&maximum) != Ordering::Less {
        return Err(StableError::new(
            "RETENTION_DEPENDENCY_LIMIT",
            "artifact dependencies exceed the bounded request limit",
        ));
    }
    output.push(dependency);
    Ok(())
}

pub(super) fn finish_dependencies(
    limits: RetentionDependencyLimits,
    mut output: Vec<RetentionDependency>,
) -> Result<(Vec<RetentionDependency>, RetentionDependencySummary)> {
    output.sort();
    let summary = validate_dependency_stream(limits, &output)?;
    Ok((output, summary))
}

pub(super) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_CORRUPT", message)
}
