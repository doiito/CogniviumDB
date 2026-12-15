use super::*;

pub(super) fn invalid() -> ClientError {
    ClientError::Protocol("invalid retention catch-up response contract".into())
}

pub(super) fn observation(value: &RetentionCatchUpResponse) -> Result<(), ClientError> {
    if value.generation == 0
        || !matches!(
            value.state,
            RetentionLifecycleState::Ready
                | RetentionLifecycleState::Active
                | RetentionLifecycleState::Retired
        )
        || !value.full_artifact
        || value.checked_artifacts == 0
        || value.device_write_bytes != 0
        || value.observed_head.checked_sub(value.base_seq) != Some(value.examined_commits)
        || value.applied_commits > value.examined_commits
        || value
            .examined_commits
            .checked_add(value.applied_mutations)
            .is_none_or(|minimum| minimum > value.examined_candidates)
    {
        return Err(invalid());
    }
    Ok(())
}
