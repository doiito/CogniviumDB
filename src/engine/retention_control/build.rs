//! Fixed-source, provider-neutral lifecycle orchestration; no algorithm branches.
mod admission;
mod publication;
mod receipt;
mod session;

pub use receipt::{RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt};
use session::BuildStart;
pub(super) use session::run_engine;

use cognivium_common::Deadline;
use cognivium_retention_control_api::RetentionBuildRequest;

use super::{Database, RetentionManageScope};

impl Database {
    /// One explicit attempt. Register separately; this never activates or
    /// automatically fails a generation. Retry the same key after uncertainty.
    pub fn build_retention_generation(
        &self,
        tenant: &str,
        generation: u64,
        key: &str,
        request: &RetentionBuildRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
        match self
            .begin_retention_build(tenant, generation, key, *request, scope, caller_deadline)
            .map_err(RetentionBuildFailure::unstarted)?
        {
            BuildStart::Replay(receipt) => Ok(receipt),
            BuildStart::Pending(mut session) => {
                let result = session
                    .prepare()
                    .and_then(|()| session.publish())
                    .and_then(|()| session.commit_ready());
                let progress = session.progress();
                match result {
                    Ok(logical) => Ok(RetentionBuildReceipt::new(logical, progress)),
                    Err(error) => Err(session.failure(error)),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
