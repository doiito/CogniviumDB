//! Explicit bounded advisory planning and atomic terminal commands.
use crate::endpoint::BodyPolicy;
use crate::{ClientError, Endpoint, HttpMethod};
pub use cognivium_retention_control_api::{
    RetentionDiscardFailedRequest, RetentionReclaimRequest, RetentionReclamationContinuation,
    RetentionReclamationDisposition, RetentionReclamationPlanRequest,
    RetentionReclamationPlanResponse, RetentionReclamationPlanRow, RetentionTerminalHttpResponse,
    RetentionTerminalKind, RetentionTerminalProgress, RetentionTerminalResponse,
};

mod plan;
mod terminal;
pub use plan::encode_retention_reclamation_continuation;

impl Endpoint {
    pub fn plan_retention_reclamation() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/retention/reclamation-plan".into(),
            false,
            BodyPolicy::Required,
        )
    }
    pub fn reclaim_retention_generations() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/retention/reclaim".into(),
            true,
            BodyPolicy::Required,
        )
    }
    pub fn discard_failed_retention_generations() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/retention/discard-failed".into(),
            true,
            BodyPolicy::Required,
        )
    }
}

fn invalid() -> ClientError {
    ClientError::request("invalid retention reclamation request or continuation")
}
fn protocol() -> ClientError {
    ClientError::Protocol("invalid retention reclamation response contract".into())
}
