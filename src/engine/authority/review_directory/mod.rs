//! WAL-derived locator projection and proof of a complete directory prefix.
use super::*;
use cognivium_common::MemoryReservation;
use cognivium_policy::ObjectKind;

mod backfill;
pub(in crate::engine) use backfill::{
    ReviewDirectoryEventShape, backfill_encrypted_review_directory, backfill_review_directory,
    review_directory_needs_backfill,
};
mod coverage;
pub(in crate::engine) use coverage::VerifiedReviewDirectoryPrefix;
mod format;
mod projection;
pub(in crate::engine) use projection::WriteProjection;
#[cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "ADR-0711 S4b port precedes the S4c Witness adapter"
    )
)]
pub(in crate::engine::authority) mod stream;
pub(in crate::engine) use stream::{
    ReviewDirectoryCursor, ReviewDirectoryPage, ReviewDirectoryRequest,
};

fn bindings(tenant: &str, id: &str) -> Result<format::Bindings> {
    if tenant.is_empty() || id.is_empty() {
        return Err(corrupt_message(
            "review locator requires tenant and identity",
        ));
    }
    Ok(format::Bindings {
        tenant: tenant_digest(tenant),
        identity: identity::key_digest(tenant, ObjectKind::Observation, id)?,
    })
}
fn tenant_digest(tenant: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.observation.review-directory.tenant.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    *hash.finalize().as_bytes()
}
fn status(status: ObservationStatus) -> format::Status {
    match status {
        ObservationStatus::Committed => format::Status::Committed,
        ObservationStatus::ReviewRequired => format::Status::ReviewRequired,
        ObservationStatus::Rejected => format::Status::Rejected,
        ObservationStatus::Expired => format::Status::Expired,
    }
}
fn stamp(observation: &Observation) -> Result<format::Stamp> {
    if observation.commit_seq == 0 {
        return Err(corrupt_message("review locator commit must be positive"));
    }
    Ok(format::Stamp {
        bindings: bindings(&observation.tenant_id, &observation.id)?,
        status: status(observation.status),
        commit_seq: observation.commit_seq,
        created_at: observation.created_at,
    })
}
fn memory_error() -> Error {
    Error::Backpressure {
        code: "OBSERVATION_REVIEW_DIRECTORY_MEMORY".into(),
        message: "review locator projection shared memory capacity exhausted".into(),
    }
}
fn plan_error() -> Error {
    corrupt_message("review locator projection allocation plan overflows or is inconsistent")
}

#[cfg(test)]
mod tests;
