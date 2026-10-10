//! Bind policy/head/principal without introducing a second cursor signer.
use super::*;
use cognivium_retention_control_api::RetentionReclamationContinuation;

pub(super) fn decode(text: Option<&str>) -> Result<Option<RetentionReclamationContinuation>> {
    text.map(|text| {
        serde_json::from_str(text)
            .map_err(|_| Error::InvalidInput("retention plan continuation JSON is invalid".into()))
    })
    .transpose()
}
pub(super) fn scope_digest(
    scope: &RetentionManageScope,
    request: &RetentionReclamationPlanRequest,
    head: u64,
) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium-retention-reclamation-plan-v1\0");
    hash.update(&scope.digest);
    hash.update(&[match request.operation {
        RetentionTerminalKind::ReclaimRetired => 1,
        RetentionTerminalKind::DiscardFailed => 2,
    }]);
    hash.update(&request.minimum_retired_commits.to_be_bytes());
    hash.update(&head.to_be_bytes());
    *hash.finalize().as_bytes()
}
pub(super) fn conflict() -> Error {
    Error::CodedConflict {
        code: "RETENTION_CATALOG_CURSOR".into(),
        message: "retention reclamation plan catalog changed".into(),
    }
}
