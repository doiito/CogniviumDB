//! Shared validation for one durable Deletion Ledger successor.

use cognivium_deletion_api::{DeletionRecord, validate_successor};

use crate::engine::persistence::{corrupt_message, integration_corruption};
use crate::model::DeletionRevisionApplication;
use crate::{Error, Result};

pub(in crate::engine) fn validate_shape(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRevisionApplication,
) -> Result<()> {
    application
        .record
        .validate()
        .map_err(integration_corruption)?;
    if application.record.intent.tenant_id != tenant
        || application.record.revision_commit_seq != commit_seq
        || application.expected_revision == 0
        || application.expected_revision_commit_seq == 0
        || application.expected_revision_commit_seq >= commit_seq
        || application.record.revision
            != application
                .expected_revision
                .checked_add(1)
                .ok_or_else(|| corrupt_message("deletion expected revision exhausted"))?
    {
        return Err(corrupt_message(
            "deletion revision application identity or sequence is invalid",
        ));
    }
    Ok(())
}

pub(in crate::engine) fn validate_transition(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRevisionApplication,
    previous: &DeletionRecord,
) -> Result<()> {
    validate_shape(tenant, commit_seq, application)?;
    if previous.revision != application.expected_revision
        || previous.revision_commit_seq != application.expected_revision_commit_seq
    {
        return Err(Error::Conflict(
            "deletion revision optimistic predecessor changed".into(),
        ));
    }
    validate_successor(previous, &application.record).map_err(integration_corruption)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;
    use cognivium_deletion_api::{
        DeletionArtifactIdentity, DeletionDomain, DeletionProof, DeletionProofKind,
        DeletionTargetKind, DeletionTargetRef, acknowledge_domain, initial_retention_record,
        summarize_targets,
    };

    use super::*;

    fn records() -> (DeletionRecord, DeletionRecord) {
        let previous = initial_retention_record(
            "tenant-a",
            7,
            DeletionArtifactIdentity {
                artifact_id: "artifact-a".into(),
                artifact_version: 1,
                artifact_system_from: 2,
                retention_until: 10,
                retention_class: "standard".into(),
            },
            summarize_targets(
                "tenant-a",
                [DeletionTargetRef {
                    kind: DeletionTargetKind::Artifact,
                    tenant_id: "tenant-a",
                    id: "artifact-a",
                    version: 1,
                    system_from: 2,
                }],
            )
            .unwrap(),
        )
        .unwrap();
        let next = acknowledge_domain(
            &previous,
            9,
            DeletionDomain::Cache,
            DeletionProof {
                kind: DeletionProofKind::CacheEpoch,
                through_commit_seq: 8,
                provider: "test.cache.v1".into(),
                digest: Digest::blake3(b"proof"),
            },
        )
        .unwrap();
        (previous, next)
    }

    #[test]
    fn shape_and_predecessor_are_both_required() {
        let (previous, next) = records();
        let application = DeletionRevisionApplication {
            expected_revision: 1,
            expected_revision_commit_seq: 7,
            record: next,
        };
        assert!(validate_shape("tenant-a", 9, &application).is_ok());
        assert!(validate_transition("tenant-a", 9, &application, &previous).is_ok());

        let mut forged = application.clone();
        forged.expected_revision_commit_seq = 8;
        assert!(matches!(
            validate_transition("tenant-a", 9, &forged, &previous),
            Err(Error::Conflict(_))
        ));
        let mut forged = application;
        forged.record.revision = 3;
        assert!(validate_shape("tenant-a", 9, &forged).is_err());
    }
}
