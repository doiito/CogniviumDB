use cognivium_common::{Result as CommonResult, StableError};
use cognivium_deletion_api::{
    DeletionArtifactIdentity, DeletionRecord, DeletionTargetDigestBuilder, DeletionTargetKind,
    DeletionTargetRef, initial_retention_record,
};

use crate::model::{ArtifactRetentionIdentity, Claim, ResourceObject};

#[derive(Debug)]
pub(in crate::engine) struct InitialRetentionBuilder {
    tenant: String,
    source_commit_seq: u64,
    candidate: ArtifactRetentionIdentity,
    targets: DeletionTargetDigestBuilder,
}

impl InitialRetentionBuilder {
    pub(in crate::engine) fn new(
        tenant: &str,
        source_commit_seq: u64,
        candidate: &ArtifactRetentionIdentity,
        artifact: &ResourceObject,
    ) -> CommonResult<Self> {
        if artifact.tenant_id != tenant
            || artifact.id != candidate.artifact_id
            || artifact.version != candidate.artifact_version
            || artifact.system_from != candidate.artifact_system_from
            || artifact.deleted
            || artifact.system_to.is_some()
        {
            return Err(invalid("deletion Artifact predecessor identity is invalid"));
        }
        let mut targets = DeletionTargetDigestBuilder::new(tenant)?;
        targets.push(target(DeletionTargetKind::Artifact, artifact))?;
        Ok(Self {
            tenant: tenant.to_owned(),
            source_commit_seq,
            candidate: candidate.clone(),
            targets,
        })
    }

    pub(in crate::engine) fn push_chunk(&mut self, chunk: &ResourceObject) -> CommonResult<()> {
        self.targets.push(target(DeletionTargetKind::Chunk, chunk))
    }

    pub(in crate::engine) fn push_claim(&mut self, claim: &Claim) -> CommonResult<()> {
        if claim.tenant_id != self.tenant || claim.system_from == 0 || claim.system_to.is_some() {
            return Err(invalid("deletion Claim predecessor identity is invalid"));
        }
        self.targets.push(DeletionTargetRef {
            kind: DeletionTargetKind::Claim,
            tenant_id: &claim.tenant_id,
            id: &claim.id,
            version: claim.system_from,
            system_from: claim.system_from,
        })
    }

    pub(in crate::engine) fn finish(self) -> CommonResult<DeletionRecord> {
        initial_retention_record(
            &self.tenant,
            self.source_commit_seq,
            DeletionArtifactIdentity {
                artifact_id: self.candidate.artifact_id,
                artifact_version: self.candidate.artifact_version,
                artifact_system_from: self.candidate.artifact_system_from,
                retention_until: self.candidate.retention_until,
                retention_class: self.candidate.retention_class,
            },
            self.targets.finish()?,
        )
    }
}

fn target(kind: DeletionTargetKind, object: &ResourceObject) -> DeletionTargetRef<'_> {
    DeletionTargetRef {
        kind,
        tenant_id: &object.tenant_id,
        id: &object.id,
        version: object.version,
        system_from: object.system_from,
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("DELETION_RETENTION_INVALID", message)
}
