//! Durable, CAS-guarded retry overlay for pending deletion obligations.

use cognivium_common::Digest;
use cognivium_deletion_api::{
    DeletionDomain, DeletionObligationState, DeletionRecord, validate_deletion_id,
};
use cognivium_storage_api::{Mutation, MutationOperation, SnapshotRow};
#[cfg(test)]
use cognivium_types::CommitSeq;
use cognivium_types::{ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use super::schedule;
use crate::engine::persistence::{corrupt_message, integration_corruption};
use crate::model::DeletionRetryApplication;
use crate::{Error, Result};

pub(in crate::engine) const TYPE_URL: &str = "cognivium.deletion.retry.v1";
const KEY_PREFIX: &str = "system:deletion-retry:1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::engine) struct DeletionRetryState {
    pub format_version: u16,
    pub tenant_id: String,
    pub deletion_id: String,
    pub domain: DeletionDomain,
    pub source_commit_seq: u64,
    pub target_digest: Digest,
    pub attempt: u32,
    pub next_at_millis: i64,
    pub error_code: String,
    pub error_digest: Digest,
    pub retry_commit_seq: u64,
}

impl DeletionRetryState {
    fn validate(&self) -> Result<()> {
        TenantId::parse(&self.tenant_id).map_err(integration_corruption)?;
        validate_deletion_id(&self.deletion_id).map_err(integration_corruption)?;
        if self.format_version != 1
            || !self.domain.is_physical()
            || self.source_commit_seq == 0
            || self.attempt == 0
            || self.next_at_millis <= 0
            || self.retry_commit_seq == 0
            || !valid_error_code(&self.error_code)
            || !valid_digest(&self.target_digest)
            || !valid_digest(&self.error_digest)
        {
            return Err(corrupt_message("deletion retry state is invalid"));
        }
        Ok(())
    }

    pub(super) fn key(&self) -> Result<ResourceId> {
        key(&self.tenant_id, &self.deletion_id, self.domain)
    }
}

pub(in crate::engine) fn key(
    tenant: &str,
    deletion_id: &str,
    domain: DeletionDomain,
) -> Result<ResourceId> {
    TenantId::parse(tenant).map_err(integration_corruption)?;
    validate_deletion_id(deletion_id).map_err(integration_corruption)?;
    if !domain.is_physical() {
        return Err(Error::InvalidInput(
            "deletion retry requires a physical domain".into(),
        ));
    }
    let tenant_digest =
        schedule::contextual_digest(b"cognivium.deletion.retry.tenant.v1\0", tenant);
    let deletion_digest =
        schedule::contextual_digest(b"cognivium.deletion.retry.id.v1\0", deletion_id);
    ResourceId::parse(format!(
        "{KEY_PREFIX}:{:02x}:{tenant_digest}:{deletion_digest}",
        schedule::domain_code(domain)
    ))
    .map_err(integration_corruption)
}

pub(in crate::engine) fn decode(
    row: &SnapshotRow,
    tenant: &str,
    deletion_id: &str,
    domain: DeletionDomain,
) -> Result<DeletionRetryState> {
    let state: DeletionRetryState = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("deletion retry JSON is invalid: {error}")))?;
    state.validate()?;
    if row.type_url != TYPE_URL
        || row.schema_version != 1
        || row.resource_id != key(tenant, deletion_id, domain)?
        || state.key()? != row.resource_id
        || state.tenant_id != tenant
        || state.deletion_id != deletion_id
        || state.domain != domain
        || row.commit_seq.0 != state.retry_commit_seq
    {
        return Err(corrupt_message(
            "deletion retry physical and logical identity disagree",
        ));
    }
    Ok(state)
}

pub(in crate::engine) fn validate_shape(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRetryApplication,
) -> Result<()> {
    let state = state_from_application(tenant, commit_seq, application)?;
    state.validate()?;
    match (
        application.expected_retry_attempt,
        application.expected_retry_commit_seq,
    ) {
        (None, None) if application.attempt == 1 => Ok(()),
        (Some(previous), Some(previous_commit))
            if previous > 0
                && previous_commit > 0
                && previous.checked_add(1) == Some(application.attempt) =>
        {
            Ok(())
        }
        _ => Err(corrupt_message(
            "deletion retry predecessor or attempt is invalid",
        )),
    }
}

pub(in crate::engine) fn validate_transition(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRetryApplication,
    record: &DeletionRecord,
    previous: Option<&DeletionRetryState>,
) -> Result<()> {
    validate_shape(tenant, commit_seq, application)?;
    record.validate().map_err(integration_corruption)?;
    let obligation = record
        .obligations
        .iter()
        .find(|obligation| obligation.domain == application.domain)
        .ok_or_else(|| corrupt_message("deletion retry domain is absent from ledger"))?;
    if record.intent.tenant_id != tenant
        || record.deletion_id != application.deletion_id
        || record.intent.source_commit_seq != application.source_commit_seq
        || record.intent.targets.digest != application.target_digest
        || record.revision != application.expected_deletion_revision
        || record.revision_commit_seq != application.expected_deletion_revision_commit_seq
        || record.hold.is_some()
        || obligation.state != DeletionObligationState::Pending
        || obligation.proof.is_some()
    {
        return Err(Error::Conflict(
            "deletion retry ledger predecessor changed".into(),
        ));
    }
    match (
        previous,
        application.expected_retry_attempt,
        application.expected_retry_commit_seq,
    ) {
        (None, None, None) => Ok(()),
        (Some(previous), Some(expected_attempt), Some(expected_commit))
            if previous.tenant_id == tenant
                && previous.deletion_id == application.deletion_id
                && previous.domain == application.domain
                && previous.source_commit_seq == application.source_commit_seq
                && previous.target_digest == application.target_digest
                && previous.attempt == expected_attempt
                && previous.retry_commit_seq == expected_commit =>
        {
            Ok(())
        }
        _ => Err(Error::Conflict(
            "deletion retry optimistic predecessor changed".into(),
        )),
    }
}

pub(in crate::engine) fn mutation(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRetryApplication,
) -> Result<Mutation> {
    validate_shape(tenant, commit_seq, application)?;
    let state = state_from_application(tenant, commit_seq, application)?;
    Ok(Mutation {
        resource_id: state.key()?,
        type_url: TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&state)?,
    })
}

pub(super) fn delete_mutation(record: &DeletionRecord, domain: DeletionDomain) -> Result<Mutation> {
    Ok(Mutation {
        resource_id: key(&record.intent.tenant_id, &record.deletion_id, domain)?,
        type_url: TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Delete,
        payload: Vec::new(),
    })
}

fn state_from_application(
    tenant: &str,
    commit_seq: u64,
    application: &DeletionRetryApplication,
) -> Result<DeletionRetryState> {
    Ok(DeletionRetryState {
        format_version: 1,
        tenant_id: tenant.to_owned(),
        deletion_id: application.deletion_id.clone(),
        domain: application.domain,
        source_commit_seq: application.source_commit_seq,
        target_digest: application.target_digest.clone(),
        attempt: application.attempt,
        next_at_millis: application.next_at_millis,
        error_code: application.error_code.clone(),
        error_digest: application.error_digest.clone(),
        retry_commit_seq: commit_seq,
    })
}

fn valid_error_code(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
}

fn valid_digest(value: &Digest) -> bool {
    value.algorithm == "blake3"
        && value.value.len() == 64
        && value
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use cognivium_deletion_api::{
        DeletionArtifactIdentity, DeletionTargetKind, DeletionTargetRef, initial_retention_record,
        summarize_targets,
    };

    use super::*;

    fn record() -> DeletionRecord {
        initial_retention_record(
            "tenant-a",
            7,
            DeletionArtifactIdentity {
                artifact_id: "artifact-a".into(),
                artifact_version: 1,
                artifact_system_from: 2,
                retention_until: 10,
                retention_class: "short".into(),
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
        .unwrap()
    }

    fn application(record: &DeletionRecord) -> DeletionRetryApplication {
        DeletionRetryApplication {
            deletion_id: record.deletion_id.clone(),
            domain: DeletionDomain::Cache,
            source_commit_seq: record.intent.source_commit_seq,
            target_digest: record.intent.targets.digest.clone(),
            expected_deletion_revision: record.revision,
            expected_deletion_revision_commit_seq: record.revision_commit_seq,
            expected_retry_attempt: None,
            expected_retry_commit_seq: None,
            attempt: 1,
            next_at_millis: 100,
            error_code: "provider_unavailable".into(),
            error_digest: Digest::blake3(b"unavailable"),
        }
    }

    #[test]
    fn retry_round_trip_binds_row_commit_and_identity() {
        let record = record();
        let application = application(&record);
        validate_transition("tenant-a", 8, &application, &record, None).unwrap();
        let mutation = mutation("tenant-a", 8, &application).unwrap();
        let row = SnapshotRow {
            resource_id: mutation.resource_id,
            commit_seq: CommitSeq(8),
            type_url: mutation.type_url,
            schema_version: mutation.schema_version,
            payload: mutation.payload,
        };
        let decoded = decode(&row, "tenant-a", &record.deletion_id, DeletionDomain::Cache).unwrap();
        assert_eq!(decoded.attempt, 1);
        assert_eq!(decoded.retry_commit_seq, 8);
    }

    #[test]
    fn retry_cas_rejects_missing_or_changed_predecessor() {
        let record = record();
        let first = application(&record);
        let mutation = mutation("tenant-a", 8, &first).unwrap();
        let row = SnapshotRow {
            resource_id: mutation.resource_id,
            commit_seq: CommitSeq(8),
            type_url: mutation.type_url,
            schema_version: mutation.schema_version,
            payload: mutation.payload,
        };
        let previous =
            decode(&row, "tenant-a", &record.deletion_id, DeletionDomain::Cache).unwrap();
        assert!(validate_transition("tenant-a", 9, &first, &record, Some(&previous)).is_err());
        let mut second = first;
        second.expected_retry_attempt = Some(1);
        second.expected_retry_commit_seq = Some(8);
        second.attempt = 2;
        assert!(validate_transition("tenant-a", 9, &second, &record, Some(&previous)).is_ok());
        second.expected_retry_attempt = Some(u32::MAX);
        second.attempt = u32::MAX;
        assert!(validate_shape("tenant-a", 9, &second).is_err());
    }

    #[test]
    fn retry_row_commit_key_digest_and_error_shape_fail_closed() {
        let record = record();
        let application = application(&record);
        let mutation = mutation("tenant-a", 8, &application).unwrap();
        let mut row = SnapshotRow {
            resource_id: mutation.resource_id,
            commit_seq: CommitSeq(9),
            type_url: mutation.type_url,
            schema_version: mutation.schema_version,
            payload: mutation.payload,
        };
        assert!(decode(&row, "tenant-a", &record.deletion_id, DeletionDomain::Cache).is_err());
        row.commit_seq = CommitSeq(8);
        let mut state: DeletionRetryState = serde_json::from_slice(&row.payload).unwrap();
        state.target_digest = Digest::blake3(b"forged");
        state.error_code = "NOT_LOW_CARDINALITY".into();
        row.payload = serde_json::to_vec(&state).unwrap();
        assert!(decode(&row, "tenant-a", &record.deletion_id, DeletionDomain::Cache).is_err());
    }
}
