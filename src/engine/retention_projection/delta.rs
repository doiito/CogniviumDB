use std::collections::{BTreeMap, BTreeSet};

use cognivium_retention_api::delta::{RetentionDeltaBatch, RetentionDeltaMutation};
use cognivium_retention_api::{RetentionRecord, RetentionTable};
use cognivium_types::CommitSeq;

use super::source::{project_claim, project_evidence, project_resource};
use crate::engine::authority::{AuthorityReadSnapshot, EvidencePointRead};
use crate::engine::claim_batch_transition;
use crate::engine::contradiction;
use crate::engine::persistence::corrupt_message;
use crate::model::{
    Claim, DurableRecord, IntegrationOperation, ManagementOperation, ResourceObject,
    TransactionRecord,
};
use crate::{Error, Result};

type CanonicalKey = (RetentionTable, Vec<u8>);

mod after;
mod points;
pub(in crate::engine) use after::{AfterProjectionProof, project_expected_with_after_proof};
pub(in crate::engine) use points::ProjectionRead;

/// Old/new authority projections and canonical-key maps are caller-owned.
/// Canonical preparation and persistent provider nodes are charged separately.
pub(in crate::engine) fn projection_scratch_bytes(
    maximum_mutations: usize,
) -> cognivium_common::Result<usize> {
    cognivium_retention_api::delta::retention_delta_preparation_bytes(maximum_mutations)?
        .checked_mul(2)
        .ok_or_else(|| {
            cognivium_common::StableError::new(
                "RETENTION_DELTA_LIMIT",
                "retention projection scratch overflows",
            )
        })
}

pub(in crate::engine) fn project_delta_batch(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    after: &dyn AuthorityReadSnapshot,
    maximum_mutations: usize,
    evidence_read: &mut EvidencePointRead<'_>,
) -> Result<RetentionDeltaBatch> {
    project_inner(
        record,
        before,
        Some(after),
        maximum_mutations,
        &mut ProjectionRead::legacy(evidence_read),
    )
}

pub(in crate::engine) fn project_expected_delta_batch(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    maximum_mutations: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<RetentionDeltaBatch> {
    project_inner(record, before, None, maximum_mutations, read)
}

pub(in crate::engine) fn project_verified_delta_batch(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    after: &dyn AuthorityReadSnapshot,
    maximum_mutations: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<RetentionDeltaBatch> {
    project_inner(record, before, Some(after), maximum_mutations, read)
}

fn project_inner(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum_mutations: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<RetentionDeltaBatch> {
    let (seq, old, new) = project_images(record, before, after, maximum_mutations, read)?;
    Ok(RetentionDeltaBatch {
        expected_previous: CommitSeq(seq - 1),
        commit_seq: CommitSeq(seq),
        mutations: diff(old, new, maximum_mutations)?,
    })
}

fn project_images(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum_mutations: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<(u64, Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let seq = record.commit_seq();
    if seq == 0 || maximum_mutations == 0 {
        return Err(corrupt_message(
            "retention delta projection sequence or mutation bound is invalid",
        ));
    }
    let (old, new) = match record {
        DurableRecord::Knowledge(record) => (
            Vec::new(),
            knowledge_image(record, after, maximum_mutations, read)?,
        ),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ApplyContradiction {
                relation,
                claim_transitions,
                ..
            } => {
                claim_batch_transition::validate_durable_envelope(record)?;
                contradiction::validate_durable_envelope(record)?;
                contradiction_claim_transition_records(
                    seq,
                    &record.tenant_id,
                    relation,
                    claim_transitions,
                    before,
                    after,
                    maximum_mutations,
                    read,
                )?
            }
            ManagementOperation::ClaimTransition {
                claim_id,
                new_status,
                ..
            } => claim_transition_records(
                seq,
                &record.tenant_id,
                std::slice::from_ref(claim_id),
                *new_status,
                before,
                after,
                maximum_mutations,
                read,
            )?,
            ManagementOperation::ClaimBatchTransition {
                transitions,
                new_status,
                reason,
            } => {
                claim_batch_transition::validate_durable_envelope(record)?;
                claim_batch_transition::validate_durable_shape(transitions, *new_status, reason)?;
                let claim_ids = transitions
                    .iter()
                    .map(|transition| transition.claim_id.clone())
                    .collect::<Vec<_>>();
                claim_transition_records(
                    seq,
                    &record.tenant_id,
                    &claim_ids,
                    *new_status,
                    before,
                    after,
                    maximum_mutations,
                    read,
                )?
            }
            _ => (Vec::new(), Vec::new()),
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::CreateLabeledResource { object, .. }
            | IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object }
            | IntegrationOperation::WriteAuthorizedResource { object, .. } => {
                resource_images(seq, object, before, after, read)?
            }
            IntegrationOperation::IngestObservationBatch { publication } => {
                let mut old = Vec::new();
                let mut new = Vec::new();
                for child in &publication.observations {
                    append_bounded(
                        &mut new,
                        knowledge_image(child, after, maximum_mutations, read)?,
                        maximum_mutations,
                    )?;
                }
                for object in publication.writes() {
                    let (before_rows, after_rows) =
                        resource_images(seq, object, before, after, read)?;
                    append_bounded(&mut old, before_rows, maximum_mutations)?;
                    append_bounded(&mut new, after_rows, maximum_mutations)?;
                }
                (old, new)
            }
            IntegrationOperation::ApplyArtifactRetention { application } => {
                retention_application_records(
                    seq,
                    application,
                    before,
                    after,
                    maximum_mutations,
                    read,
                )?
            }
            _ => (Vec::new(), Vec::new()),
        },
    };
    Ok((seq, old, new))
}

#[allow(clippy::too_many_arguments)]
fn contradiction_claim_transition_records(
    seq: u64,
    tenant: &str,
    relation: &crate::model::ContradictionRelation,
    transitions: &[crate::model::ContradictionClaimTransition],
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    crate::engine::contradiction::validation::validate_claim_transitions(transitions, relation)?;
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for transition in transitions {
        let previous = read.claim(before, tenant, &transition.claim_id, seq - 1, maximum)?;
        let mut expected = previous.clone();
        transition_claim_projection(&mut expected, seq, transition.new_status);
        append_bounded(&mut old, previous, maximum)?;
        append_bounded(&mut new, expected, maximum)?;
        if let Some(after) = after {
            append_bounded(
                &mut actual,
                read.claim(after, tenant, &transition.claim_id, seq, maximum)?,
                maximum,
            )?;
        }
    }
    if after.is_some() {
        require_same_projection(&new, &actual, "contradiction Claim transitions")?;
    }
    Ok((old, new))
}

#[allow(clippy::too_many_arguments)]
fn claim_transition_records(
    seq: u64,
    tenant: &str,
    claim_ids: &[String],
    new_status: crate::model::ClaimStatus,
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for claim_id in claim_ids {
        let previous = read.claim(before, tenant, claim_id, seq - 1, maximum)?;
        let mut next = previous.clone();
        transition_claim_projection(&mut next, seq, new_status);
        append_bounded(&mut old, previous, maximum)?;
        append_bounded(&mut new, next, maximum)?;
        if let Some(after) = after {
            append_bounded(
                &mut actual,
                read.claim(after, tenant, claim_id, seq, maximum)?,
                maximum,
            )?;
        }
    }
    if after.is_some() {
        require_same_projection(&new, &actual, "claim transition")?;
    }
    Ok((old, new))
}

fn retention_application_records(
    seq: u64,
    application: &crate::model::ArtifactRetentionApplication,
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for expected in std::iter::once(&application.artifact).chain(&application.chunks) {
        let previous = read
            .resource(before, &expected.tenant_id, &expected.id, seq - 1)?
            .ok_or(Error::NotFound)?;
        append_bounded(&mut old, previous, maximum)?;
        append_bounded(&mut new, resource_records(seq, expected)?, maximum)?;
        if let Some(after) = after {
            let actual_records = read
                .resource(after, &expected.tenant_id, &expected.id, seq)?
                .ok_or(Error::NotFound)?;
            append_bounded(&mut actual, actual_records, maximum)?;
        }
    }
    for dependency in &application.claims {
        let previous = read.claim(
            before,
            &dependency.claim.tenant_id,
            &dependency.claim.id,
            seq - 1,
            maximum,
        )?;
        append_bounded(&mut old, previous, maximum)?;
        append_bounded(
            &mut new,
            claim_records(seq, &dependency.claim, maximum)?,
            maximum,
        )?;
        if let Some(after) = after {
            append_bounded(
                &mut actual,
                read.claim(
                    after,
                    &dependency.claim.tenant_id,
                    &dependency.claim.id,
                    seq,
                    maximum,
                )?,
                maximum,
            )?;
        }
    }
    if after.is_some() {
        require_same_projection(&new, &actual, "Artifact retention")?;
    }
    Ok((old, new))
}

fn transition_claim_projection(
    records: &mut [RetentionRecord],
    seq: u64,
    status: crate::model::ClaimStatus,
) {
    for record in records {
        if let RetentionRecord::Claim { value, .. } = record {
            value.claim_system_from = seq;
            value.eligible_for_expiry = matches!(
                status,
                crate::model::ClaimStatus::Verified | crate::model::ClaimStatus::Contested
            );
        }
    }
}

fn append_bounded(
    target: &mut Vec<RetentionRecord>,
    source: Vec<RetentionRecord>,
    maximum: usize,
) -> Result<()> {
    if target.len().saturating_add(source.len()) > maximum {
        return Err(Error::Backpressure {
            code: "RETENTION_CATCH_UP_LIMIT".into(),
            message: "retention transaction projection exceeds the per-commit hard limit".into(),
        });
    }
    target.extend(source);
    Ok(())
}

fn resource_records(snapshot: u64, object: &ResourceObject) -> Result<Vec<RetentionRecord>> {
    let mut output = Vec::new();
    for table in [RetentionTable::Schedule, RetentionTable::Chunk] {
        if let Some(record) = project_resource(table, snapshot, object).map_err(projection_error)? {
            output.push(record);
        }
    }
    Ok(output)
}

fn claim_records(snapshot: u64, claim: &Claim, maximum: usize) -> Result<Vec<RetentionRecord>> {
    let mut output = Vec::new();
    append_claim_records(snapshot, claim, maximum, &mut output)?;
    Ok(output)
}

fn append_claim_records(
    snapshot: u64,
    claim: &Claim,
    maximum: usize,
    output: &mut Vec<RetentionRecord>,
) -> Result<()> {
    let result = project_claim(snapshot, claim, &mut |record| {
        if output.len() >= maximum {
            return Err(cognivium_common::StableError::new(
                "RETENTION_CATCH_UP_LIMIT",
                "claim retention expansion exceeds the per-commit hard limit",
            ));
        }
        output.push(record);
        Ok(true)
    });
    result.map(|_| ()).map_err(projection_error)
}

fn optional_resource(
    authority: &dyn AuthorityReadSnapshot,
    tenant: &str,
    id: &str,
) -> Result<Option<ResourceObject>> {
    match authority.resource_version(tenant, id) {
        Ok(value) => Ok(Some(value)),
        Err(Error::NotFound) => Ok(None),
        Err(error) => Err(error),
    }
}

fn diff(
    old: Vec<RetentionRecord>,
    new: Vec<RetentionRecord>,
    maximum: usize,
) -> Result<Vec<RetentionDeltaMutation>> {
    let old = canonical_map(old)?;
    let new = canonical_map(new)?;
    let keys = old
        .keys()
        .chain(new.keys())
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut mutations = Vec::new();
    mutations
        .try_reserve_exact(keys.len().min(maximum))
        .map_err(|_| Error::Backpressure {
            code: "RETENTION_CATCH_UP_MEMORY".into(),
            message: "retention delta mutation allocation failed".into(),
        })?;
    for key in keys {
        let mutation = match (old.get(&key), new.get(&key)) {
            (Some(left), Some(right)) if left == right => None,
            (Some(_), Some(right)) | (None, Some(right)) => {
                Some(RetentionDeltaMutation::Put(right.clone()))
            }
            (Some(left), None) => Some(RetentionDeltaMutation::Delete(left.key().clone())),
            (None, None) => unreachable!("key came from one projection map"),
        };
        if let Some(mutation) = mutation {
            if mutations.len() >= maximum {
                return Err(Error::Backpressure {
                    code: "RETENTION_CATCH_UP_LIMIT".into(),
                    message: "retention delta exceeds the per-commit mutation hard limit".into(),
                });
            }
            mutations.push(mutation);
        }
    }
    Ok(mutations)
}

fn canonical_map(records: Vec<RetentionRecord>) -> Result<BTreeMap<CanonicalKey, RetentionRecord>> {
    let mut output = BTreeMap::new();
    for record in records {
        record.encode_value().map_err(projection_error)?;
        let key = (
            record.table(),
            record.encode_key().map_err(projection_error)?,
        );
        if output.insert(key, record).is_some() {
            return Err(corrupt_message(
                "retention projection contains a duplicate canonical key",
            ));
        }
    }
    Ok(output)
}

fn require_same_projection(
    expected: &[RetentionRecord],
    actual: &[RetentionRecord],
    domain: &'static str,
) -> Result<()> {
    if canonical_map(expected.to_vec())? != canonical_map(actual.to_vec())? {
        return Err(corrupt_message(format!(
            "retention {domain} projection disagrees with post-commit authority"
        )));
    }
    Ok(())
}

fn projection_error(error: cognivium_common::StableError) -> Error {
    corrupt_message(format!("{}: {}", error.code, error.message))
}

fn knowledge_image(
    record: &TransactionRecord,
    after: Option<&dyn AuthorityReadSnapshot>,
    maximum_mutations: usize,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<Vec<RetentionRecord>> {
    let seq = record.commit_seq;

    let mut expected = Vec::new();
    if let Some(evidence) = &record.evidence
        && let Some(projected) = project_evidence(seq, evidence).map_err(projection_error)?
    {
        expected.push(projected);
    }
    if let Some(claim) = &record.claim {
        append_claim_records(seq, claim, maximum_mutations, &mut expected)?;
    }
    let mut actual = Vec::new();
    if let Some(after) = after {
        if let Some(evidence) = &record.evidence {
            read.point
                .require(after, &evidence.tenant_id, &evidence.id, &mut |persisted| {
                    if let Some(projected) =
                        project_evidence(seq, persisted).map_err(projection_error)?
                    {
                        actual.push(projected);
                    }
                    Ok(true)
                })?;
        }
        if let Some(claim) = &record.claim {
            append_bounded(
                &mut actual,
                read.claim(after, &claim.tenant_id, &claim.id, seq, maximum_mutations)?,
                maximum_mutations,
            )?;
        }
        require_same_projection(&expected, &actual, "knowledge")?;
    }
    Ok(expected)
}
fn resource_images(
    seq: u64,
    object: &ResourceObject,
    before: &dyn AuthorityReadSnapshot,
    after: Option<&dyn AuthorityReadSnapshot>,
    read: &mut ProjectionRead<'_, '_>,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let old = read
        .resource(before, &object.tenant_id, &object.id, seq - 1)?
        .unwrap_or_default();
    let new = resource_records(seq, object)?;
    if let Some(after) = after {
        let actual = read
            .resource(after, &object.tenant_id, &object.id, seq)?
            .ok_or(Error::NotFound)?;
        require_same_projection(&new, &actual, "resource")?;
    }
    Ok((old, new))
}
