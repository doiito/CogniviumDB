use std::collections::{BTreeMap, BTreeSet};

use cognivium_retention_api::delta::{RetentionDeltaBatch, RetentionDeltaMutation};
use cognivium_retention_api::{RetentionRecord, RetentionTable};
use cognivium_types::CommitSeq;

use super::source::{project_claim, project_evidence, project_resource};
use crate::engine::authority::AuthorityReadSnapshot;
use crate::engine::claim_batch_transition;
use crate::engine::contradiction;
use crate::engine::persistence::corrupt_message;
use crate::model::{
    Claim, DurableRecord, IntegrationOperation, ManagementOperation, ResourceObject,
};
use crate::{Error, Result};

type CanonicalKey = (RetentionTable, Vec<u8>);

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
) -> Result<RetentionDeltaBatch> {
    let seq = record.commit_seq();
    if seq == 0 || maximum_mutations == 0 {
        return Err(corrupt_message(
            "retention delta projection sequence or mutation bound is invalid",
        ));
    }
    let (old, new) = match record {
        DurableRecord::Knowledge(record) => {
            let mut expected = Vec::new();
            if let Some(evidence) = &record.evidence
                && let Some(projected) =
                    project_evidence(seq, evidence).map_err(projection_error)?
            {
                expected.push(projected);
            }
            if let Some(claim) = &record.claim {
                append_claim_records(seq, claim, maximum_mutations, &mut expected)?;
            }
            let mut actual = Vec::new();
            if let Some(evidence) = &record.evidence {
                let persisted = after.evidence(&evidence.tenant_id, &evidence.id)?;
                if let Some(projected) =
                    project_evidence(seq, &persisted).map_err(projection_error)?
                {
                    actual.push(projected);
                }
            }
            if let Some(claim) = &record.claim {
                let persisted = after.claim(&claim.tenant_id, &claim.id)?;
                append_claim_records(seq, &persisted, maximum_mutations, &mut actual)?;
            }
            require_same_projection(&expected, &actual, "knowledge")?;
            (Vec::new(), expected)
        }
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
                )?
            }
            ManagementOperation::ClaimTransition {
                claim_id,
                new_status,
                superseded_by,
                ..
            } => claim_transition_records(
                seq,
                &record.tenant_id,
                std::slice::from_ref(claim_id),
                *new_status,
                superseded_by.as_deref(),
                before,
                after,
                maximum_mutations,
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
                    None,
                    before,
                    after,
                    maximum_mutations,
                )?
            }
            _ => (Vec::new(), Vec::new()),
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object } => {
                let previous = optional_resource(before, &object.tenant_id, &object.id)?;
                let old = previous
                    .as_ref()
                    .map(|value| resource_records(seq - 1, value))
                    .transpose()?
                    .unwrap_or_default();
                let new = resource_records(seq, object)?;
                let persisted = after.resource_version(&object.tenant_id, &object.id)?;
                let actual = resource_records(seq, &persisted)?;
                require_same_projection(&new, &actual, "resource")?;
                (old, new)
            }
            IntegrationOperation::ApplyArtifactRetention { application } => {
                retention_application_records(seq, application, before, after, maximum_mutations)?
            }
            _ => (Vec::new(), Vec::new()),
        },
    };
    let mutations = diff(old, new, maximum_mutations)?;
    Ok(RetentionDeltaBatch {
        expected_previous: CommitSeq(seq - 1),
        commit_seq: CommitSeq(seq),
        mutations,
    })
}

#[allow(clippy::too_many_arguments)]
fn contradiction_claim_transition_records(
    seq: u64,
    tenant: &str,
    relation: &crate::model::ContradictionRelation,
    transitions: &[crate::model::ContradictionClaimTransition],
    before: &dyn AuthorityReadSnapshot,
    after: &dyn AuthorityReadSnapshot,
    maximum: usize,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    crate::engine::contradiction::validation::validate_claim_transitions(transitions, relation)?;
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for transition in transitions {
        let previous = before.claim(tenant, &transition.claim_id)?;
        append_bounded(
            &mut old,
            claim_records(seq - 1, &previous, maximum)?,
            maximum,
        )?;
        let mut expected = previous;
        expected.status = transition.new_status;
        expected.system_from = seq;
        expected.system_to = None;
        expected.superseded_by.clone_from(&transition.superseded_by);
        append_bounded(&mut new, claim_records(seq, &expected, maximum)?, maximum)?;
        let persisted = after.claim(tenant, &transition.claim_id)?;
        append_bounded(
            &mut actual,
            claim_records(seq, &persisted, maximum)?,
            maximum,
        )?;
    }
    require_same_projection(&new, &actual, "contradiction Claim transitions")?;
    Ok((old, new))
}

#[allow(clippy::too_many_arguments)]
fn claim_transition_records(
    seq: u64,
    tenant: &str,
    claim_ids: &[String],
    new_status: crate::model::ClaimStatus,
    superseded_by: Option<&str>,
    before: &dyn AuthorityReadSnapshot,
    after: &dyn AuthorityReadSnapshot,
    maximum: usize,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for claim_id in claim_ids {
        let previous = before.claim(tenant, claim_id)?;
        append_bounded(
            &mut old,
            claim_records(seq - 1, &previous, maximum)?,
            maximum,
        )?;
        let mut next = previous;
        next.status = new_status;
        next.system_from = seq;
        next.system_to = None;
        next.superseded_by = superseded_by.map(str::to_owned);
        append_bounded(&mut new, claim_records(seq, &next, maximum)?, maximum)?;
        let persisted = after.claim(tenant, claim_id)?;
        append_bounded(
            &mut actual,
            claim_records(seq, &persisted, maximum)?,
            maximum,
        )?;
    }
    require_same_projection(&new, &actual, "claim transition")?;
    Ok((old, new))
}

fn retention_application_records(
    seq: u64,
    application: &crate::model::ArtifactRetentionApplication,
    before: &dyn AuthorityReadSnapshot,
    after: &dyn AuthorityReadSnapshot,
    maximum: usize,
) -> Result<(Vec<RetentionRecord>, Vec<RetentionRecord>)> {
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut actual = Vec::new();
    for expected in std::iter::once(&application.artifact).chain(&application.chunks) {
        let previous = before.resource_version(&expected.tenant_id, &expected.id)?;
        append_bounded(&mut old, resource_records(seq - 1, &previous)?, maximum)?;
        append_bounded(&mut new, resource_records(seq, expected)?, maximum)?;
        let persisted = after.resource_version(&expected.tenant_id, &expected.id)?;
        append_bounded(&mut actual, resource_records(seq, &persisted)?, maximum)?;
    }
    for dependency in &application.claims {
        let previous = before.claim(&dependency.claim.tenant_id, &dependency.claim.id)?;
        append_bounded(
            &mut old,
            claim_records(seq - 1, &previous, maximum)?,
            maximum,
        )?;
        append_bounded(
            &mut new,
            claim_records(seq, &dependency.claim, maximum)?,
            maximum,
        )?;
        let persisted = after.claim(&dependency.claim.tenant_id, &dependency.claim.id)?;
        append_bounded(
            &mut actual,
            claim_records(seq, &persisted, maximum)?,
            maximum,
        )?;
    }
    require_same_projection(&new, &actual, "Artifact retention")?;
    Ok((old, new))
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
