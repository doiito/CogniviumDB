//! All directory owners are acquired under the commit fence before WAL append.
//! Reuse the single-row validation and publication paths without advancing
//! the sequence between siblings. Recovery acquires its own directory owners.
use super::*;

pub(in crate::engine) type BatchAdmissions = Vec<(
    state::ObservationAdmission,
    Option<state::EvidenceAdmission>,
)>;

pub(super) fn prepare_directories(
    state: &State,
    record: &IntegrationRecord,
    deadline: Deadline,
) -> Result<BatchAdmissions> {
    validate_state(state, record, deadline)?;
    let IntegrationOperation::IngestObservationBatch { publication } = &record.operation else {
        unreachable!()
    };
    let head = state.commit_seq;
    publication
        .observations
        .iter()
        .map(|child| {
            let observation = state
                .knowledge
                .observations
                .prepare(head, child, Some(deadline))?;
            let evidence = state
                .knowledge
                .evidence
                .prepare(head, child, Some(deadline))?;
            Ok((observation, evidence))
        })
        .collect()
}

pub(in crate::engine) fn apply(
    state: &mut State,
    record: &IntegrationRecord,
    p: &ObservationBatchPublication,
    admissions: Option<BatchAdmissions>,
) -> Result<()> {
    if let Some(owners) = &admissions {
        if owners.len() != p.observations.len() {
            return Err(corrupt_message("batch admission count differs"));
        }
    } else {
        validate_state(state, record, Deadline::unbounded())?;
    }
    let mut owners = admissions.map(Vec::into_iter);
    for child in &p.observations {
        if let Some(tickets) = &mut owners {
            let (observation, evidence) = tickets
                .next()
                .ok_or_else(|| corrupt_message("missing child admission"))?;
            state.knowledge.observations.install(observation)?;
            if let Some(evidence) = evidence {
                state.knowledge.evidence.install(evidence)?;
            }
        }
        persistence::apply_knowledge_entry(state, child, None)?;
    }
    for (r, response) in p.resources.iter().zip(&p.receipt.resources) {
        if r.created {
            persistence::install_resource_version(
                state,
                &record.tenant_id,
                record.commit_seq,
                &r.object,
            )?;
        }
        if r.alias_created {
            state.resource.integration_idempotency.insert(
                (record.tenant_id.clone(), r.idempotency_key.clone()),
                response.clone(),
            );
        }
    }
    Ok(())
}

pub(in crate::engine) fn validate_predecessor(
    projection: &ObservationBatchProjection,
    previous: Option<&ResourceObject>,
) -> Result<()> {
    let valid = match (projection.created, projection.expected_version, previous) {
        (false, None, Some(old)) => old == &projection.object,
        (true, None, None) => projection.object.version == 1,
        (true, Some(version), Some(old)) => {
            !old.deleted
                && old.system_to.is_none()
                && old.tenant_id == projection.object.tenant_id
                && old.id == projection.object.id
                && matches!(old.payload, ResourcePayload::Resource { .. })
                && old.version == version
                && version.checked_add(1) == Some(projection.object.version)
        }
        _ => false,
    };
    if !valid {
        return Err(corrupt_message("batch Resource predecessor differs"));
    }
    Ok(())
}
