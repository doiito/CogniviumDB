use super::*;

pub(in crate::engine) fn append_projection(
    state: &State,
    record: &DurableRecord,
    mutations: &mut Vec<Mutation>,
    history_complete: bool,
) -> Result<()> {
    let seq = record.commit_seq();
    match record {
        DurableRecord::Knowledge(record) => {
            let observation = &record.observation;
            if observation.commit_seq != seq || observation.tenant_id.is_empty() {
                return Err(corrupt_message(
                    "observation projection identity/sequence mismatch",
                ));
            }
            let has_promoted_objects = record.evidence.is_some() && record.claim.is_some();
            if matches!(observation.status, ObservationStatus::Committed) != has_promoted_objects
                || record.evidence.is_some() != record.claim.is_some()
            {
                return Err(corrupt_message(
                    "observation projection status/object set mismatch",
                ));
            }
            if let Some(previous) = state.knowledge.observations.get(&observation.id) {
                if previous.tenant_id != observation.tenant_id
                    || previous.commit_seq >= seq
                    || previous.status != ObservationStatus::ReviewRequired
                    || observation.status != ObservationStatus::Committed
                {
                    return Err(corrupt_message(
                        "observation projection predecessor mismatch",
                    ));
                }
                mutations.push(closure_mutation(previous, seq)?);
            }
            mutations.push(object_mutation(observation)?);
            if let Some(evidence) = &record.evidence {
                if evidence.commit_seq != seq
                    || evidence.tenant_id != observation.tenant_id
                    || evidence.artifact_uri != observation.input.evidence.artifact_uri
                    || evidence.content_hash != observation.input.evidence.content_hash
                    || evidence.locator != observation.input.evidence.locator
                {
                    return Err(corrupt_message(
                        "evidence projection identity/sequence mismatch",
                    ));
                }
                mutations.push(object_mutation(evidence)?);
            }
            if let Some(claim) = &record.claim {
                if claim.system_from != seq
                    || claim.system_to.is_some()
                    || claim.tenant_id != observation.tenant_id
                    || claim.observation_id != observation.id
                    || record.evidence.as_ref().is_none_or(|evidence| {
                        claim.evidence_ids.len() != 1 || claim.evidence_ids[0] != evidence.id
                    })
                {
                    return Err(corrupt_message("claim projection sequence mismatch"));
                }
                mutations.push(object_mutation(claim)?);
            }
        }
        DurableRecord::Management(record) => {
            if let ManagementOperation::ClaimTransition {
                claim_id,
                expected_system_from,
                new_status,
                superseded_by,
                ..
            } = &record.operation
            {
                let current = state
                    .knowledge
                    .claims
                    .get(claim_id)
                    .filter(|claim| {
                        claim.tenant_id == record.tenant_id
                            && claim.system_from == *expected_system_from
                            && claim.system_to.is_none()
                    })
                    .ok_or_else(|| corrupt_message("claim projection predecessor mismatch"))?;
                mutations.push(closure_mutation(current, seq)?);
                let mut next = current.clone();
                next.status = *new_status;
                next.system_from = seq;
                next.superseded_by.clone_from(superseded_by);
                mutations.push(object_mutation(&next)?);
            }
        }
        DurableRecord::Integration(record) => {
            if let IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object } = &record.operation
            {
                if object.system_from != seq
                    || object.system_to.is_some()
                    || object.tenant_id != record.tenant_id
                {
                    return Err(corrupt_message(
                        "resource projection identity/sequence mismatch",
                    ));
                }
                if let Some(previous) = state.resource.resources.get(&object.id) {
                    if previous.tenant_id != object.tenant_id {
                        return Err(corrupt_message(
                            "resource projection predecessor tenant mismatch",
                        ));
                    }
                    mutations.push(closure_mutation(previous, seq)?);
                }
                mutations.push(object_mutation(object)?);
            }
        }
    }
    // Recovery may flush a new tail while a legacy prefix still lacks logical
    // objects. Only the final atomic migration may certify that entire prefix.
    if history_complete {
        mutations.push(coverage_mutation(seq)?);
    }
    Ok(())
}
