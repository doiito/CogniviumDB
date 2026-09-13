use super::*;

pub(in crate::engine) fn append_projection(
    record: &DurableRecord,
    authority: &dyn AuthorityReadSnapshot,
    mutations: &mut Vec<Mutation>,
    coverage_source: Option<[u8; 32]>,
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
            artifact_evidence::validate_authority(
                authority,
                observation,
                record.evidence.as_ref(),
            )?;
            match authority.observation(&observation.tenant_id, &observation.id) {
                Ok(previous) => {
                    if previous.commit_seq >= seq
                        || previous.status != ObservationStatus::ReviewRequired
                        || observation.status != ObservationStatus::Committed
                    {
                        return Err(corrupt_message(
                            "observation projection predecessor mismatch",
                        ));
                    }
                    mutations.push(closure_mutation(&previous, seq)?);
                }
                Err(Error::NotFound) => {}
                Err(error) => return Err(error),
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
                artifact_evidence::validate_transaction_binding(observation, evidence)?;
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
                let current = match authority.claim(&record.tenant_id, claim_id) {
                    Ok(current) => current,
                    Err(Error::NotFound) => {
                        return Err(corrupt_message("claim projection predecessor mismatch"));
                    }
                    Err(error) => return Err(error),
                };
                if current.system_from != *expected_system_from || current.system_to.is_some() {
                    return Err(corrupt_message("claim projection predecessor mismatch"));
                }
                claim_lifecycle::validate_transition(
                    current.status,
                    *new_status,
                    superseded_by.as_deref(),
                )
                .map_err(|violation| {
                    corrupt_message(violation.message(current.status, *new_status))
                })?;
                mutations.push(closure_mutation(&current, seq)?);
                let mut next = current;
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
                match authority.resource_version(&object.tenant_id, &object.id) {
                    Ok(previous) => mutations.push(closure_mutation(&previous, seq)?),
                    Err(Error::NotFound) => {}
                    Err(error) => return Err(error),
                }
                mutations.push(object_mutation(object)?);
            }
        }
    }
    // Recovery may flush a new tail while a legacy prefix still lacks logical
    // objects. Only the final atomic migration may certify that entire prefix.
    if let Some(source_digest) = coverage_source {
        mutations.push(coverage_v2_mutation(seq, source_digest)?);
    }
    Ok(())
}
