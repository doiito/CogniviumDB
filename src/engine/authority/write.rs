use super::*;

pub(in crate::engine) fn append_projection(
    record: &DurableRecord,
    authority: &dyn AuthorityReadSnapshot,
    mutations: &mut Vec<Mutation>,
    coverage_source: Option<[u8; 32]>,
    directory_coverage: Option<VerifiedReviewDirectoryPrefix>,
    label_memory: Option<&cognivium_common::SharedMemoryBudget>,
    deadline: Option<Deadline>,
) -> Result<Option<review_directory::WriteProjection>> {
    let seq = record.commit_seq();
    let mut review =
        review_directory::WriteProjection::new(record, label_memory, directory_coverage)?;
    for record in record.knowledge_entries() {
        let observation = &record.observation;
        observation_quarantine::validate_observation_shape(observation)?;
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
        artifact_evidence::validate_authority(authority, observation, record.evidence.as_ref())?;
        let previous = match authority.observation(&observation.tenant_id, &observation.id) {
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
                Some(previous)
            }
            Err(Error::NotFound) => None,
            Err(error) => return Err(error),
        };
        observation_quarantine::append_schedule_transition(
            previous.as_ref(),
            observation,
            mutations,
        )?;
        if let Some(review) = review.as_mut() {
            review.transition(previous.as_ref(), observation)?;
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
    match record {
        DurableRecord::Knowledge(_) => (),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ExpireObservation {
                observation_id,
                expected_commit_seq,
                expected_status,
                expected_expires_at,
                expected_policy_version,
            } => {
                observation_quarantine::validate_expiration_envelope(record)?;
                let previous = authority.observation(&record.tenant_id, observation_id)?;
                let next = observation_quarantine::expire_observation(
                    &previous,
                    *expected_commit_seq,
                    *expected_status,
                    *expected_expires_at,
                    *expected_policy_version,
                    seq,
                )?;
                observation_quarantine::append_schedule_transition(
                    Some(&previous),
                    &next,
                    mutations,
                )?;
                if let Some(review) = review.as_mut() {
                    review.transition(Some(&previous), &next)?;
                }
                mutations.push(closure_mutation(&previous, seq)?);
                mutations.push(object_mutation(&next)?);
            }
            ManagementOperation::ExpireObservationBatch {
                cutoff,
                transitions,
            } => {
                observation_quarantine::validate_batch_envelope(record)?;
                observation_quarantine::validate_batch_shape(*cutoff, transitions)?;
                let capacity = transitions.len().checked_mul(3).ok_or_else(|| {
                    corrupt_message("observation expiry mutation count overflows")
                })?;
                let mut prepared = Vec::new();
                prepared.try_reserve_exact(capacity).map_err(|_| {
                    corrupt_message("observation expiry projection allocation failed")
                })?;
                for transition in transitions {
                    let previous =
                        authority.observation(&record.tenant_id, &transition.observation_id)?;
                    let next = observation_quarantine::expire_observation(
                        &previous,
                        transition.expected_commit_seq,
                        transition.expected_status,
                        transition.expected_expires_at,
                        transition.expected_policy_version,
                        seq,
                    )?;
                    observation_quarantine::append_schedule_transition(
                        Some(&previous),
                        &next,
                        &mut prepared,
                    )?;
                    if let Some(review) = review.as_mut() {
                        review.transition(Some(&previous), &next)?;
                    }
                    prepared.push(closure_mutation(&previous, seq)?);
                    prepared.push(object_mutation(&next)?);
                }
                mutations.extend(prepared);
            }
            ManagementOperation::ApplyContradiction {
                expected_relation_system_from,
                relation,
                claim_transitions,
                ..
            } => {
                contradiction::validate_durable_envelope(record)?;
                let previous =
                    match authority.contradiction_relation(&record.tenant_id, &relation.id) {
                        Ok(previous) => Some(previous),
                        Err(Error::NotFound) => None,
                        Err(error) => return Err(error),
                    };
                contradiction::validate_relation_predecessor(
                    previous.as_ref(),
                    *expected_relation_system_from,
                    relation,
                )?;
                let mut prepared = Vec::new();
                prepared
                    .try_reserve_exact(7)
                    .map_err(|_| corrupt_message("contradiction projection allocation failed"))?;
                for transition in claim_transitions {
                    append_claim_transition(
                        authority,
                        &record.tenant_id,
                        &transition.claim_id,
                        transition.expected_system_from,
                        transition.new_status,
                        transition.superseded_by.as_deref(),
                        seq,
                        &mut prepared,
                    )?;
                }
                prepared.push(contradiction::format::relation_mutation(relation)?);
                prepared.extend(contradiction::format::endpoint_puts(relation)?);
                mutations.extend(prepared);
            }
            ManagementOperation::ClaimTransition {
                claim_id,
                expected_system_from,
                new_status,
                superseded_by,
                ..
            } => {
                append_claim_transition(
                    authority,
                    &record.tenant_id,
                    claim_id,
                    *expected_system_from,
                    *new_status,
                    superseded_by.as_deref(),
                    seq,
                    mutations,
                )?;
            }
            ManagementOperation::ClaimBatchTransition {
                transitions,
                new_status,
                reason,
            } => {
                claim_batch_transition::validate_durable_envelope(record)?;
                claim_batch_transition::validate_durable_shape(transitions, *new_status, reason)?;
                for transition in transitions {
                    append_claim_transition(
                        authority,
                        &record.tenant_id,
                        &transition.claim_id,
                        transition.expected_system_from,
                        *new_status,
                        None,
                        seq,
                        mutations,
                    )?;
                }
            }
            _ => {}
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::RecordQueryAudit { page } => {
                super::query_audit::append(record, page, authority, mutations)?;
            }
            IntegrationOperation::CreateLabeledResource { object, .. } => {
                if object.system_from != seq
                    || object.system_to.is_some()
                    || object.tenant_id != record.tenant_id
                {
                    return Err(corrupt_message(
                        "atomic resource projection identity/sequence mismatch",
                    ));
                }
                let memory = label_memory.ok_or_else(|| {
                    corrupt_message("atomic creation projection lacks shared memory owner")
                })?;
                object_labels::append_created_nodes(record, authority, memory, mutations)?;
                mutations.push(object_mutation(object)?);
            }
            IntegrationOperation::UpdateObjectLabels { .. } => {
                let memory = label_memory
                    .ok_or_else(|| corrupt_message("label projection lacks shared memory owner"))?;
                object_labels::append_nodes(record, authority, memory, mutations)?;
            }
            IntegrationOperation::PublishObjectPolicy { .. }
            | IntegrationOperation::PublishHookRule { .. }
            | IntegrationOperation::RotateHookTrust { .. }
            | IntegrationOperation::PublishLinkedObjectPolicy { .. }
            | IntegrationOperation::BindObjectSecurityAnchor { .. } => {
                // The durable record itself is the policy authority. Its
                // locator is replayed under the shared parent, not duplicated
                // into business-object projections or an ungoverned sidecar.
            }
            IntegrationOperation::IngestObservationBatch { publication } => {
                knowledge_batch::validate_envelope(
                    record,
                    deadline.unwrap_or_else(Deadline::unbounded),
                )?;
                for projection in &publication.resources {
                    let object = &projection.object;
                    let previous = match authority.resource_version(&object.tenant_id, &object.id) {
                        Ok(version) => Some(version),
                        Err(Error::NotFound) => None,
                        Err(error) => return Err(error),
                    };
                    knowledge_batch::validate_predecessor(projection, previous.as_ref())?;
                    if projection.created {
                        if let Some(previous) = previous {
                            mutations.push(closure_mutation(&previous, seq)?);
                        }
                        mutations.push(object_mutation(object)?);
                    }
                }
                mutations.push(knowledge_batch::receipt_mutation(publication)?);
            }
            IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object }
            | IntegrationOperation::WriteAuthorizedResource { object, .. } => {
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
            IntegrationOperation::UpsertMemory { memory } => {
                mutations.extend(memory_projection(
                    authority,
                    &record.tenant_id,
                    seq,
                    memory,
                    false,
                    false,
                )?);
            }
            IntegrationOperation::DeleteMemory { memory } => {
                mutations.extend(memory_projection(
                    authority,
                    &record.tenant_id,
                    seq,
                    memory,
                    true,
                    false,
                )?);
            }
            IntegrationOperation::ExpireMemoryBatch { batch } => {
                memory_ttl::validate_batch_envelope(record)?;
                let capacity = batch
                    .transitions
                    .len()
                    .checked_mul(2)
                    .ok_or_else(|| corrupt_message("Memory expiry mutation count overflows"))?;
                let mut prepared = Vec::new();
                prepared
                    .try_reserve_exact(capacity)
                    .map_err(|_| corrupt_message("Memory expiry projection allocation failed"))?;
                for transition in &batch.transitions {
                    let previous = authority
                        .memory_version(&record.tenant_id, &transition.memory_id)
                        .map_err(|error| map_missing(error, "Memory"))?;
                    let next = memory_ttl::project_expiration(
                        &previous,
                        &record.tenant_id,
                        seq,
                        transition,
                        batch.cutoff,
                    )?;
                    prepared.push(closure_mutation(&previous, seq)?);
                    prepared.push(object_mutation(&next)?);
                }
                mutations.extend(prepared);
            }
            IntegrationOperation::ConsolidateMemory { memory, .. } => {
                mutations.extend(memory_projection(
                    authority,
                    &record.tenant_id,
                    seq,
                    memory,
                    false,
                    true,
                )?);
            }
            IntegrationOperation::ApplyArtifactRetention { application } => {
                let memory = label_memory.ok_or_else(|| {
                    corrupt_message("retention projection requires its original memory parent")
                })?;
                let (maximum_payload_bytes, mut work) =
                    evidence_point_plan(memory, application.claims.len(), deadline)?;
                let mut read = EvidencePointRead {
                    memory,
                    maximum_payload_bytes,
                    deadline,
                    work: &mut work,
                };
                append_artifact_retention(
                    record,
                    application,
                    seq,
                    authority,
                    mutations,
                    &mut read,
                )?;
            }
            IntegrationOperation::ApplyDeletionRevision { application } => {
                let previous = authority
                    .deletion_record(&record.tenant_id, &application.record.deletion_id)?;
                super::super::deletion_ledger::revision::validate_transition(
                    &record.tenant_id,
                    seq,
                    application,
                    &previous,
                )?;
                // One format record plus the largest currently supported atomic
                // transition: six schedule removals and six retry removals when
                // a legal hold is established.
                let mut prepared = Vec::with_capacity(13);
                prepared.push(super::super::deletion_ledger::format::mutation(
                    &application.record,
                )?);
                prepared.extend(
                    super::super::deletion_ledger::schedule::transition_mutations(
                        &previous,
                        &application.record,
                    )?,
                );
                mutations.extend(prepared);
            }
            IntegrationOperation::ApplyDeletionRetry { application } => {
                let previous =
                    authority.deletion_record(&record.tenant_id, &application.deletion_id)?;
                let previous_retry = authority.deletion_retry(
                    &record.tenant_id,
                    &application.deletion_id,
                    application.domain,
                )?;
                super::super::deletion_ledger::retry::validate_transition(
                    &record.tenant_id,
                    seq,
                    application,
                    &previous,
                    previous_retry.as_ref(),
                )?;
                mutations.push(super::super::deletion_ledger::retry::mutation(
                    &record.tenant_id,
                    seq,
                    application,
                )?);
            }
            _ => {}
        },
    }
    identity::append(record, mutations)?;
    // Recovery may flush a new tail while a legacy prefix still lacks logical
    // objects. Only the final atomic migration may certify that entire prefix.
    if let Some(source_digest) = coverage_source {
        mutations.push(coverage_v2_mutation(seq, source_digest)?);
        mutations.push(coverage_v3_mutation(seq, source_digest)?);
        mutations.push(identity::coverage_mutation(seq, source_digest)?);
    }
    Ok(review)
}

fn memory_projection(
    authority: &dyn AuthorityReadSnapshot,
    tenant: &str,
    seq: u64,
    memory: &MemoryRecord,
    expected_deleted: bool,
    require_new: bool,
) -> Result<Vec<Mutation>> {
    if memory.id.is_empty()
        || memory.tenant_id != tenant
        || memory.version == 0
        || memory.system_from != seq
        || memory.system_to.is_some()
        || memory.deleted != expected_deleted
    {
        return Err(corrupt_message(
            "Memory projection identity, sequence or tombstone is invalid",
        ));
    }
    let previous = match authority.memory_version(tenant, &memory.id) {
        Ok(previous) => Some(previous),
        Err(Error::NotFound) => None,
        Err(error) => return Err(error),
    };
    match previous.as_ref() {
        None if memory.version == 1 && !memory.deleted => {}
        Some(_) if require_new => {
            return Err(corrupt_message(
                "consolidated Memory projection already has a predecessor",
            ));
        }
        Some(previous) => {
            let expected_version = previous
                .version
                .checked_add(1)
                .ok_or_else(|| corrupt_message("Memory projection version exhausted"))?;
            if previous.deleted
                || previous.system_to.is_some()
                || previous.system_from >= seq
                || memory.version != expected_version
            {
                return Err(corrupt_message("Memory projection predecessor is invalid"));
            }
            if memory.deleted {
                let expected = MemoryRecord {
                    version: expected_version,
                    system_from: seq,
                    system_to: None,
                    deleted: true,
                    ..previous.clone()
                };
                if &expected != memory {
                    return Err(corrupt_message(
                        "Memory deletion projection differs from its predecessor",
                    ));
                }
            }
        }
        None => {
            return Err(corrupt_message(
                "Memory projection has no valid predecessor",
            ));
        }
    }
    let mut prepared = Vec::new();
    prepared
        .try_reserve_exact(usize::from(previous.is_some()) + 1)
        .map_err(|_| corrupt_message("Memory projection allocation failed"))?;
    if let Some(previous) = previous {
        prepared.push(closure_mutation(&previous, seq)?);
    }
    prepared.push(object_mutation(memory)?);
    Ok(prepared)
}

#[allow(clippy::too_many_arguments)]
fn append_claim_transition(
    authority: &dyn AuthorityReadSnapshot,
    tenant: &str,
    claim_id: &str,
    expected_system_from: u64,
    new_status: ClaimStatus,
    superseded_by: Option<&str>,
    seq: u64,
    mutations: &mut Vec<Mutation>,
) -> Result<()> {
    let current = match authority.claim(tenant, claim_id) {
        Ok(current) => current,
        Err(Error::NotFound) => {
            return Err(corrupt_message("claim projection predecessor mismatch"));
        }
        Err(error) => return Err(error),
    };
    if current.system_from != expected_system_from || current.system_to.is_some() {
        return Err(corrupt_message("claim projection predecessor mismatch"));
    }
    claim_lifecycle::validate_transition(current.status, new_status, superseded_by)
        .map_err(|violation| corrupt_message(violation.message(current.status, new_status)))?;
    mutations.push(closure_mutation(&current, seq)?);
    let mut next = current;
    next.status = new_status;
    next.system_from = seq;
    next.superseded_by = superseded_by.map(str::to_owned);
    mutations.push(object_mutation(&next)?);
    Ok(())
}

fn append_artifact_retention(
    record: &IntegrationRecord,
    application: &ArtifactRetentionApplication,
    seq: u64,
    authority: &dyn AuthorityReadSnapshot,
    mutations: &mut Vec<Mutation>,
    read: &mut EvidencePointRead<'_>,
) -> Result<()> {
    if application.cutoff <= 0
        || application.reason.trim().is_empty()
        || application.candidate.artifact_id != application.artifact.id
        || application
            .chunks
            .windows(2)
            .any(|pair| pair[0].id >= pair[1].id)
        || application
            .claims
            .windows(2)
            .any(|pair| pair[0].claim.id >= pair[1].claim.id)
    {
        return Err(corrupt_message(
            "retention projection application is not canonical",
        ));
    }

    // Build in an isolated vector so no caller-visible mutation is appended
    // until every predecessor and relationship has been checked.
    let expected_mutations = 2_usize
        .saturating_mul(
            1_usize
                .saturating_add(application.chunks.len())
                .saturating_add(application.claims.len()),
        )
        .saturating_add(if application.deletion.is_some() { 7 } else { 0 });
    let mut prepared = Vec::new();
    prepared
        .try_reserve_exact(expected_mutations)
        .map_err(|error| corrupt_message(format!("retention projection capacity: {error}")))?;

    let artifact = authority
        .resource_version(&record.tenant_id, &application.candidate.artifact_id)
        .map_err(|error| map_missing(error, "Artifact"))?;
    validate_projection_candidate(&artifact, application)?;
    validate_projection_tombstone(&artifact, &application.artifact, seq)?;
    let mut deletion = application
        .deletion
        .as_ref()
        .map(|_| {
            super::super::deletion_ledger::retention::InitialRetentionBuilder::new(
                &record.tenant_id,
                seq,
                &application.candidate,
                &artifact,
            )
            .map_err(integration_corruption)
        })
        .transpose()?;
    prepared.push(closure_mutation(&artifact, seq)?);
    prepared.push(object_mutation(&application.artifact)?);

    for chunk in &application.chunks {
        let previous = authority
            .resource_version(&record.tenant_id, &chunk.id)
            .map_err(|error| map_missing(error, "Chunk"))?;
        match &previous.payload {
            ResourcePayload::Chunk { artifact_id, .. }
                if artifact_id == &application.candidate.artifact_id => {}
            _ => {
                return Err(corrupt_message(
                    "retention projection Chunk parent mismatch",
                ));
            }
        }
        validate_projection_tombstone(&previous, chunk, seq)?;
        if let Some(builder) = &mut deletion {
            builder
                .push_chunk(&previous)
                .map_err(integration_corruption)?;
        }
        prepared.push(closure_mutation(&previous, seq)?);
        prepared.push(object_mutation(chunk)?);
    }

    for dependency in &application.claims {
        let previous = authority
            .claim(&record.tenant_id, &dependency.claim.id)
            .map_err(|error| map_missing(error, "Claim"))?;
        if !matches!(
            previous.status,
            ClaimStatus::Verified | ClaimStatus::Contested
        ) || previous.system_to.is_some()
            || !previous
                .evidence_ids
                .iter()
                .any(|id| id == &dependency.evidence_id)
        {
            return Err(corrupt_message(
                "retention projection Claim predecessor mismatch",
            ));
        }
        read.require(
            authority,
            &record.tenant_id,
            &dependency.evidence_id,
            &mut |evidence| {
                if evidence.commit_seq != dependency.evidence_commit_seq
                    || evidence
                        .artifact_ref
                        .as_ref()
                        .is_none_or(|r| r.artifact_id != application.candidate.artifact_id)
                {
                    return Err(corrupt_message(
                        "retention projection Evidence proof mismatch",
                    ));
                }
                Ok(true)
            },
        )
        .map_err(|error| map_missing(error, "Evidence"))?;
        if let Some(builder) = &mut deletion {
            builder
                .push_claim(&previous)
                .map_err(integration_corruption)?;
        }
        let mut expected = previous.clone();
        expected.status = ClaimStatus::Expired;
        expected.system_from = seq;
        expected.system_to = None;
        if serde_json::to_vec(&expected)? != serde_json::to_vec(&dependency.claim)? {
            return Err(corrupt_message(
                "retention projection Claim expiration mismatch",
            ));
        }
        prepared.push(closure_mutation(&previous, seq)?);
        prepared.push(object_mutation(&dependency.claim)?);
    }
    if let (Some(builder), Some(actual)) = (deletion, &application.deletion) {
        let expected = builder.finish().map_err(integration_corruption)?;
        if actual != &expected {
            return Err(corrupt_message(
                "retention projection deletion record is not canonical",
            ));
        }
        prepared.push(super::super::deletion_ledger::format::mutation(actual)?);
        prepared.extend(super::super::deletion_ledger::schedule::initial_mutations(
            actual,
        )?);
    }
    mutations.extend(prepared);
    Ok(())
}

fn validate_projection_candidate(
    current: &ResourceObject,
    application: &ArtifactRetentionApplication,
) -> Result<()> {
    let candidate = &application.candidate;
    if current.id != candidate.artifact_id
        || current.version != candidate.artifact_version
        || current.system_from != candidate.artifact_system_from
        || current.system_to.is_some()
        || current.deleted
        || candidate.retention_until > application.cutoff
    {
        return Err(corrupt_message(
            "retention projection Artifact predecessor mismatch",
        ));
    }
    match &current.payload {
        ResourcePayload::Artifact {
            retention_class: Some(class),
            retention_until: Some(until),
            legal_hold: false,
            ..
        } if class == &candidate.retention_class && *until == candidate.retention_until => Ok(()),
        _ => Err(corrupt_message(
            "retention projection Artifact policy mismatch",
        )),
    }
}

fn validate_projection_tombstone(
    previous: &ResourceObject,
    next: &ResourceObject,
    seq: u64,
) -> Result<()> {
    let mut expected = previous.clone();
    expected.version = expected
        .version
        .checked_add(1)
        .ok_or_else(|| corrupt_message("retention projection version exhausted"))?;
    expected.system_from = seq;
    expected.system_to = None;
    expected.deleted = true;
    if next != &expected {
        return Err(corrupt_message(
            "retention projection resource tombstone mismatch",
        ));
    }
    Ok(())
}

fn map_missing(error: Error, kind: &str) -> Error {
    match error {
        Error::NotFound => corrupt_message(format!("retention projection {kind} is missing")),
        other => other,
    }
}
