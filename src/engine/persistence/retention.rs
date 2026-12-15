use super::*;

const MAX_RETENTION_DEPENDENCIES: usize = 100_000;
const MAX_RETENTION_REASON_BYTES: usize = 128;

struct RetentionApplyPlan {
    statistics: StatisticsCatalog,
    resource_history: Vec<usize>,
    claim_history: Vec<usize>,
}

pub(super) fn apply(
    state: &mut State,
    tenant: &str,
    seq: u64,
    application: &ArtifactRetentionApplication,
) -> Result<(String, u64)> {
    let plan = preflight(state, tenant, seq, application)?;

    state
        .resource
        .resource_versions
        .try_reserve(1_usize.saturating_add(application.chunks.len()))
        .map_err(|error| corrupt_message(format!("retention resource capacity: {error}")))?;
    state
        .knowledge
        .claim_versions
        .try_reserve(application.claims.len())
        .map_err(|error| corrupt_message(format!("retention claim capacity: {error}")))?;

    for index in plan.resource_history {
        state.resource.resource_versions[index].system_to = Some(seq);
    }
    state
        .resource
        .resource_versions
        .push(application.artifact.clone());
    state.resource.resources.insert(
        application.artifact.id.clone(),
        application.artifact.clone(),
    );
    for chunk in &application.chunks {
        state.resource.resource_versions.push(chunk.clone());
        state
            .resource
            .resources
            .insert(chunk.id.clone(), chunk.clone());
    }

    for index in plan.claim_history {
        state.knowledge.claim_versions[index].system_to = Some(seq);
    }
    for dependency in &application.claims {
        state
            .knowledge
            .append_claim_version(dependency.claim.clone())?;
        state
            .knowledge
            .claims
            .insert(dependency.claim.id.clone(), dependency.claim.clone());
    }
    state.catalog.statistics = plan.statistics;
    Ok((
        application.artifact.id.clone(),
        application.artifact.version,
    ))
}

fn preflight(
    state: &State,
    tenant: &str,
    seq: u64,
    application: &ArtifactRetentionApplication,
) -> Result<RetentionApplyPlan> {
    if application.cutoff <= 0
        || application.reason.trim().is_empty()
        || application.reason.len() > MAX_RETENTION_REASON_BYTES
    {
        return Err(corrupt_message("retention cutoff or reason is invalid"));
    }
    let dependencies = application
        .chunks
        .len()
        .checked_add(application.claims.len())
        .ok_or_else(|| corrupt_message("retention dependency count overflow"))?;
    if dependencies > MAX_RETENTION_DEPENDENCIES {
        return Err(corrupt_message("retention dependency count exceeds limit"));
    }
    validate_canonical_resources(&application.chunks)?;
    validate_canonical_claims(&application.claims)?;

    let current_artifact = state
        .resource
        .resources
        .get(&application.candidate.artifact_id)
        .filter(|object| object.tenant_id == tenant && !object.deleted)
        .ok_or_else(|| corrupt_message("retention Artifact predecessor is missing"))?;
    validate_candidate(current_artifact, application)?;
    validate_resource_tombstone(current_artifact, &application.artifact, tenant, seq)?;
    let mut deletion = super::super::deletion_ledger::retention::InitialRetentionBuilder::new(
        tenant,
        seq,
        &application.candidate,
        current_artifact,
    )
    .map_err(integration_corruption)?;

    let mut resource_history = Vec::with_capacity(1_usize.saturating_add(application.chunks.len()));
    resource_history.push(open_resource_history(state, current_artifact)?);
    let mut statistics = state.catalog.statistics.clone();
    replace_resource_statistics(
        &mut statistics,
        tenant,
        current_artifact,
        &application.artifact,
    )?;

    for chunk in &application.chunks {
        let current = state
            .resource
            .resources
            .get(&chunk.id)
            .filter(|object| object.tenant_id == tenant && !object.deleted)
            .ok_or_else(|| corrupt_message(format!("retention Chunk {} is missing", chunk.id)))?;
        match &current.payload {
            ResourcePayload::Chunk { artifact_id, .. }
                if artifact_id == &application.candidate.artifact_id => {}
            _ => {
                return Err(corrupt_message(format!(
                    "retention Chunk {} has the wrong parent",
                    chunk.id
                )));
            }
        }
        validate_resource_tombstone(current, chunk, tenant, seq)?;
        deletion
            .push_chunk(current)
            .map_err(integration_corruption)?;
        resource_history.push(open_resource_history(state, current)?);
        replace_resource_statistics(&mut statistics, tenant, current, chunk)?;
    }

    let mut claim_history = Vec::with_capacity(application.claims.len());
    for dependency in &application.claims {
        let next = &dependency.claim;
        let current = state
            .knowledge
            .claims
            .get(&next.id)
            .filter(|claim| claim.tenant_id == tenant)
            .ok_or_else(|| corrupt_message(format!("retention Claim {} is missing", next.id)))?;
        validate_claim_expiration(current, next, tenant, seq)?;
        validate_claim_evidence(state, current, dependency, application)?;
        deletion
            .push_claim(current)
            .map_err(integration_corruption)?;
        claim_history.push(open_claim_history(state, current)?);
        statistics
            .replace(
                tenant,
                StatisticsDomain::Claim,
                claim_statistics_document(current).as_ref(),
                claim_statistics_document(next).as_ref(),
            )
            .map_err(integration_corruption)?;
    }

    if let Some(actual) = &application.deletion {
        let expected = deletion.finish().map_err(integration_corruption)?;
        if actual != &expected {
            return Err(corrupt_message(
                "retention deletion ledger record is not canonical",
            ));
        }
    }

    Ok(RetentionApplyPlan {
        statistics,
        resource_history,
        claim_history,
    })
}

fn validate_candidate(
    current: &ResourceObject,
    application: &ArtifactRetentionApplication,
) -> Result<()> {
    let candidate = &application.candidate;
    if current.id != candidate.artifact_id
        || current.version != candidate.artifact_version
        || current.system_from != candidate.artifact_system_from
        || current.system_to.is_some()
        || candidate.retention_until > application.cutoff
    {
        return Err(corrupt_message("retention Artifact candidate changed"));
    }
    match &current.payload {
        ResourcePayload::Artifact {
            retention_class: Some(class),
            retention_until: Some(until),
            legal_hold: false,
            ..
        } if class == &candidate.retention_class && *until == candidate.retention_until => Ok(()),
        _ => Err(corrupt_message(
            "retention Artifact policy, deadline, or legal hold changed",
        )),
    }
}

fn validate_resource_tombstone(
    current: &ResourceObject,
    next: &ResourceObject,
    tenant: &str,
    seq: u64,
) -> Result<()> {
    let mut expected = current.clone();
    expected.version = expected
        .version
        .checked_add(1)
        .ok_or_else(|| corrupt_message("retention resource version exhausted"))?;
    expected.system_from = seq;
    expected.system_to = None;
    expected.deleted = true;
    if next != &expected || next.tenant_id != tenant {
        return Err(corrupt_message(format!(
            "retention resource {} tombstone is invalid",
            next.id
        )));
    }
    Ok(())
}

fn validate_claim_expiration(current: &Claim, next: &Claim, tenant: &str, seq: u64) -> Result<()> {
    if !matches!(
        current.status,
        ClaimStatus::Verified | ClaimStatus::Contested
    ) || current.system_to.is_some()
    {
        return Err(corrupt_message(format!(
            "retention Claim {} is not active",
            current.id
        )));
    }
    let mut expected = current.clone();
    expected.status = ClaimStatus::Expired;
    expected.system_from = seq;
    expected.system_to = None;
    if next.tenant_id != tenant || !claim_equal(next, &expected) {
        return Err(corrupt_message(format!(
            "retention Claim {} expiration is invalid",
            next.id
        )));
    }
    Ok(())
}

fn validate_claim_evidence(
    state: &State,
    current: &Claim,
    dependency: &ArtifactRetentionClaim,
    application: &ArtifactRetentionApplication,
) -> Result<()> {
    if !current
        .evidence_ids
        .iter()
        .any(|id| id == &dependency.evidence_id)
    {
        return Err(corrupt_message(format!(
            "retention Claim {} does not contain its Evidence proof",
            current.id
        )));
    }
    let evidence = state
        .knowledge
        .evidence
        .get(&dependency.evidence_id)
        .filter(|evidence| evidence.tenant_id == current.tenant_id)
        .ok_or_else(|| corrupt_message("retention Evidence proof is missing"))?;
    if evidence.commit_seq != dependency.evidence_commit_seq {
        return Err(corrupt_message("retention Evidence proof changed"));
    }
    let reference = evidence
        .artifact_ref
        .as_ref()
        .filter(|reference| reference.artifact_id == application.candidate.artifact_id)
        .ok_or_else(|| corrupt_message("retention Evidence has no matching Artifact binding"))?;
    let historical = state
        .resource
        .resource_versions
        .iter()
        .find(|object| {
            object.id == reference.artifact_id
                && object.tenant_id == current.tenant_id
                && object.version == reference.artifact_version
                && object.system_from == reference.artifact_system_from
        })
        .ok_or_else(|| corrupt_message("retention historical Artifact proof is missing"))?;
    match &historical.payload {
        ResourcePayload::Artifact {
            uri,
            content_digest,
            ..
        } if evidence.binds_artifact(uri, content_digest) => Ok(()),
        _ => Err(corrupt_message(
            "retention historical Artifact proof does not match Evidence",
        )),
    }
}

fn validate_canonical_resources(resources: &[ResourceObject]) -> Result<()> {
    if resources.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(corrupt_message(
            "retention Chunk tombstones are not strictly ordered",
        ));
    }
    Ok(())
}

fn validate_canonical_claims(claims: &[ArtifactRetentionClaim]) -> Result<()> {
    if claims
        .windows(2)
        .any(|pair| pair[0].claim.id >= pair[1].claim.id)
    {
        return Err(corrupt_message(
            "retention Claim expirations are not strictly ordered",
        ));
    }
    Ok(())
}

fn open_resource_history(state: &State, current: &ResourceObject) -> Result<usize> {
    unique_open_index(
        state
            .resource
            .resource_versions
            .iter()
            .enumerate()
            .filter(|(_, item)| item.id == current.id && item.system_to.is_none())
            .map(|(index, _)| index),
        "resource",
        &current.id,
    )
}

fn open_claim_history(state: &State, current: &Claim) -> Result<usize> {
    state
        .knowledge
        .open_claim_ordinal(&current.tenant_id, &current.id, current.system_from)
}

fn unique_open_index(
    mut indexes: impl Iterator<Item = usize>,
    kind: &str,
    id: &str,
) -> Result<usize> {
    let index = indexes
        .next()
        .ok_or_else(|| corrupt_message(format!("retention {kind} {id} has no open history")))?;
    if indexes.next().is_some() {
        return Err(corrupt_message(format!(
            "retention {kind} {id} has duplicate open history"
        )));
    }
    Ok(index)
}

fn replace_resource_statistics(
    statistics: &mut StatisticsCatalog,
    tenant: &str,
    current: &ResourceObject,
    next: &ResourceObject,
) -> Result<()> {
    statistics
        .replace(
            tenant,
            StatisticsDomain::Resource,
            resource_statistics_document(current).as_ref(),
            resource_statistics_document(next).as_ref(),
        )
        .map_err(integration_corruption)
}

// Claim intentionally does not derive PartialEq because embeddings contain
// floats.  Retention never rewrites NaN bit patterns, so field-wise equality
// with bit comparison gives a deterministic durable check.
fn claim_equal(left: &Claim, right: &Claim) -> bool {
    left.id == right.id
        && left.tenant_id == right.tenant_id
        && left.subject == right.subject
        && left.predicate == right.predicate
        && left.object == right.object
        && left.status == right.status
        && left.valid_from == right.valid_from
        && left.valid_to == right.valid_to
        && left.system_from == right.system_from
        && left.system_to == right.system_to
        && left.evidence_ids == right.evidence_ids
        && left.confidence.to_bits() == right.confidence.to_bits()
        && left.text == right.text
        && left.embedding.len() == right.embedding.len()
        && left
            .embedding
            .iter()
            .zip(&right.embedding)
            .all(|(left, right)| left.to_bits() == right.to_bits())
        && left.observation_id == right.observation_id
        && left.attributes == right.attributes
        && left.superseded_by == right.superseded_by
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_artifact_uri_and_hash_binding_tampering_is_rejected() {
        for uri in [true, false] {
            let (mut state, application) = fixture();
            let artifact = state
                .resource
                .resource_versions
                .iter_mut()
                .find(|r| r.id == "artifact-a")
                .unwrap();
            let ResourcePayload::Artifact {
                uri: artifact_uri,
                content_digest,
                ..
            } = &mut artifact.payload
            else {
                panic!("Artifact fixture")
            };
            if uri {
                artifact_uri.push('x');
            } else {
                content_digest.push('x');
            }
            let before = state.knowledge.claims["claim-a"].status;
            assert!(
                validate_claim_evidence(
                    &state,
                    &state.knowledge.claims["claim-a"],
                    &application.claims[0],
                    &application
                )
                .is_err()
            );
            assert_eq!(state.knowledge.claims["claim-a"].status, before);
            assert!(!state.resource.resources["artifact-a"].deleted);
        }
    }

    #[test]
    fn applies_artifact_chunks_and_claim_as_one_preflighted_state_change() {
        let (mut state, application) = fixture();
        let result = apply(&mut state, "tenant-a", 11, &application).expect("retention apply");
        assert_eq!(result, ("artifact-a".into(), 2));
        assert!(state.resource.resources["artifact-a"].deleted);
        assert!(state.resource.resources["chunk-a"].deleted);
        assert_eq!(
            state.knowledge.claims["claim-a"].status,
            ClaimStatus::Expired
        );
        assert_eq!(
            state
                .resource
                .resource_versions
                .iter()
                .find(|item| item.id == "artifact-a" && item.version == 1)
                .and_then(|item| item.system_to),
            Some(11)
        );
        assert_eq!(
            state
                .knowledge
                .claim_versions
                .iter()
                .find(|item| item.id == "claim-a" && item.system_from == 4)
                .and_then(|item| item.system_to),
            Some(11)
        );
        assert_eq!(
            state
                .catalog
                .statistics
                .rows("tenant-a", StatisticsDomain::Resource),
            0
        );
        assert_eq!(
            state
                .catalog
                .statistics
                .rows("tenant-a", StatisticsDomain::Claim),
            0
        );
    }

    #[test]
    fn unindexed_unrelated_claim_history_cannot_be_ignored_by_predecessor_lookup() {
        let (mut state, application) = fixture();
        let mut forged = state.knowledge.claims["claim-a"].clone();
        forged.id = "unindexed-claim".into();
        forged.system_to = Some(5);
        state.knowledge.claim_versions.push(forged);
        let original_head = state.commit_seq;
        assert!(matches!(
            apply(&mut state, "tenant-a", 11, &application),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(state.commit_seq, original_head);
    }

    #[test]
    fn forged_evidence_fails_before_any_state_or_statistics_change() {
        let (mut state, mut application) = fixture();
        application.claims[0].evidence_commit_seq = 99;
        let statistics = state.catalog.statistics.clone();
        let resource_versions = state.resource.resource_versions.len();
        let claim_versions = state.knowledge.claim_versions.len();
        let error = apply(&mut state, "tenant-a", 11, &application).unwrap_err();
        assert!(matches!(error, Error::Corruption { .. }));
        assert_eq!(state.catalog.statistics, statistics);
        assert_eq!(state.resource.resource_versions.len(), resource_versions);
        assert_eq!(state.knowledge.claim_versions.len(), claim_versions);
        assert!(!state.resource.resources["artifact-a"].deleted);
        assert!(!state.resource.resources["chunk-a"].deleted);
        assert_eq!(
            state.knowledge.claims["claim-a"].status,
            ClaimStatus::Verified
        );
    }

    #[test]
    fn forged_deletion_record_fails_before_state_change() {
        let (mut state, mut application) = fixture();
        application.deletion = Some(deletion_for(&state, &application));
        application.deletion.as_mut().unwrap().intent.targets.chunks = 9;
        let statistics = state.catalog.statistics.clone();
        let resource_versions = state.resource.resource_versions.len();
        let claim_versions = state.knowledge.claim_versions.len();
        assert!(matches!(
            apply(&mut state, "tenant-a", 11, &application),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(state.catalog.statistics, statistics);
        assert_eq!(state.resource.resource_versions.len(), resource_versions);
        assert_eq!(state.knowledge.claim_versions.len(), claim_versions);
        assert!(!state.resource.resources["artifact-a"].deleted);
    }

    fn deletion_for(state: &State, application: &ArtifactRetentionApplication) -> DeletionRecord {
        let artifact = &state.resource.resources["artifact-a"];
        let chunk = &state.resource.resources["chunk-a"];
        let claim = &state.knowledge.claims["claim-a"];
        let mut builder = crate::engine::deletion_ledger::retention::InitialRetentionBuilder::new(
            "tenant-a",
            11,
            &application.candidate,
            artifact,
        )
        .unwrap();
        builder.push_chunk(chunk).unwrap();
        builder.push_claim(claim).unwrap();
        builder.finish().unwrap()
    }

    fn fixture() -> (State, ArtifactRetentionApplication) {
        let artifact = ResourceObject {
            id: "artifact-a".into(),
            tenant_id: "tenant-a".into(),
            payload: ResourcePayload::Artifact {
                uri: "urn:artifact:a".into(),
                content_digest: "sha256:12345678".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: Some("short".into()),
                retention_until: Some(100),
                legal_hold: false,
            },
            attributes: BTreeMap::new(),
            version: 1,
            system_from: 1,
            system_to: None,
            deleted: false,
        };
        let chunk = ResourceObject {
            id: "chunk-a".into(),
            tenant_id: "tenant-a".into(),
            payload: ResourcePayload::Chunk {
                artifact_id: artifact.id.clone(),
                locator: "line:1".into(),
                text: "evidence".into(),
                content_digest: None,
            },
            attributes: BTreeMap::new(),
            version: 1,
            system_from: 2,
            system_to: None,
            deleted: false,
        };
        let evidence = Evidence {
            id: "evidence-a".into(),
            tenant_id: "tenant-a".into(),
            artifact_uri: "urn:artifact:a".into(),
            content_hash: "sha256:12345678".into(),
            locator: "line:1".into(),
            trust: 1.0,
            commit_seq: 3,
            artifact_ref: Some(ArtifactEvidenceRef {
                artifact_id: artifact.id.clone(),
                artifact_version: artifact.version,
                artifact_system_from: artifact.system_from,
            }),
        };
        let claim = Claim {
            id: "claim-a".into(),
            tenant_id: "tenant-a".into(),
            subject: "urn:subject".into(),
            predicate: "urn:predicate".into(),
            object: TypedValue::String("value".into()),
            status: ClaimStatus::Verified,
            valid_from: 0,
            valid_to: None,
            system_from: 4,
            system_to: None,
            evidence_ids: vec![evidence.id.clone()],
            confidence: 1.0,
            text: "claim".into(),
            embedding: vec![1.0, 2.0],
            observation_id: "observation-a".into(),
            attributes: BTreeMap::new(),
            superseded_by: None,
        };
        let mut state = State::default();
        for resource in [&artifact, &chunk] {
            state
                .catalog
                .statistics
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    resource_statistics_document(resource).as_ref(),
                )
                .unwrap();
            state
                .resource
                .resources
                .insert(resource.id.clone(), resource.clone());
            state.resource.resource_versions.push(resource.clone());
        }
        state
            .catalog
            .statistics
            .replace(
                "tenant-a",
                StatisticsDomain::Claim,
                None,
                claim_statistics_document(&claim).as_ref(),
            )
            .unwrap();
        let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        state.knowledge.evidence = state::EvidenceDirectory::new(&parent).unwrap();
        let record = state::test_evidence_record(evidence.clone());
        let admission = state
            .knowledge
            .evidence
            .prepare_apply(2, &record)
            .unwrap()
            .unwrap();
        state.knowledge.evidence.finish(admission).unwrap();
        state
            .knowledge
            .claims
            .insert(claim.id.clone(), claim.clone());
        state.knowledge.append_claim_version(claim.clone()).unwrap();

        let mut expired = claim;
        expired.status = ClaimStatus::Expired;
        expired.system_from = 11;
        let application = ArtifactRetentionApplication {
            candidate: ArtifactRetentionIdentity {
                artifact_id: artifact.id.clone(),
                artifact_version: artifact.version,
                artifact_system_from: artifact.system_from,
                retention_until: 100,
                retention_class: "short".into(),
            },
            cutoff: 100,
            artifact: ResourceObject {
                version: 2,
                system_from: 11,
                deleted: true,
                ..artifact
            },
            chunks: vec![ResourceObject {
                version: 2,
                system_from: 11,
                deleted: true,
                ..chunk
            }],
            claims: vec![ArtifactRetentionClaim {
                claim: expired,
                evidence_id: evidence.id,
                evidence_commit_seq: evidence.commit_seq,
            }],
            deletion: None,
            reason: "policy_expired".into(),
        };
        (state, application)
    }
}
