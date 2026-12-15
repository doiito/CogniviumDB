use super::*;

pub(in crate::engine) fn resolve_current_at(
    storage: &LocalStorage,
    head: u64,
    tenant: &str,
    input: &EvidenceInput,
) -> Result<Option<ArtifactEvidenceRef>> {
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    resolve_current_from_authority(authority.as_ref(), head, tenant, input)
}

pub(in crate::engine) fn resolve_current_from_authority(
    authority: &dyn authority::AuthorityReadSnapshot,
    head: u64,
    tenant: &str,
    input: &EvidenceInput,
) -> Result<Option<ArtifactEvidenceRef>> {
    let Some(artifact_id) = input.artifact_id.as_deref() else {
        return Ok(None);
    };
    validate_artifact_id(artifact_id)?;
    let artifact = authority
        .resource(tenant, artifact_id)
        .map_err(map_missing_artifact)?;
    validate_artifact(&artifact, input, head)?;
    Ok(Some(ArtifactEvidenceRef {
        artifact_id: artifact.id,
        artifact_version: artifact.version,
        artifact_system_from: artifact.system_from,
    }))
}

pub(super) fn append_ingest_violation(
    result: Result<Option<ArtifactEvidenceRef>>,
    violations: &mut Vec<GateViolation>,
) -> Result<Option<ArtifactEvidenceRef>> {
    match result {
        Ok(binding) => Ok(binding),
        Err(Error::InvalidInput(message)) => {
            violations.push(GateViolation {
                rule_id: "evidence.artifact_reference".into(),
                rule_version: 1,
                reason_code: "INVALID_ARTIFACT_REFERENCE".into(),
                message,
            });
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn validate_record(state: &State, record: &TransactionRecord) -> Result<()> {
    validate_observation_binding(state, &record.observation)?;
    let Some(evidence) = record.evidence.as_ref() else {
        return Ok(());
    };
    validate_transaction_binding(&record.observation, evidence)
}

pub(super) fn validate_authority(
    authority: &dyn authority::AuthorityReadSnapshot,
    observation: &Observation,
    evidence: Option<&Evidence>,
) -> Result<()> {
    if let Some(evidence) = evidence {
        validate_transaction_binding(observation, evidence)?;
    }
    let input = &observation.input.evidence;
    let binding = match (
        input.artifact_id.as_deref(),
        observation.artifact_ref.as_ref(),
    ) {
        (None, None) => return Ok(()),
        (Some(id), Some(binding)) if id == binding.artifact_id => binding,
        (Some(_), None) if observation.status == ObservationStatus::Rejected => return Ok(()),
        _ => {
            return Err(corrupt_message(
                "observation artifact binding does not match evidence input",
            ));
        }
    };
    let artifact = authority
        .resource(&observation.tenant_id, &binding.artifact_id)
        .map_err(|error| match error {
            Error::NotFound => corrupt_message("bound evidence artifact is not current at commit"),
            other => other,
        })?;
    validate_bound_artifact(&artifact, input, binding, observation.commit_seq)
}

fn validate_observation_binding(state: &State, observation: &Observation) -> Result<()> {
    let input = &observation.input.evidence;
    let binding = match (
        input.artifact_id.as_deref(),
        observation.artifact_ref.as_ref(),
    ) {
        (None, None) => return Ok(()),
        (Some(id), Some(binding)) if id == binding.artifact_id => binding,
        (Some(_), None) if observation.status == ObservationStatus::Rejected => return Ok(()),
        _ => {
            return Err(corrupt_message(
                "observation artifact binding does not match evidence input",
            ));
        }
    };
    let artifact = state
        .resource
        .resources
        .get(&binding.artifact_id)
        .filter(|artifact| artifact.tenant_id == observation.tenant_id && !artifact.deleted)
        .ok_or_else(|| corrupt_message("bound evidence artifact is not current at commit"))?;
    validate_bound_artifact(artifact, input, binding, observation.commit_seq)
}

pub(super) fn validate_transaction_binding(
    observation: &Observation,
    evidence: &Evidence,
) -> Result<()> {
    if evidence.artifact_ref != observation.artifact_ref {
        return Err(corrupt_message(
            "evidence artifact binding does not match observation binding",
        ));
    }
    if let Some(binding) = evidence.artifact_ref.as_ref()
        && (binding.artifact_version == 0
            || binding.artifact_system_from == 0
            || binding.artifact_system_from > evidence.commit_seq)
    {
        return Err(corrupt_message("evidence artifact binding is invalid"));
    }
    Ok(())
}

pub(super) fn validate_promotion_binding(
    observation: &Observation,
    current: Option<&ArtifactEvidenceRef>,
) -> Result<()> {
    if observation.artifact_ref.as_ref() != current {
        return Err(Error::Conflict(
            "artifact changed or was deleted after evidence review began".into(),
        ));
    }
    Ok(())
}

fn validate_artifact_id(artifact_id: &str) -> Result<()> {
    if artifact_id.trim().is_empty() || artifact_id.len() > MAX_IDENTIFIER_BYTES {
        return Err(Error::InvalidInput(
            "artifact reference ID must contain 1..4096 bytes".into(),
        ));
    }
    Ok(())
}

fn validate_artifact(artifact: &ResourceObject, input: &EvidenceInput, head: u64) -> Result<()> {
    if artifact.version == 0 || artifact.system_from == 0 || artifact.system_from > head {
        return Err(corrupt_message(
            "artifact reference version interval is invalid",
        ));
    }
    let ResourcePayload::Artifact {
        uri,
        content_digest,
        ..
    } = &artifact.payload
    else {
        return Err(Error::InvalidInput(
            "artifact reference does not identify an Artifact resource".into(),
        ));
    };
    if uri != &input.artifact_uri {
        return Err(Error::InvalidInput(
            "artifact reference URI does not match the registered Artifact".into(),
        ));
    }
    if content_digest != &input.content_hash {
        return Err(Error::InvalidInput(
            "artifact reference digest does not match the registered Artifact".into(),
        ));
    }
    Ok(())
}

fn validate_bound_artifact(
    artifact: &ResourceObject,
    input: &EvidenceInput,
    binding: &ArtifactEvidenceRef,
    evidence_commit: u64,
) -> Result<()> {
    validate_artifact(artifact, input, evidence_commit)?;
    if artifact.id != binding.artifact_id
        || artifact.version != binding.artifact_version
        || artifact.system_from != binding.artifact_system_from
    {
        return Err(corrupt_message(
            "evidence artifact binding version does not match durable Artifact",
        ));
    }
    Ok(())
}

fn map_missing_artifact(error: Error) -> Error {
    match error {
        Error::NotFound => Error::InvalidInput(
            "artifact reference is missing, deleted or belongs to another tenant".into(),
        ),
        other => other,
    }
}
