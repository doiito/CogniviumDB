//! Typed compare-and-swap for one immutable encrypted artifact binding.

use super::*;

const LEGACY_FORMAT_VERSION: u16 = 1;
const REVISION_FORMAT_VERSION: u16 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IndexGenerationArtifactRebinding {
    pub index_id: IndexId,
    pub generation: Generation,
    pub logical_manifest_digest: Digest,
    pub expected_encryption: GenerationArtifactEncryption,
    pub replacement_encryption: GenerationArtifactEncryption,
    pub commit_seq: CommitSeq,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RebindingDisposition {
    Apply,
    AlreadyApplied,
}

impl IndexCatalog {
    /// Performs the same authority and CAS checks as apply without mutation.
    pub fn validate_artifact_rebinding(
        &self,
        request: &IndexGenerationArtifactRebinding,
    ) -> Result<()> {
        let state = self.read()?;
        validate_request(&state, request).map(|_| ())
    }

    /// Changes only the encrypted physical binding. An exact replay is a no-op.
    pub fn rebind_artifact(&self, request: &IndexGenerationArtifactRebinding) -> Result<()> {
        let mut state = self.write()?;
        if validate_request(&state, request)? == RebindingDisposition::AlreadyApplied {
            return Ok(());
        }
        let maintenance_epoch = maintenance_scan::next_epoch(&state)?;
        let artifact = entry_mut(&mut state, &request.index_id, request.generation)?
            .artifact
            .as_mut()
            .expect("validated encrypted artifact");
        let current = artifact
            .encryption
            .as_deref_mut()
            .expect("validated encryption binding");
        // Both strings have the same fixed canonical widths, so clone_from
        // reuses the binding's admitted allocations instead of cloning the record.
        current.format_version = request.replacement_encryption.format_version;
        current.encrypted_manifest_digest.algorithm.clone_from(
            &request
                .replacement_encryption
                .encrypted_manifest_digest
                .algorithm,
        );
        current.encrypted_manifest_digest.value.clone_from(
            &request
                .replacement_encryption
                .encrypted_manifest_digest
                .value,
        );
        state.maintenance_epoch = maintenance_epoch;
        Ok(())
    }
}

fn validate_request(
    state: &State,
    request: &IndexGenerationArtifactRebinding,
) -> Result<RebindingDisposition> {
    if request.generation.0 == 0
        || request.commit_seq.0 == 0
        || !valid_digest(&request.logical_manifest_digest)
        || !valid_encryption_binding(&request.expected_encryption)
        || !valid_encryption_binding(&request.replacement_encryption)
        || request.expected_encryption == request.replacement_encryption
    {
        return Err(invalid_rebinding(
            "index artifact rebinding request is not canonical",
        ));
    }
    let record = checked_member(state, &request.index_id, request.generation)?;
    if !matches!(
        record.state,
        LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
    ) {
        return Err(invalid_rebinding(
            "index artifact lifecycle cannot be rebound",
        ));
    }
    let artifact = record
        .artifact
        .as_ref()
        .ok_or_else(|| invalid_rebinding("index generation has no physical artifact binding"))?;
    let current = artifact
        .encryption
        .as_deref()
        .ok_or_else(|| invalid_rebinding("index generation artifact is not encrypted"))?;
    if artifact.manifest_digest != request.logical_manifest_digest {
        return Err(rebinding_conflict(
            "index artifact logical manifest changed before rebinding",
        ));
    }
    if current == &request.expected_encryption {
        artifact_snapshot::require_unpinned(state, &request.index_id, &[request.generation])?;
        Ok(RebindingDisposition::Apply)
    } else if current == &request.replacement_encryption {
        Ok(RebindingDisposition::AlreadyApplied)
    } else {
        Err(rebinding_conflict(
            "index artifact encryption binding changed before rebinding",
        ))
    }
}

pub(super) fn valid_encryption_binding(binding: &GenerationArtifactEncryption) -> bool {
    matches!(
        binding.format_version,
        LEGACY_FORMAT_VERSION | REVISION_FORMAT_VERSION
    ) && valid_digest(&binding.encrypted_manifest_digest)
}

fn valid_digest(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn invalid_rebinding(message: &str) -> StableError {
    StableError::new("INVALID_INDEX_ARTIFACT_REBINDING", message)
}

fn rebinding_conflict(message: &str) -> StableError {
    StableError::new("INDEX_ARTIFACT_REBIND_CONFLICT", message)
}

#[cfg(test)]
mod tests;
