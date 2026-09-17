use std::{fmt::Debug, path::Path};

use cognivium_common::{Deadline, Digest, Result, StableError};
use serde::{Deserialize, Serialize};

use crate::{ReplicaGenerationManifest, error, generation_manifest::validate_digest};

pub const GENERATION_REPAIR_SEMANTIC_VERSION: u16 = 2;
pub(super) const MAXIMUM_SEMANTIC_IDENTITY_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairSemanticLimits {
    pub maximum_resident_bytes: u64,
    pub maximum_logical_read_bytes: u64,
    pub maximum_backend_read_bytes: u64,
    pub maximum_metadata_operations: u64,
    pub maximum_elapsed_micros: u64,
}

impl GenerationRepairSemanticLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_resident_bytes == 0
            || self.maximum_logical_read_bytes == 0
            || self.maximum_backend_read_bytes == 0
            || self.maximum_metadata_operations == 0
            || self.maximum_elapsed_micros == 0
        {
            return Err(invalid("repair semantic limits must all be nonzero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairSemanticProfile {
    pub format_version: u16,
    pub profile_id: String,
    pub limits: GenerationRepairSemanticLimits,
    pub profile_digest: Digest,
}

impl GenerationRepairSemanticProfile {
    pub fn new(
        profile_id: impl Into<String>,
        limits: GenerationRepairSemanticLimits,
    ) -> Result<Self> {
        let mut profile = Self {
            format_version: GENERATION_REPAIR_SEMANTIC_VERSION,
            profile_id: profile_id.into(),
            limits: limits.validate()?,
            profile_digest: Digest::blake3(b"pending-repair-semantic-profile"),
        };
        profile.validate_identity()?;
        profile.profile_digest = profile.canonical_digest();
        Ok(profile)
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_identity()?;
        validate_digest(&self.profile_digest, "repair semantic profile").map_err(map_invalid)?;
        if self.profile_digest != self.canonical_digest() {
            return Err(invalid("repair semantic profile digest differs"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-semantic-profile-v2\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_bytes(&mut hasher, self.profile_id.as_bytes());
        update_limits(&mut hasher, self.limits);
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_identity(&self) -> Result<()> {
        if self.format_version != GENERATION_REPAIR_SEMANTIC_VERSION
            || !valid_identity(&self.profile_id)
        {
            return Err(invalid("repair semantic profile identity is invalid"));
        }
        self.limits.validate()?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct GenerationRepairSemanticRequest<'a> {
    pub candidate_root: &'a Path,
    pub source_manifest: &'a ReplicaGenerationManifest,
    pub execution_digest: &'a Digest,
    pub profile: &'a GenerationRepairSemanticProfile,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairSemanticReceipt {
    pub format_version: u16,
    pub profile_id: String,
    pub execution_digest: Digest,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub database_format: String,
    pub authority_digest: Digest,
    pub resident_bytes: u64,
    pub logical_read_bytes: u64,
    pub backend_read_bytes: u64,
    pub metadata_operations: u64,
    pub elapsed_micros: u64,
    pub receipt_digest: Digest,
}

impl GenerationRepairSemanticReceipt {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        request: &GenerationRepairSemanticRequest<'_>,
        database_format: impl Into<String>,
        authority_digest: Digest,
        resident_bytes: u64,
        logical_read_bytes: u64,
        backend_read_bytes: u64,
        metadata_operations: u64,
        elapsed_micros: u64,
    ) -> Result<Self> {
        let mut receipt = Self {
            format_version: GENERATION_REPAIR_SEMANTIC_VERSION,
            profile_id: request.profile.profile_id.clone(),
            execution_digest: request.execution_digest.clone(),
            generation_digest: request.source_manifest.generation_digest.clone(),
            receiver_state_digest: request.source_manifest.receiver_state_digest.clone(),
            database_format: database_format.into(),
            authority_digest,
            resident_bytes,
            logical_read_bytes,
            backend_read_bytes,
            metadata_operations,
            elapsed_micros,
            receipt_digest: Digest::blake3(b"pending-repair-semantic-receipt"),
        };
        receipt.validate_identity(request)?;
        receipt.receipt_digest = receipt.canonical_digest();
        Ok(receipt)
    }

    pub fn validate_against(&self, request: &GenerationRepairSemanticRequest<'_>) -> Result<()> {
        self.validate_identity(request)?;
        validate_digest(&self.receipt_digest, "repair semantic receipt").map_err(map_invalid)?;
        if self.receipt_digest != self.canonical_digest() {
            return Err(invalid("repair semantic receipt digest differs"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-semantic-receipt-v2\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_bytes(&mut hasher, self.profile_id.as_bytes());
        for digest in [
            &self.execution_digest,
            &self.generation_digest,
            &self.receiver_state_digest,
        ] {
            update_digest(&mut hasher, digest);
        }
        update_bytes(&mut hasher, self.database_format.as_bytes());
        update_digest(&mut hasher, &self.authority_digest);
        for value in [
            self.resident_bytes,
            self.logical_read_bytes,
            self.backend_read_bytes,
            self.metadata_operations,
            self.elapsed_micros,
        ] {
            hasher.update(&value.to_be_bytes());
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_identity(&self, request: &GenerationRepairSemanticRequest<'_>) -> Result<()> {
        request.deadline.check()?;
        request.profile.validate()?;
        request.source_manifest.validate()?;
        for (digest, label) in [
            (&self.execution_digest, "repair semantic execution"),
            (&self.generation_digest, "repair semantic generation"),
            (&self.receiver_state_digest, "repair semantic receiver"),
            (&self.authority_digest, "repair semantic authority"),
        ] {
            validate_digest(digest, label).map_err(map_invalid)?;
        }
        if self.format_version != GENERATION_REPAIR_SEMANTIC_VERSION
            || self.profile_id != request.profile.profile_id
            || self.execution_digest != *request.execution_digest
            || self.generation_digest != request.source_manifest.generation_digest
            || self.receiver_state_digest != request.source_manifest.receiver_state_digest
            || !valid_identity(&self.database_format)
        {
            return Err(invalid("repair semantic receipt identity is invalid"));
        }
        let limits = request.profile.limits;
        if self.resident_bytes > limits.maximum_resident_bytes
            || self.logical_read_bytes > limits.maximum_logical_read_bytes
            || self.backend_read_bytes > limits.maximum_backend_read_bytes
            || self.metadata_operations > limits.maximum_metadata_operations
            || self.elapsed_micros > limits.maximum_elapsed_micros
        {
            return Err(limit("repair semantic receipt exceeds its admitted limits"));
        }
        Ok(())
    }
}

pub trait GenerationRepairSemanticVerifier: Send + Sync + Debug {
    fn profile(&self) -> Result<GenerationRepairSemanticProfile>;

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> Result<GenerationRepairSemanticReceipt>;
}

pub fn verify_repair_semantics(
    verifier: &dyn GenerationRepairSemanticVerifier,
    request: &GenerationRepairSemanticRequest<'_>,
) -> Result<GenerationRepairSemanticReceipt> {
    request.deadline.check()?;
    let actual_profile = verifier.profile()?;
    actual_profile.validate()?;
    if actual_profile != *request.profile {
        return Err(conflict(
            "repair semantic verifier profile differs from admission",
        ));
    }
    let receipt = verifier.verify(request)?;
    request.deadline.check()?;
    receipt.validate_against(request)?;
    Ok(receipt)
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAXIMUM_SEMANTIC_IDENTITY_BYTES
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'/' | b':' | b'-')
        })
}

fn update_limits(hasher: &mut blake3::Hasher, limits: GenerationRepairSemanticLimits) {
    for value in [
        limits.maximum_resident_bytes,
        limits.maximum_logical_read_bytes,
        limits.maximum_backend_read_bytes,
        limits.maximum_metadata_operations,
        limits.maximum_elapsed_micros,
    ] {
        hasher.update(&value.to_be_bytes());
    }
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!("repair semantic digest is invalid: {value}"))
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SEMANTIC_INVALID", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SEMANTIC_LIMIT", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SEMANTIC_CONFLICT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> GenerationRepairSemanticLimits {
        GenerationRepairSemanticLimits {
            maximum_resident_bytes: 50,
            maximum_logical_read_bytes: 100,
            maximum_backend_read_bytes: 200,
            maximum_metadata_operations: 30,
            maximum_elapsed_micros: 400,
        }
    }

    #[test]
    fn profile_digest_is_stable_and_every_limit_is_bound() {
        let profile = GenerationRepairSemanticProfile::new("engine-v1", limits()).unwrap();
        assert_eq!(
            profile.profile_digest.value,
            "c6ce14d45f11e38f04814f187255150718917e7873b45a19506ba9f456b02d3d"
        );
        profile.validate().unwrap();
        for field in 0..5 {
            let mut changed = profile.clone();
            match field {
                0 => changed.limits.maximum_resident_bytes += 1,
                1 => changed.limits.maximum_logical_read_bytes += 1,
                2 => changed.limits.maximum_backend_read_bytes += 1,
                3 => changed.limits.maximum_metadata_operations += 1,
                _ => changed.limits.maximum_elapsed_micros += 1,
            }
            assert!(changed.validate().is_err());
        }
    }

    fn assert_object_safe(_: &dyn GenerationRepairSemanticVerifier) {}

    #[derive(Debug)]
    struct CompileOnlyVerifier;

    impl GenerationRepairSemanticVerifier for CompileOnlyVerifier {
        fn profile(&self) -> Result<GenerationRepairSemanticProfile> {
            GenerationRepairSemanticProfile::new("compile-only", limits())
        }

        fn verify(
            &self,
            _request: &GenerationRepairSemanticRequest<'_>,
        ) -> Result<GenerationRepairSemanticReceipt> {
            Err(conflict("compile-only verifier must not execute"))
        }
    }

    #[test]
    fn verifier_contract_is_object_safe() {
        assert_object_safe(&CompileOnlyVerifier);

        let fixture = crate::generation_repair_tests::fixture();
        let admitted = GenerationRepairSemanticProfile::new("engine-v1", limits()).unwrap();
        let execution = Digest::blake3(b"semantic-profile-mismatch");
        let request = GenerationRepairSemanticRequest {
            candidate_root: Path::new("candidate"),
            source_manifest: &fixture.source,
            execution_digest: &execution,
            profile: &admitted,
            deadline: Deadline::after(std::time::Duration::from_secs(1)),
        };
        assert_eq!(
            verify_repair_semantics(&CompileOnlyVerifier, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_CONFLICT"
        );
    }

    #[test]
    fn receipt_digest_is_stable_and_limits_fail_closed() {
        let fixture = crate::generation_repair_tests::fixture();
        let profile = GenerationRepairSemanticProfile::new("engine-v1", limits()).unwrap();
        let execution = Digest::blake3(b"semantic-execution");
        let request = GenerationRepairSemanticRequest {
            candidate_root: Path::new("candidate"),
            source_manifest: &fixture.source,
            execution_digest: &execution,
            profile: &profile,
            deadline: Deadline::after(std::time::Duration::from_secs(1)),
        };
        let receipt = GenerationRepairSemanticReceipt::new(
            &request,
            "database-v1",
            Digest::blake3(b"semantic-authority"),
            40,
            80,
            160,
            20,
            300,
        )
        .unwrap();
        assert_eq!(
            receipt.receipt_digest.value,
            "f9af07a505b6cff916b9b8cda26fe4a93994b91d6ca85a529e9c371390098ba1"
        );
        receipt.validate_against(&request).unwrap();

        let mut over = receipt.clone();
        over.backend_read_bytes = 201;
        over.receipt_digest = over.canonical_digest();
        assert_eq!(
            over.validate_against(&request).unwrap_err().code,
            "REPLICA_REPAIR_SEMANTIC_LIMIT"
        );
        let mut over_resident = receipt.clone();
        over_resident.resident_bytes = 51;
        over_resident.receipt_digest = over_resident.canonical_digest();
        assert_eq!(
            over_resident.validate_against(&request).unwrap_err().code,
            "REPLICA_REPAIR_SEMANTIC_LIMIT"
        );
        let mut rebound = receipt;
        rebound.generation_digest = Digest::blake3(b"another-generation");
        rebound.receipt_digest = rebound.canonical_digest();
        assert_eq!(
            rebound.validate_against(&request).unwrap_err().code,
            "REPLICA_REPAIR_SEMANTIC_INVALID"
        );
    }
}
