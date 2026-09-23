use std::{fmt::Debug, path::Path};

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use serde::{Deserialize, Serialize};

use crate::{ReplicaGenerationManifest, error, generation_manifest::validate_digest};

pub const GENERATION_REPAIR_SEMANTIC_VERSION: u16 = 2;
pub const GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION: u16 = 3;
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
    /// Live verifier execution requires a parent-prepaid semantic memory capability.
    pub memory: &'a SharedMemoryBudget,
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
    #[serde(default)]
    pub bootstrap_metadata_operations: u64,
    #[serde(default)]
    pub resolver_bootstrap_complete: bool,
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
        bootstrap_metadata_operations: u64,
        resolver_bootstrap_complete: bool,
        elapsed_micros: u64,
    ) -> Result<Self> {
        let mut receipt = Self {
            format_version: GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION,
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
            bootstrap_metadata_operations,
            resolver_bootstrap_complete,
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
        if self.format_version == GENERATION_REPAIR_SEMANTIC_VERSION {
            hasher.update(b"cognivium-generation-repair-semantic-receipt-v2\0");
        } else {
            hasher.update(b"cognivium-generation-repair-semantic-receipt-v3\0");
        }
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
        let values = [
            self.resident_bytes,
            self.logical_read_bytes,
            self.backend_read_bytes,
            self.metadata_operations,
        ];
        for value in values {
            hasher.update(&value.to_be_bytes());
        }
        if self.format_version >= GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION {
            hasher.update(&self.bootstrap_metadata_operations.to_be_bytes());
            hasher.update(&[u8::from(self.resolver_bootstrap_complete)]);
        }
        hasher.update(&self.elapsed_micros.to_be_bytes());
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
        if !matches!(
            self.format_version,
            GENERATION_REPAIR_SEMANTIC_VERSION | GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION
        ) || self.profile_id != request.profile.profile_id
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
            || self.bootstrap_metadata_operations > self.metadata_operations
            || (self.format_version == GENERATION_REPAIR_SEMANTIC_VERSION
                && (self.bootstrap_metadata_operations != 0 || self.resolver_bootstrap_complete))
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
    let memory = request.memory;
    let requested_limit = request.profile.limits.maximum_resident_bytes;
    if u64::try_from(memory.usage().limit).ok() != Some(requested_limit)
        || memory
            .prepaid_capacity()
            .and_then(|funded| u64::try_from(funded).ok())
            != Some(requested_limit)
    {
        return Err(error(
            "REPLICA_REPAIR_SEMANTIC_RESOURCE",
            "repair semantic memory is not bounded by its prepaid profile",
        ));
    }
    // A recovered publication can verify more than one candidate under the
    // same prepaid admission. Keep each receipt's peak local to its call.
    // Atomically fence the entire semantic allowance against another verifier
    // sharing this admission. This is an internal charge to the prepaid
    // subledger, not a second charge to the caller's original parent.
    let invocation_memory = memory
        .reserve(memory.usage().limit)
        .map_err(|cause| {
            error(
                "REPLICA_REPAIR_SEMANTIC_RESOURCE",
                format!("repair semantic allowance is already in use: {cause}"),
            )
        })?
        .into_prepaid_budget();
    let invocation = GenerationRepairSemanticRequest {
        candidate_root: request.candidate_root,
        source_manifest: request.source_manifest,
        execution_digest: request.execution_digest,
        profile: request.profile,
        deadline: request.deadline,
        memory: &invocation_memory,
    };
    let receipt = verifier.verify(&invocation)?;
    request.deadline.check()?;
    let measured = invocation_memory.usage();
    if measured.used != 0 {
        return Err(error(
            "REPLICA_REPAIR_SEMANTIC_RESOURCE",
            "repair semantic verifier retained live memory after its receipt",
        ));
    }
    if receipt.resident_bytes < u64::try_from(measured.peak).unwrap_or(u64::MAX) {
        return Err(error(
            "REPLICA_REPAIR_SEMANTIC_RESOURCE",
            "repair semantic receipt understates measured resident memory",
        ));
    }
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
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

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

    #[derive(Debug)]
    struct MemoryVerifier {
        allocated_bytes: usize,
        reported_bytes: u64,
        calls: AtomicUsize,
        retain: bool,
        live: Mutex<Option<cognivium_common::MemoryReservation>>,
    }

    impl GenerationRepairSemanticVerifier for MemoryVerifier {
        fn profile(&self) -> Result<GenerationRepairSemanticProfile> {
            GenerationRepairSemanticProfile::new("engine-v1", limits())
        }

        fn verify(
            &self,
            request: &GenerationRepairSemanticRequest<'_>,
        ) -> Result<GenerationRepairSemanticReceipt> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let held = request.memory.reserve(self.allocated_bytes)?;
            if self.retain {
                *self.live.lock().expect("test verifier lock") = Some(held);
            }
            GenerationRepairSemanticReceipt::new(
                request,
                "database-v1",
                Digest::blake3(b"measured-memory-authority"),
                self.reported_bytes,
                0,
                0,
                0,
                0,
                false,
                0,
            )
        }
    }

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
        let memory = SharedMemoryBudget::new(50);
        let request = GenerationRepairSemanticRequest {
            candidate_root: Path::new("candidate"),
            source_manifest: &fixture.source,
            execution_digest: &execution,
            profile: &admitted,
            deadline: Deadline::after(std::time::Duration::from_secs(1)),
            memory: &memory,
        };
        assert_eq!(
            verify_repair_semantics(&CompileOnlyVerifier, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_CONFLICT"
        );
    }

    #[test]
    fn semantic_verifier_requires_prepaid_parent_and_cannot_understate_peak() {
        let fixture = crate::generation_repair_tests::fixture();
        let profile = GenerationRepairSemanticProfile::new("engine-v1", limits()).unwrap();
        let execution = Digest::blake3(b"semantic-memory-binding");
        let independent = SharedMemoryBudget::new(50);
        let verifier = MemoryVerifier {
            allocated_bytes: 10,
            reported_bytes: 10,
            calls: AtomicUsize::new(0),
            retain: false,
            live: Mutex::new(None),
        };
        let request = GenerationRepairSemanticRequest {
            candidate_root: Path::new("candidate"),
            source_manifest: &fixture.source,
            execution_digest: &execution,
            profile: &profile,
            deadline: Deadline::after(std::time::Duration::from_secs(2)),
            memory: &independent,
        };
        assert_eq!(
            verify_repair_semantics(&verifier, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_RESOURCE"
        );
        assert_eq!(verifier.calls.load(Ordering::Relaxed), 0);

        let underfunded_parent = SharedMemoryBudget::new(1);
        let underfunded_prepaid = underfunded_parent.reserve(1).unwrap().into_prepaid_budget();
        let underfunded_child = underfunded_prepaid.child(50);
        let underfunded_request = GenerationRepairSemanticRequest {
            candidate_root: request.candidate_root,
            source_manifest: request.source_manifest,
            execution_digest: request.execution_digest,
            profile: request.profile,
            deadline: request.deadline,
            memory: &underfunded_child,
        };
        assert_eq!(
            verify_repair_semantics(&verifier, &underfunded_request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_RESOURCE"
        );
        assert_eq!(verifier.calls.load(Ordering::Relaxed), 0);

        let parent = SharedMemoryBudget::new(50);
        let prepaid = parent.reserve(50).unwrap().into_prepaid_budget();
        let semantic = prepaid.child(50);
        let request = GenerationRepairSemanticRequest {
            memory: &semantic,
            ..request
        };
        let competing = semantic.reserve(1).unwrap();
        assert_eq!(
            verify_repair_semantics(&verifier, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_RESOURCE"
        );
        drop(competing);
        let understatement = MemoryVerifier {
            allocated_bytes: 10,
            reported_bytes: 9,
            calls: AtomicUsize::new(0),
            retain: false,
            live: Mutex::new(None),
        };
        assert_eq!(
            verify_repair_semantics(&understatement, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_RESOURCE"
        );
        assert_eq!(understatement.calls.load(Ordering::Relaxed), 1);
        assert_eq!(semantic.usage().peak, 50);
        assert_eq!(parent.usage().used, 50);
        assert_eq!(
            verify_repair_semantics(&verifier, &request)
                .unwrap()
                .resident_bytes,
            10
        );
        let later_smaller_call = MemoryVerifier {
            allocated_bytes: 5,
            reported_bytes: 5,
            calls: AtomicUsize::new(0),
            retain: false,
            live: Mutex::new(None),
        };
        assert!(verify_repair_semantics(&later_smaller_call, &request).is_ok());
        let retained = MemoryVerifier {
            allocated_bytes: 10,
            reported_bytes: 10,
            calls: AtomicUsize::new(0),
            retain: true,
            live: Mutex::new(None),
        };
        assert_eq!(
            verify_repair_semantics(&retained, &request)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_SEMANTIC_RESOURCE"
        );
        assert_eq!(semantic.usage().used, 50);
        drop(retained);
        assert_eq!(semantic.usage().used, 0);
        drop(semantic);
        drop(prepaid);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn receipt_digest_is_stable_and_limits_fail_closed() {
        let fixture = crate::generation_repair_tests::fixture();
        let profile = GenerationRepairSemanticProfile::new("engine-v1", limits()).unwrap();
        let execution = Digest::blake3(b"semantic-execution");
        let memory = SharedMemoryBudget::new(50);
        let request = GenerationRepairSemanticRequest {
            candidate_root: Path::new("candidate"),
            source_manifest: &fixture.source,
            execution_digest: &execution,
            profile: &profile,
            deadline: Deadline::after(std::time::Duration::from_secs(1)),
            memory: &memory,
        };
        let receipt = GenerationRepairSemanticReceipt::new(
            &request,
            "database-v1",
            Digest::blake3(b"semantic-authority"),
            40,
            80,
            160,
            20,
            3,
            true,
            300,
        )
        .unwrap();
        assert_eq!(
            receipt.receipt_digest.value,
            "fadc5a29bb14819edeb529b81316372609de5f2fb030a5e93d2d7366c1179015"
        );
        receipt.validate_against(&request).unwrap();

        let mut legacy = receipt.clone();
        legacy.format_version = GENERATION_REPAIR_SEMANTIC_VERSION;
        legacy.bootstrap_metadata_operations = 0;
        legacy.resolver_bootstrap_complete = false;
        legacy.receipt_digest = legacy.canonical_digest();
        assert_eq!(
            legacy.receipt_digest.value,
            "f9af07a505b6cff916b9b8cda26fe4a93994b91d6ca85a529e9c371390098ba1"
        );
        let mut legacy_json = serde_json::to_value(&legacy).unwrap();
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("bootstrap_metadata_operations");
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("resolver_bootstrap_complete");
        let legacy: GenerationRepairSemanticReceipt = serde_json::from_value(legacy_json).unwrap();
        legacy.validate_against(&request).unwrap();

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
        let mut invalid_bootstrap = receipt.clone();
        invalid_bootstrap.bootstrap_metadata_operations = 21;
        invalid_bootstrap.receipt_digest = invalid_bootstrap.canonical_digest();
        assert_eq!(
            invalid_bootstrap
                .validate_against(&request)
                .unwrap_err()
                .code,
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
