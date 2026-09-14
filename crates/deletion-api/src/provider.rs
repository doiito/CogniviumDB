//! Trusted physical-proof provider boundary.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_types::ProviderId;

use super::{
    DeletionDomain, DeletionObligationState, DeletionProof, DeletionProofKind, DeletionRecord,
    validate_proof,
};

#[derive(Debug, Clone, Copy)]
pub struct DeletionProofRequest<'a> {
    pub record: &'a DeletionRecord,
    pub authority_head: u64,
    pub deadline: Deadline,
    pub max_candidates: u64,
    pub max_logical_read_bytes: u64,
    pub max_backend_read_calls: u64,
}

impl DeletionProofRequest<'_> {
    fn validate(&self, domain: DeletionDomain) -> Result<()> {
        self.record.validate()?;
        let obligation = self
            .record
            .obligations
            .iter()
            .find(|obligation| obligation.domain == domain)
            .ok_or_else(|| invalid_request("requested deletion domain is missing"))?;
        if !domain.is_physical()
            || obligation.state != DeletionObligationState::Pending
            || obligation.proof.is_some()
            || self.record.hold.is_some()
            || self.authority_head < self.record.revision_commit_seq
            || self.max_candidates == 0
            || self.max_logical_read_bytes == 0
            || self.max_backend_read_calls == 0
        {
            return Err(invalid_request(
                "deletion proof request is not eligible or has invalid limits",
            ));
        }
        self.deadline.check()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeletionProofReceipt {
    pub examined_candidates: u64,
    pub logical_read_bytes: u64,
    pub backend_read_calls: u64,
    /// `None` means that no trustworthy leaf-device counter was available.
    pub physical_read_bytes: Option<u64>,
    /// `Some(0)` is a measured zero and is distinct from an unavailable counter.
    pub physical_read_operations: Option<u64>,
    pub elapsed_micros: u64,
}

impl DeletionProofReceipt {
    fn validate(&self, request: &DeletionProofRequest<'_>) -> Result<()> {
        if self.examined_candidates > request.max_candidates
            || self.logical_read_bytes > request.max_logical_read_bytes
            || self.backend_read_calls > request.max_backend_read_calls
        {
            return Err(limit("deletion proof provider exceeded its work budget"));
        }
        if self.physical_read_bytes.is_some() != self.physical_read_operations.is_some() {
            return Err(invalid_evidence(
                "physical deletion proof counters must be jointly known or unknown",
            ));
        }
        Ok(())
    }
}

/// Candidate evidence returned by trusted in-process provider code. The
/// registry still treats every field as unverified until all bindings pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionProofEvidence {
    pub deletion_id: String,
    pub target_digest: Digest,
    pub proof: DeletionProof,
    pub receipt: DeletionProofReceipt,
}

pub trait DeletionProofProvider: Send + Sync + std::fmt::Debug {
    fn provider_id(&self) -> ProviderId;
    fn domain(&self) -> DeletionDomain;
    fn proof_kind(&self) -> DeletionProofKind;
    fn verify(&self, request: &DeletionProofRequest<'_>) -> Result<DeletionProofEvidence>;
}

/// Token whose fields can only be constructed after registry verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDeletionProof {
    domain: DeletionDomain,
    authority_head: u64,
    deletion_id: String,
    target_digest: Digest,
    proof: DeletionProof,
    receipt: DeletionProofReceipt,
}

impl VerifiedDeletionProof {
    pub const fn domain(&self) -> DeletionDomain {
        self.domain
    }

    pub const fn authority_head(&self) -> u64 {
        self.authority_head
    }

    pub fn deletion_id(&self) -> &str {
        &self.deletion_id
    }

    pub fn target_digest(&self) -> &Digest {
        &self.target_digest
    }

    pub fn proof(&self) -> &DeletionProof {
        &self.proof
    }

    pub const fn receipt(&self) -> DeletionProofReceipt {
        self.receipt
    }

    pub fn into_proof(self) -> DeletionProof {
        self.proof
    }
}

#[derive(Default)]
pub struct DeletionProofRegistry {
    providers: RwLock<BTreeMap<(DeletionDomain, ProviderId), Arc<dyn DeletionProofProvider>>>,
}

impl std::fmt::Debug for DeletionProofRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.providers.read().map_or(0, |providers| providers.len());
        formatter
            .debug_struct("DeletionProofRegistry")
            .field("provider_count", &count)
            .finish()
    }
}

impl DeletionProofRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers trusted in-process code. Applications must not expose this
    /// operation through an untrusted network or plugin boundary.
    pub fn register(&self, provider: Arc<dyn DeletionProofProvider>) -> Result<()> {
        let domain = provider.domain();
        let id = provider.provider_id();
        if !domain.is_physical()
            || provider.proof_kind() != domain.proof_kind()
            || id.as_str().trim() != id.as_str()
            || id.as_str().len() > 256
        {
            return Err(StableError::new(
                "INVALID_DELETION_PROVIDER",
                "deletion proof provider identity, domain, or proof kind is invalid",
            ));
        }
        let mut providers = self.providers.write().map_err(|_| lock_error())?;
        let key = (domain, id);
        if providers.contains_key(&key) {
            return Err(StableError::new(
                "DUPLICATE_DELETION_PROVIDER",
                "deletion proof provider is already registered",
            ));
        }
        providers.insert(key, provider);
        Ok(())
    }

    pub fn provider_ids(&self, domain: DeletionDomain) -> Result<Vec<ProviderId>> {
        Ok(self
            .providers
            .read()
            .map_err(|_| lock_error())?
            .keys()
            .filter(|(registered, _)| *registered == domain)
            .map(|(_, id)| id.clone())
            .collect())
    }

    pub fn verify(
        &self,
        domain: DeletionDomain,
        provider_id: &ProviderId,
        request: &DeletionProofRequest<'_>,
    ) -> Result<VerifiedDeletionProof> {
        request.validate(domain)?;
        let provider = self
            .providers
            .read()
            .map_err(|_| lock_error())?
            .get(&(domain, provider_id.clone()))
            .cloned()
            .ok_or_else(|| {
                StableError::new(
                    "DELETION_PROVIDER_UNAVAILABLE",
                    "requested deletion proof provider is not registered",
                )
            })?;
        if provider.domain() != domain
            || provider.provider_id() != *provider_id
            || provider.proof_kind() != domain.proof_kind()
        {
            return Err(invalid_evidence(
                "registered deletion proof provider changed its identity",
            ));
        }
        request.deadline.check()?;
        let evidence = provider.verify(request)?;
        request.deadline.check()?;
        evidence.receipt.validate(request)?;
        validate_proof(&request.record.intent, domain, &evidence.proof)?;
        if evidence.deletion_id != request.record.deletion_id
            || evidence.target_digest != request.record.intent.targets.digest
            || evidence.proof.provider != provider_id.as_str()
            || evidence.proof.kind != provider.proof_kind()
            || evidence.proof.through_commit_seq > request.authority_head
        {
            return Err(invalid_evidence(
                "deletion proof evidence is not bound to the fixed request",
            ));
        }
        Ok(VerifiedDeletionProof {
            domain,
            authority_head: request.authority_head,
            deletion_id: evidence.deletion_id,
            target_digest: evidence.target_digest,
            proof: evidence.proof,
            receipt: evidence.receipt,
        })
    }
}

fn invalid_request(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_DELETION_PROOF_REQUEST", message)
}

fn invalid_evidence(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_DELETION_PROVIDER_EVIDENCE", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError {
        code: "DELETION_PROOF_LIMIT".into(),
        message: message.into(),
        retryable: true,
    }
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "deletion proof registry lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{
        DeletionArtifactIdentity, DeletionHold, DeletionTargetKind, DeletionTargetRef,
        acknowledge_domain, initial_retention_record, summarize_targets,
    };

    #[derive(Debug, Clone, Copy)]
    enum Fault {
        None,
        DeletionId,
        TargetDigest,
        Provider,
        Future,
        WorkLimit,
        PhysicalShape,
    }

    #[derive(Debug)]
    struct StubProvider {
        id: ProviderId,
        domain: DeletionDomain,
        kind: DeletionProofKind,
        fault: Fault,
    }

    impl StubProvider {
        fn new(id: &str, domain: DeletionDomain, fault: Fault) -> Self {
            Self {
                id: ProviderId::parse(id).unwrap(),
                domain,
                kind: domain.proof_kind(),
                fault,
            }
        }
    }

    impl DeletionProofProvider for StubProvider {
        fn provider_id(&self) -> ProviderId {
            self.id.clone()
        }

        fn domain(&self) -> DeletionDomain {
            self.domain
        }

        fn proof_kind(&self) -> DeletionProofKind {
            self.kind
        }

        fn verify(&self, request: &DeletionProofRequest<'_>) -> Result<DeletionProofEvidence> {
            let mut evidence = DeletionProofEvidence {
                deletion_id: request.record.deletion_id.clone(),
                target_digest: request.record.intent.targets.digest.clone(),
                proof: DeletionProof {
                    kind: self.kind,
                    through_commit_seq: request.authority_head,
                    provider: self.id.as_str().into(),
                    digest: Digest::blake3(b"verified backend inventory"),
                },
                receipt: DeletionProofReceipt {
                    examined_candidates: 1,
                    logical_read_bytes: 32,
                    backend_read_calls: 1,
                    physical_read_bytes: Some(0),
                    physical_read_operations: Some(0),
                    elapsed_micros: 7,
                },
            };
            match self.fault {
                Fault::None => {}
                Fault::DeletionId => evidence.deletion_id.push_str("-forged"),
                Fault::TargetDigest => evidence.target_digest = Digest::blake3(b"forged"),
                Fault::Provider => evidence.proof.provider = "forged.provider".into(),
                Fault::Future => {
                    evidence.proof.through_commit_seq = request.authority_head + 1;
                }
                Fault::WorkLimit => evidence.receipt.backend_read_calls = u64::MAX,
                Fault::PhysicalShape => evidence.receipt.physical_read_operations = None,
            }
            Ok(evidence)
        }
    }

    fn record() -> DeletionRecord {
        initial_retention_record(
            "tenant-a",
            7,
            DeletionArtifactIdentity {
                artifact_id: "artifact-a".into(),
                artifact_version: 2,
                artifact_system_from: 3,
                retention_until: 100,
                retention_class: "standard".into(),
            },
            summarize_targets(
                "tenant-a",
                [DeletionTargetRef {
                    kind: DeletionTargetKind::Artifact,
                    tenant_id: "tenant-a",
                    id: "artifact-a",
                    version: 2,
                    system_from: 3,
                }],
            )
            .unwrap(),
        )
        .unwrap()
    }

    fn request(record: &DeletionRecord) -> DeletionProofRequest<'_> {
        DeletionProofRequest {
            record,
            authority_head: 9,
            deadline: Deadline::after(Duration::from_secs(1)),
            max_candidates: 8,
            max_logical_read_bytes: 4_096,
            max_backend_read_calls: 8,
        }
    }

    #[test]
    fn registry_routes_and_seals_fully_bound_evidence() {
        let registry = DeletionProofRegistry::new();
        let id = ProviderId::parse("cache.epoch.v1").unwrap();
        registry
            .register(Arc::new(StubProvider::new(
                id.as_str(),
                DeletionDomain::Cache,
                Fault::None,
            )))
            .unwrap();
        let record = record();
        let verified = registry
            .verify(DeletionDomain::Cache, &id, &request(&record))
            .unwrap();
        assert_eq!(verified.domain(), DeletionDomain::Cache);
        assert_eq!(verified.authority_head(), 9);
        assert_eq!(verified.deletion_id(), record.deletion_id);
        assert_eq!(verified.target_digest(), &record.intent.targets.digest);
        assert_eq!(verified.proof().provider, id.as_str());
        assert_eq!(verified.proof().through_commit_seq, 9);
        assert_eq!(verified.receipt().physical_read_bytes, Some(0));
        assert_eq!(
            registry.provider_ids(DeletionDomain::Cache).unwrap(),
            vec![id]
        );
    }

    #[test]
    fn registry_rejects_invalid_duplicate_and_logical_providers() {
        let registry = DeletionProofRegistry::new();
        let provider = Arc::new(StubProvider::new(
            "cache.epoch.v1",
            DeletionDomain::Cache,
            Fault::None,
        ));
        registry.register(provider.clone()).unwrap();
        assert_eq!(
            registry.register(provider).unwrap_err().code,
            "DUPLICATE_DELETION_PROVIDER"
        );

        let mut wrong_kind =
            StubProvider::new("cache.wrong-kind.v1", DeletionDomain::Cache, Fault::None);
        wrong_kind.kind = DeletionProofKind::LeaseFloor;
        assert_eq!(
            registry.register(Arc::new(wrong_kind)).unwrap_err().code,
            "INVALID_DELETION_PROVIDER"
        );
        assert_eq!(
            registry
                .register(Arc::new(StubProvider::new(
                    "logical.forbidden.v1",
                    DeletionDomain::LogicalVisibility,
                    Fault::None,
                )))
                .unwrap_err()
                .code,
            "INVALID_DELETION_PROVIDER"
        );
    }

    #[test]
    fn registry_rejects_every_unbound_or_over_budget_evidence() {
        for fault in [
            Fault::DeletionId,
            Fault::TargetDigest,
            Fault::Provider,
            Fault::Future,
            Fault::WorkLimit,
            Fault::PhysicalShape,
        ] {
            let registry = DeletionProofRegistry::new();
            let id = ProviderId::parse("cache.epoch.v1").unwrap();
            registry
                .register(Arc::new(StubProvider::new(
                    id.as_str(),
                    DeletionDomain::Cache,
                    fault,
                )))
                .unwrap();
            let record = record();
            assert!(
                registry
                    .verify(DeletionDomain::Cache, &id, &request(&record))
                    .is_err(),
                "fault {fault:?} must fail closed"
            );
        }
    }

    #[test]
    fn request_rejects_hold_acknowledged_logical_deadline_and_zero_limits() {
        let registry = DeletionProofRegistry::new();
        let id = ProviderId::parse("cache.epoch.v1").unwrap();
        registry
            .register(Arc::new(StubProvider::new(
                id.as_str(),
                DeletionDomain::Cache,
                Fault::None,
            )))
            .unwrap();

        let mut held = record();
        held.hold = Some(DeletionHold {
            source: "legal-hold:test".into(),
            established_at: 8,
            reason_digest: Digest::blake3(b"hold"),
        });
        assert!(
            registry
                .verify(DeletionDomain::Cache, &id, &request(&held))
                .is_err()
        );

        let acknowledged = acknowledge_domain(
            &record(),
            8,
            DeletionDomain::Cache,
            DeletionProof {
                kind: DeletionProofKind::CacheEpoch,
                through_commit_seq: 8,
                provider: "cache.epoch.v1".into(),
                digest: Digest::blake3(b"cache"),
            },
        )
        .unwrap();
        assert!(
            registry
                .verify(DeletionDomain::Cache, &id, &request(&acknowledged))
                .is_err()
        );
        assert!(
            registry
                .verify(DeletionDomain::LogicalVisibility, &id, &request(&record()))
                .is_err()
        );

        let current = record();
        let mut expired = request(&current);
        expired.deadline = Deadline::after(Duration::ZERO);
        assert_eq!(
            registry
                .verify(DeletionDomain::Cache, &id, &expired)
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        let mut zero = request(&current);
        zero.max_backend_read_calls = 0;
        assert_eq!(
            registry
                .verify(DeletionDomain::Cache, &id, &zero)
                .unwrap_err()
                .code,
            "INVALID_DELETION_PROOF_REQUEST"
        );
    }
}
