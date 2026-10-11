//! Acquired identity-bound reclamation protection, not a reference-count check.
use cognivium_common::{Digest, Result};

use crate::{ArtifactKey, ArtifactQuarantineReceipt};

/// Instantaneous advisory observation, never a retained reclamation claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactReclamationAvailability {
    Available,
    Busy,
}

/// The adapter must hold actual exclusive physical protection until this owner
/// is dropped or consumed. Identity binding is not a current payload scrub.
/// Consumers acquire the entire batch before WAL and consume only after a
/// known successful durable logical transition. Errors/uncertainty drop it.
pub trait ArtifactReclamationClaim: std::fmt::Debug + Send {
    fn key(&self) -> &ArtifactKey;
    fn manifest_digest(&self) -> &Digest;
    fn reserved_memory_bytes(&self) -> usize;

    /// Moves the protected artifact, without reacquiring its own lock. A
    /// receipt proves quarantine bytes, never physical purge/free disk space.
    fn quarantine(self: Box<Self>, reason: &str) -> Result<ArtifactQuarantineReceipt>;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cognivium_common::{Deadline, ResourceBudget, StableError};
    use cognivium_types::{Generation, IndexId};

    use super::*;
    use crate::{
        ArtifactManifest, ArtifactManifestSeed, ArtifactSnapshot, ArtifactStore,
        ArtifactSweepReport,
    };

    #[derive(Debug)]
    struct LegacyAdapter;

    #[derive(Debug)]
    struct UncalledProducer;

    impl crate::ArtifactWorkspaceProducer for UncalledProducer {
        fn plan(&self) -> crate::ArtifactWorkspacePlan {
            unreachable!("unsupported adapter must not invoke producer")
        }

        fn produce(
            self: Box<Self>,
            _: &mut dyn crate::ArtifactBuildWorkspace,
        ) -> Result<crate::ArtifactWorkspaceBuildOutput> {
            unreachable!("unsupported adapter must not invoke producer")
        }
    }

    #[test]
    fn legacy_workspace_sync_refuses_without_fallback_producer_or_memory_charge() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let plan = crate::ArtifactWorkspacePlan {
            maximum_scratch_bytes: 0,
            maximum_scratch_entries: 0,
            maximum_workspace_bytes: 16,
            maximum_final_bytes: 16,
            final_file_count: 2,
        };
        assert_eq!(
            adapter
                .workspace_sync_memory_bytes(plan, 4)
                .unwrap_err()
                .code,
            "ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED"
        );
        let seed = ArtifactManifestSeed {
            format: crate::FormatVersion { major: 1, minor: 3 },
            key: ArtifactKey {
                index_id: IndexId::parse("legacy").unwrap(),
                generation: Generation(1),
            },
            provider: cognivium_types::ProviderId::parse("legacy").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: crate::IndexWatermark {
                base_seq: cognivium_types::CommitSeq(1),
                delta_seq: cognivium_types::CommitSeq(1),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        };
        let memory = cognivium_common::SharedMemoryBudget::new(1);
        assert_eq!(
            adapter
                .publish_workspace_with_sync(seed, Box::new(UncalledProducer), &memory, 4)
                .unwrap_err()
                .code,
            "ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(memory.usage().peak, 0);
    }

    impl ArtifactStore for LegacyAdapter {
        fn publish(
            &self,
            _: ArtifactManifestSeed,
            _: BTreeMap<String, Vec<u8>>,
        ) -> Result<ArtifactManifest> {
            unreachable!("legacy publication is out of scope")
        }
        fn open(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactSnapshot> {
            unreachable!("legacy read must not authorize deletion")
        }
        fn contains(&self, _: &ArtifactKey) -> Result<bool> {
            Ok(true)
        }
        fn quarantine(&self, _: &ArtifactKey, _: &str) -> Result<ArtifactQuarantineReceipt> {
            unreachable!("unsupported claim must never quarantine")
        }
        fn sweep_quarantine(&self, _: u64, _: u32) -> Result<ArtifactSweepReport> {
            Err(StableError::new("UNSUPPORTED", "legacy adapter"))
        }
    }

    #[test]
    fn legacy_adapter_refuses_readonly_probe_without_work_or_claim() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let key = ArtifactKey {
            index_id: IndexId::parse("legacy").unwrap(),
            generation: Generation(1),
        };
        let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
        assert_eq!(
            adapter
                .probe_reclamation(&key, &Digest::blake3(b"bound"), &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_RECLAMATION_PROBE_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
    }

    #[test]
    fn legacy_adapter_cannot_fake_a_bound_claim_or_consume_request_budget() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let key = ArtifactKey {
            index_id: IndexId::parse("legacy").unwrap(),
            generation: Generation(1),
        };
        let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
        assert_eq!(
            adapter
                .claim_reclamation(&key, &Digest::blake3(b"bound"), &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_RECLAMATION_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
        assert_eq!(
            adapter
                .begin_reclamation_recovery(&mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_RECLAMATION_RECOVERY_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
        assert_eq!(
            adapter
                .begin_quarantine_sweep(42, 1, &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_QUARANTINE_SWEEP_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
    }

    #[test]
    fn legacy_adapter_cannot_recover_interrupted_publication_or_consume_budget() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let seed = ArtifactManifestSeed {
            format: crate::FormatVersion { major: 1, minor: 0 },
            key: ArtifactKey {
                index_id: IndexId::parse("legacy").unwrap(),
                generation: Generation(1),
            },
            provider: cognivium_types::ProviderId::parse("legacy").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: crate::IndexWatermark {
                base_seq: cognivium_types::CommitSeq(1),
                delta_seq: cognivium_types::CommitSeq(1),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        };
        let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
        assert_eq!(
            adapter
                .claim_interrupted_publication(&seed, &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_PUBLICATION_RECOVERY_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
    }

    #[test]
    fn legacy_adapter_cannot_fallback_to_an_owned_sweep_or_consume_budget() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
        assert_eq!(
            adapter
                .begin_owned_quarantine_sweep(42, 1, &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_OWNED_QUARANTINE_SWEEP_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
    }

    #[test]
    fn legacy_adapter_cannot_fallback_to_a_background_cycle_or_consume_budget() {
        let adapter: &dyn ArtifactStore = &LegacyAdapter;
        let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
        assert_eq!(
            adapter
                .begin_background_quarantine_sweep(42, 1, &mut budget)
                .unwrap_err()
                .code,
            "ARTIFACT_BACKGROUND_QUARANTINE_SWEEP_UNSUPPORTED"
        );
        assert_eq!(budget.remaining_candidates(), 1);
        assert_eq!(budget.remaining_io_bytes(), 64);
    }
}
