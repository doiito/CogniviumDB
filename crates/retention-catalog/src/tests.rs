use std::collections::BTreeSet;

use cognivium_retention_api::{
    RetentionCapability, RetentionCapabilitySet, RetentionFormatVersion,
};
use cognivium_types::ProviderId;

use super::*;

mod artifact_snapshot;
mod captured_active;
mod continuations;
mod encrypted_binding;
mod failed_discard;
mod generation_match;
mod limits;
mod open_records;
mod page_contracts;
mod pages;
mod reads;
mod reclamation;
mod reclamation_pages;
mod resident_memory;
mod statistics;
mod switch;

fn descriptor(generation: u64, config: &[u8]) -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("builtin.retention.paged").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(generation),
        capabilities: RetentionCapabilitySet {
            capabilities: BTreeSet::from([
                RetentionCapability::DueSchedule,
                RetentionCapability::ArtifactChunkReverseLookup,
                RetentionCapability::ArtifactEvidenceReverseLookup,
                RetentionCapability::EvidenceClaimReverseLookup,
                RetentionCapability::PersistentGeneration,
                RetentionCapability::FullArtifactScrub,
            ]),
        },
        config_digest: Digest::blake3(config),
    }
}

fn ready(generation: u64, target: u64, delta: u64) -> RetentionGenerationRecord {
    let config = br#"{"page_bytes":65536}"#.to_vec();
    let watermark = RetentionWatermark {
        base_seq: CommitSeq(target),
        delta_seq: CommitSeq(delta),
    };
    RetentionGenerationRecord {
        descriptor: descriptor(generation, &config),
        provider_config: config,
        state: RetentionLifecycleState::Ready,
        target_seq: CommitSeq(target),
        watermark,
        artifact: Some(RetentionArtifactBinding {
            encryption: None,
            manifest_digest: Digest::blake3(format!("manifest-{generation}").as_bytes()),
            total_bytes: 4_096,
            verification: RetentionVerificationReport {
                checked_artifacts: 2,
                checked_dependencies: 3,
                checked_pages: 8,
                checked_bytes: 4_096,
                full_artifact: true,
            },
            authority: RetentionAuthorityBinding {
                head: target,
                source_digest: Digest::blake3(format!("authority-{target}").as_bytes()),
            },
            publication_digest: Digest::blake3(format!("publication-{generation}").as_bytes()),
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

fn building(generation: u64, target: u64) -> RetentionGenerationRecord {
    let config = b"{}".to_vec();
    RetentionGenerationRecord {
        descriptor: descriptor(generation, &config),
        provider_config: config,
        state: RetentionLifecycleState::Building,
        target_seq: CommitSeq(target),
        watermark: RetentionWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(0),
        },
        artifact: None,
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

#[test]
fn ready_requires_exact_authority_artifact_and_production_capabilities() {
    let catalog = RetentionCatalog::default();
    let mut invalid = ready(1, 10, 10);
    invalid.artifact.as_mut().unwrap().authority.head = 9;
    assert_eq!(
        catalog.publish_ready(invalid).unwrap_err().code,
        "INVALID_RETENTION_GENERATION"
    );

    let mut invalid = ready(1, 10, 10);
    invalid
        .artifact
        .as_mut()
        .unwrap()
        .verification
        .full_artifact = false;
    assert_eq!(
        catalog.publish_ready(invalid).unwrap_err().code,
        "INVALID_RETENTION_GENERATION"
    );

    let mut invalid = ready(1, 10, 10);
    invalid
        .descriptor
        .capabilities
        .capabilities
        .remove(&RetentionCapability::FullArtifactScrub);
    assert_eq!(
        catalog.publish_ready(invalid).unwrap_err().code,
        "INVALID_RETENTION_GENERATION"
    );

    let valid = ready(1, 10, 10);
    let encoded = serde_json::to_vec(&valid).unwrap();
    assert_eq!(
        serde_json::from_slice::<RetentionGenerationRecord>(&encoded).unwrap(),
        valid
    );
    catalog.publish_ready(valid).unwrap();
}

#[test]
fn empty_generation_requires_real_header_verification_without_fabricated_pages() {
    let catalog = RetentionCatalog::default();
    let mut record = ready(1, 10, 10);
    record.artifact.as_mut().unwrap().verification = RetentionVerificationReport {
        checked_artifacts: 0,
        checked_dependencies: 0,
        checked_pages: 0,
        checked_bytes: 2048,
        full_artifact: true,
    };
    catalog.publish_ready(record).unwrap();
    for case in 0..3 {
        let mut invalid = ready(2, 10, 10);
        let proof = &mut invalid.artifact.as_mut().unwrap().verification;
        match case {
            0 => proof.checked_pages = 0,
            1 => proof.checked_bytes = 0,
            _ => proof.full_artifact = false,
        }
        assert!(catalog.publish_ready(invalid).is_err());
    }
}

#[test]
fn lifecycle_uses_cas_and_only_verified_transitions_advance_watermarks() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let first = catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    assert_eq!(first.previous, None);
    assert_eq!(
        catalog.active().unwrap().unwrap().watermark.delta_seq,
        CommitSeq(11)
    );

    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    assert_eq!(
        catalog
            .activate(Generation(2), None, CommitSeq(13), CommitSeq(13))
            .unwrap_err()
            .code,
        "ACTIVE_RETENTION_GENERATION_CONFLICT"
    );
    assert_eq!(
        catalog.active().unwrap().unwrap().descriptor.generation,
        Generation(1)
    );
    assert_eq!(
        catalog.get(Generation(2)).unwrap().unwrap().state,
        RetentionLifecycleState::Ready
    );
    assert_eq!(
        catalog
            .activate(
                Generation(2),
                Some(Generation(1)),
                CommitSeq(13),
                CommitSeq(12),
            )
            .unwrap_err()
            .code,
        "INVALID_RETENTION_TRANSITION"
    );

    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().state,
        RetentionLifecycleState::Retired
    );
    catalog
        .rollback(Generation(1), Generation(2), CommitSeq(14), CommitSeq(14))
        .unwrap();
    assert_eq!(
        catalog.active().unwrap().unwrap().descriptor.generation,
        Generation(1)
    );
    assert_eq!(
        catalog.active().unwrap().unwrap().watermark.delta_seq,
        CommitSeq(14)
    );
    catalog.reclaim(&[Generation(2)], CommitSeq(15)).unwrap();
    assert_eq!(
        catalog.get(Generation(2)).unwrap().unwrap().state,
        RetentionLifecycleState::Reclaimed
    );
}

#[test]
fn building_failure_and_generation_order_are_strict() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(3, 20)).unwrap();
    catalog.mark_failed(Generation(3), "BUILD_IO").unwrap();
    let failed = catalog.get(Generation(3)).unwrap().unwrap();
    assert_eq!(failed.state, RetentionLifecycleState::Failed);
    assert_eq!(failed.failure_code.as_deref(), Some("BUILD_IO"));
    assert_eq!(
        catalog.register(building(2, 21)).unwrap_err().code,
        "RETENTION_GENERATION_REGRESSION"
    );
    assert_eq!(
        catalog
            .mark_failed(Generation(3), "AGAIN")
            .unwrap_err()
            .code,
        "INVALID_RETENTION_TRANSITION"
    );
}

#[test]
fn registered_build_becomes_ready_only_after_atomic_artifact_validation() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    let completed = ready(1, 10, 10);
    let mut invalid = completed.artifact.clone().unwrap();
    invalid.verification.full_artifact = false;
    assert_eq!(
        catalog
            .mark_ready(Generation(1), completed.watermark, invalid)
            .unwrap_err()
            .code,
        "INVALID_RETENTION_GENERATION"
    );
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().state,
        RetentionLifecycleState::Building
    );
    catalog
        .mark_ready(
            Generation(1),
            completed.watermark,
            completed.artifact.unwrap(),
        )
        .unwrap();
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().state,
        RetentionLifecycleState::Ready
    );
}
