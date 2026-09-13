use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_types::{CommitSeq, Generation, ProviderId, ResourceId, TenantId};

use super::*;

fn tenant(value: &str) -> TenantId {
    TenantId::parse(value).unwrap()
}

fn resource(value: &str) -> ResourceId {
    ResourceId::parse(value).unwrap()
}

fn descriptor() -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("builtin.retention.memory-oracle").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(7),
        capabilities: RetentionCapabilitySet::memory_oracle(),
        config_digest: Digest::blake3(b"memory-oracle-v1"),
    }
}

#[test]
fn descriptor_digest_is_stable_and_binds_every_capability() {
    let original = descriptor();
    assert_eq!(
        original.canonical_digest(),
        original.clone().canonical_digest()
    );
    assert_eq!(
        original.canonical_digest().value,
        "517138d8884dd5efcc4ea3391dd265fac26bdc4eec95c3b8b48f41b6c262bddd"
    );
    let mut changed = original.clone();
    changed
        .capabilities
        .capabilities
        .insert(RetentionCapability::PersistentGeneration);
    assert_ne!(original.canonical_digest(), changed.canonical_digest());
    changed = original.clone();
    changed.generation = Generation(changed.generation.0 + 1);
    assert_ne!(original.canonical_digest(), changed.canonical_digest());
}

fn candidate(id: &str, deadline: i64) -> ArtifactRetentionCandidate {
    ArtifactRetentionCandidate {
        tenant: tenant("tenant-a"),
        artifact_id: resource(id),
        artifact_version: 2,
        artifact_system_from: CommitSeq(8),
        retention_until: deadline,
        retention_class: "short".into(),
    }
}

fn snapshot() -> RetentionOracleSnapshot {
    RetentionOracleSnapshot {
        artifacts: vec![
            ArtifactRetentionEntry {
                candidate: candidate("artifact-b", 20),
                legal_hold: false,
                deleted: false,
            },
            ArtifactRetentionEntry {
                candidate: candidate("artifact-a", 20),
                legal_hold: false,
                deleted: false,
            },
            ArtifactRetentionEntry {
                candidate: candidate("artifact-held", 10),
                legal_hold: true,
                deleted: false,
            },
            ArtifactRetentionEntry {
                candidate: candidate("artifact-future", 30),
                legal_hold: false,
                deleted: false,
            },
        ],
        chunks: vec![
            ChunkRetentionEntry {
                tenant: tenant("tenant-a"),
                artifact_id: resource("artifact-a"),
                dependency: ChunkRetentionDependency {
                    chunk_id: resource("chunk-b"),
                    chunk_version: 1,
                    chunk_system_from: CommitSeq(9),
                },
                deleted: false,
            },
            ChunkRetentionEntry {
                tenant: tenant("tenant-a"),
                artifact_id: resource("artifact-a"),
                dependency: ChunkRetentionDependency {
                    chunk_id: resource("chunk-a"),
                    chunk_version: 3,
                    chunk_system_from: CommitSeq(10),
                },
                deleted: false,
            },
        ],
        evidence: vec![EvidenceRetentionEntry {
            tenant: tenant("tenant-a"),
            artifact_id: resource("artifact-a"),
            artifact_version: 2,
            artifact_system_from: CommitSeq(8),
            evidence_id: resource("evidence-a"),
            evidence_system_from: CommitSeq(11),
            deleted: false,
        }],
        claims: vec![
            ClaimRetentionEntry {
                tenant: tenant("tenant-a"),
                evidence_id: resource("evidence-a"),
                claim_id: resource("claim-verified"),
                claim_system_from: CommitSeq(12),
                eligible_for_expiry: true,
                deleted: false,
            },
            ClaimRetentionEntry {
                tenant: tenant("tenant-a"),
                evidence_id: resource("evidence-a"),
                claim_id: resource("claim-terminal"),
                claim_system_from: CommitSeq(12),
                eligible_for_expiry: false,
                deleted: false,
            },
        ],
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(1)))
}

#[test]
fn memory_oracle_orders_due_candidates_and_honors_stable_cursor() {
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        snapshot(),
    )
    .unwrap();
    let mut first_budget = budget(2);
    let first = provider
        .due_artifacts(&tenant("tenant-a"), 20, None, 1, &mut first_budget)
        .unwrap();
    assert_eq!(first[0].artifact_id.as_str(), "artifact-a");

    let mut second_budget = budget(2);
    let second = provider
        .due_artifacts(
            &tenant("tenant-a"),
            20,
            Some(&first[0].cursor()),
            2,
            &mut second_budget,
        )
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].artifact_id.as_str(), "artifact-b");
}

#[test]
fn memory_oracle_streams_sorted_current_dependencies() {
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        snapshot(),
    )
    .unwrap();
    let mut emitted = Vec::new();
    let mut sink = |dependency| {
        emitted.push(dependency);
        Ok(())
    };
    let mut request_budget = budget(3);
    let summary = provider
        .dependencies(
            &tenant("tenant-a"),
            &resource("artifact-a"),
            CommitSeq(12),
            RetentionDependencyLimits {
                max_dependencies: 3,
            },
            &mut request_budget,
            &mut sink,
        )
        .unwrap();
    assert_eq!(summary.chunks, 2);
    assert_eq!(summary.claims, 1);
    assert_eq!(
        validate_dependency_stream(
            RetentionDependencyLimits {
                max_dependencies: 3,
            },
            &emitted
        )
        .unwrap(),
        summary
    );
}

#[test]
fn dependency_limit_and_snapshot_mismatch_fail_before_emission() {
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        snapshot(),
    )
    .unwrap();
    let mut emitted = Vec::new();
    let error = {
        let mut sink = |dependency| {
            emitted.push(dependency);
            Ok(())
        };
        provider
            .dependencies(
                &tenant("tenant-a"),
                &resource("artifact-a"),
                CommitSeq(12),
                RetentionDependencyLimits {
                    max_dependencies: 2,
                },
                &mut budget(3),
                &mut sink,
            )
            .unwrap_err()
    };
    assert_eq!(error.code, "RETENTION_DEPENDENCY_LIMIT");
    assert!(emitted.is_empty());

    let error = {
        let mut sink = |dependency| {
            emitted.push(dependency);
            Ok(())
        };
        provider
            .dependencies(
                &tenant("tenant-a"),
                &resource("artifact-a"),
                CommitSeq(11),
                RetentionDependencyLimits {
                    max_dependencies: 3,
                },
                &mut budget(3),
                &mut sink,
            )
            .unwrap_err()
    };
    assert_eq!(error.code, "RETENTION_SNAPSHOT_MISMATCH");
    assert!(emitted.is_empty());
}

#[test]
fn memory_oracle_keeps_historical_binding_and_rejects_invalid_capabilities() {
    let mut historical = snapshot();
    historical.evidence[0].artifact_version = 1;
    historical.evidence[0].artifact_system_from = CommitSeq(2);
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        historical,
    )
    .unwrap();
    let mut emitted = Vec::new();
    let mut sink = |dependency| {
        emitted.push(dependency);
        Ok(())
    };
    provider
        .dependencies(
            &tenant("tenant-a"),
            &resource("artifact-a"),
            CommitSeq(12),
            RetentionDependencyLimits {
                max_dependencies: 3,
            },
            &mut budget(3),
            &mut sink,
        )
        .unwrap();
    assert!(emitted.iter().any(|dependency| matches!(
        dependency,
        RetentionDependency::Claim(item) if item.claim_id.as_str() == "claim-verified"
    )));

    let mut invalid = snapshot();
    invalid.evidence[0].evidence_system_from = CommitSeq(13);
    assert_eq!(
        InMemoryRetentionProvider::from_snapshot(
            descriptor(),
            RetentionWatermark {
                base_seq: CommitSeq(5),
                delta_seq: CommitSeq(12),
            },
            invalid,
        )
        .unwrap_err()
        .code,
        "RETENTION_ORACLE_INVALID"
    );

    let mut invalid_descriptor = descriptor();
    invalid_descriptor
        .capabilities
        .capabilities
        .insert(RetentionCapability::PersistentGeneration);
    invalid_descriptor
        .capabilities
        .capabilities
        .insert(RetentionCapability::FullArtifactScrub);
    assert_eq!(
        InMemoryRetentionProvider::from_snapshot(
            invalid_descriptor,
            RetentionWatermark {
                base_seq: CommitSeq(5),
                delta_seq: CommitSeq(12),
            },
            snapshot(),
        )
        .unwrap_err()
        .code,
        "RETENTION_ORACLE_CAPABILITY"
    );
}

#[test]
fn provider_budget_is_enforced() {
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        snapshot(),
    )
    .unwrap();
    let error = provider
        .due_artifacts(&tenant("tenant-a"), 20, None, 2, &mut budget(1))
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
}

#[test]
fn sink_failure_is_propagated() {
    let provider = InMemoryRetentionProvider::from_snapshot(
        descriptor(),
        RetentionWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(12),
        },
        snapshot(),
    )
    .unwrap();
    let mut sink = |_dependency| -> Result<()> {
        Err(cognivium_common::StableError::new(
            "SINK_STOPPED",
            "test sink stopped",
        ))
    };
    let error = provider
        .dependencies(
            &tenant("tenant-a"),
            &resource("artifact-a"),
            CommitSeq(12),
            RetentionDependencyLimits {
                max_dependencies: 3,
            },
            &mut budget(3),
            &mut sink,
        )
        .unwrap_err();
    assert_eq!(error.code, "SINK_STOPPED");
}
