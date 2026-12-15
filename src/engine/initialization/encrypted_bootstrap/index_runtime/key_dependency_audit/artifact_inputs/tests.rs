use super::*;
use cognivium_index_api::{ArtifactManifestSeed, FormatVersion, IndexWatermark};
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionCapability, RetentionCapabilitySet, RetentionDescriptor,
    RetentionFormatVersion, RetentionVerificationReport, RetentionWatermark,
};
use cognivium_retention_catalog::{
    RetentionArtifactEncryption, RetentionCatalog, RetentionLifecycleState,
};
use cognivium_types::Generation;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

fn record(generation: u64) -> RetentionGenerationRecord {
    let config = vec![b'x'; 64 * 1024];
    RetentionGenerationRecord {
        descriptor: RetentionDescriptor {
            provider: ProviderId::parse("retention.paged").unwrap(),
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
            config_digest: Digest::blake3(&config),
        },
        provider_config: config,
        state: RetentionLifecycleState::Ready,
        target_seq: CommitSeq(1),
        watermark: RetentionWatermark {
            base_seq: CommitSeq(1),
            delta_seq: CommitSeq(1),
        },
        artifact: Some(RetentionArtifactBinding {
            manifest_digest: Digest::blake3(b"logical"),
            total_bytes: 4096,
            encryption: Some(Box::new(RetentionArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: Digest::blake3(&generation.to_le_bytes()),
            })),
            verification: RetentionVerificationReport {
                checked_artifacts: 1,
                checked_dependencies: 1,
                checked_pages: 1,
                checked_bytes: 4096,
                full_artifact: true,
            },
            authority: RetentionAuthorityBinding {
                head: 1,
                source_digest: Digest::blake3(b"source"),
            },
            publication_digest: Digest::blake3(b"publication"),
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

fn state() -> (State, SharedMemoryBudget) {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let mut state = State::default();
    state.catalog.retention_catalog = Arc::new(RetentionCatalog::with_memory(&memory).unwrap());
    let c = &state.catalog.retention_catalog;
    for g in 1..=6 {
        c.publish_ready(record(g)).unwrap();
    }
    c.activate(Generation(1), None, CommitSeq(2), CommitSeq(2))
        .unwrap();
    c.activate(
        Generation(2),
        Some(Generation(1)),
        CommitSeq(3),
        CommitSeq(3),
    )
    .unwrap();
    c.mark_failed(Generation(3), "AUDIT_TEST").unwrap();
    c.mark_failed(Generation(6), "AUDIT_TEST").unwrap();
    c.discard_failed(&[Generation(6)], CommitSeq(4)).unwrap();
    let mut building = record(7);
    building.state = RetentionLifecycleState::Building;
    building.artifact = None;
    building.watermark = RetentionWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(0),
    };
    c.register(building).unwrap();
    (state, memory)
}

#[test]
fn all_bound_lifecycles_maximum_config_and_complete_logical_identity_are_captured_compactly() {
    let (state, source) = state();
    let baseline = source.usage().used;
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let inputs = capture(&state, &parent, Deadline::unbounded()).unwrap();
    assert_eq!(inputs.rows.len(), 5);
    assert_eq!(
        inputs
            .rows
            .iter()
            .map(|b| b.key.generation.0)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert!(inputs.rows.iter().all(|b| b.kind == Kind::Retention));
    assert!(parent.usage().used < 64 * 1024);
    assert!(parent.usage().peak >= parent.usage().used + 64 * 1024 + 4096);
    assert_eq!(source.usage().used, baseline);
    assert_eq!(
        inputs,
        capture(&state, &parent, Deadline::unbounded()).unwrap()
    );
    assert_ne!(
        inputs,
        capture(
            &state,
            &SharedMemoryBudget::new(1024 * 1024),
            Deadline::unbounded()
        )
        .unwrap()
    );
    let row = &inputs.rows[0];
    let logical = row.retention.as_ref().unwrap();
    let body = ArtifactManifestBody {
        seed: ArtifactManifestSeed {
            key: row.key.clone(),
            format: FormatVersion {
                major: logical.major,
                minor: logical.minor,
            },
            provider: logical.provider.clone(),
            descriptor_digest: logical.descriptor_digest.clone(),
            config_digest: logical.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: logical.target,
                delta_seq: logical.target,
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        },
        files: BTreeMap::new(),
        total_bytes: logical.total_bytes,
    };
    row.validate(&body, &logical.manifest_digest).unwrap();
    for field in 0..11 {
        let mut changed = body.clone();
        let mut digest = logical.manifest_digest.clone();
        match field {
            0 => digest = Digest::blake3(b"different logical"),
            1 => changed.total_bytes += 1,
            2 => changed.seed.key.generation.0 += 1,
            3 => changed.seed.key.index_id = IndexId::parse("different").unwrap(),
            4 => changed.seed.provider = ProviderId::parse("different").unwrap(),
            5 => changed.seed.format.major += 1,
            6 => changed.seed.format.minor += 1,
            7 => changed.seed.descriptor_digest = Digest::blake3(b"different descriptor"),
            8 => changed.seed.config_digest = Digest::blake3(b"different config"),
            9 => changed.seed.watermark.base_seq.0 += 1,
            _ => changed.seed.watermark.delta_seq.0 += 1,
        }
        assert_eq!(
            row.validate(&changed, &digest).unwrap_err().code,
            "RETENTION_KEY_AUDIT_BINDING"
        );
    }
    drop(inputs);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn original_metadata_exact_short_ancestor_expiry_and_unwind_release_every_charge() {
    let (state, source) = state();
    let baseline = source.usage().used;
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let inputs = capture(&state, &parent, Deadline::unbounded()).unwrap();
    let required = inputs._memory.bytes() + 64 * 1024 + 4096;
    drop(inputs);
    let exact = SharedMemoryBudget::new(required);
    drop(capture(&state, &exact, Deadline::unbounded()).unwrap());
    assert_eq!(exact.usage().used, 0);
    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        capture(&state, &short, Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(short.usage().used, 0);
    let ancestor = SharedMemoryBudget::new(required - 1);
    let child = ancestor.child(required);
    assert!(matches!(
        capture(&state, &child, Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(ancestor.usage().used, 0);
    assert_eq!(child.usage().used, 0);
    assert!(matches!(
        capture(&state, &parent, Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _owned = capture(&state, &parent, Deadline::unbounded()).unwrap();
            panic!("actual captured owner unwind");
        }))
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
    assert_eq!(source.usage().used, baseline);
    let mut plain = State::default();
    plain.catalog.retention_catalog = Arc::new(RetentionCatalog::with_memory(&source).unwrap());
    let mut record = record(1);
    record.artifact.as_mut().unwrap().encryption = None;
    plain
        .catalog
        .retention_catalog
        .publish_ready(record)
        .unwrap();
    assert!(matches!(
        capture(&plain, &parent, Deadline::unbounded()),
        Err(Error::IncompatibleFormat(_))
    ));
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn both_history_walks_include_unbound_and_reclaimed_in_original_work_without_refill() {
    let (state, source) = state();
    let baseline = source.usage().used;
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut exact = ResourceBudget::new(14, 123, Deadline::unbounded());
    let inputs = super::capture(&state, &parent, &mut exact).unwrap();
    assert_eq!(inputs.rows.len(), 5);
    assert_eq!(exact.remaining_candidates(), 0);
    assert_eq!(exact.remaining_io_bytes(), 123);
    drop(inputs);
    for limit in [0, 6, 13] {
        let mut work = ResourceBudget::new(limit, 123, Deadline::unbounded());
        assert!(matches!(
            super::capture(&state, &parent, &mut work),
            Err(Error::Backpressure { .. })
        ));
        assert_eq!(
            work.remaining_candidates(),
            if limit < 7 { limit } else { limit - 7 }
        );
        assert_eq!(parent.usage().used, 0);
    }
    assert_eq!(source.usage().used, baseline);
}

fn capture(state: &State, parent: &SharedMemoryBudget, deadline: Deadline) -> Result<Captured> {
    super::capture(
        state,
        parent,
        &mut ResourceBudget::new(1000, u64::MAX, deadline),
    )
}
