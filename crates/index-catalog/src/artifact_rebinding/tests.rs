use std::collections::BTreeSet;

use cognivium_index_api::{CapabilitySet, ConsistencyCapability, FormatVersion, QueryCapability};
use cognivium_types::{Domain, ProviderId};

use super::*;

fn binding(format_version: u16, label: &[u8]) -> GenerationArtifactEncryption {
    GenerationArtifactEncryption {
        format_version,
        encrypted_manifest_digest: Digest::blake3(label),
    }
}

fn record(generation: u64, state: LifecycleState) -> GenerationRecord {
    let watermark = IndexWatermark {
        base_seq: CommitSeq(10),
        delta_seq: CommitSeq(10),
        schema_generation: Generation(3),
        policy_generation: Generation(4),
    };
    GenerationRecord {
        descriptor: IndexDescriptor {
            id: IndexId::parse("claim-current").unwrap(),
            provider: ProviderId::parse("builtin.memory.hybrid").unwrap(),
            domain: Domain::Claim,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([QueryCapability::Exact]),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(generation),
            config_digest: Digest::blake3(b"config"),
        },
        provider_config: b"{\"private\":true}".to_vec(),
        state,
        target_seq: CommitSeq(10),
        watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: Digest::blake3(b"logical"),
            encryption: Some(Box::new(binding(1, b"old"))),
            watermark,
            total_bytes: 987,
            verification: IndexVerificationReport {
                checked_files: 7,
                recall_at_k: Some(0.95),
                ..IndexVerificationReport::default()
            },
        }),
        activated_at: (state == LifecycleState::Active).then_some(CommitSeq(11)),
        retired_at: (state == LifecycleState::Retired).then_some(CommitSeq(12)),
        reclaimed_at: (state == LifecycleState::Reclaimed).then_some(CommitSeq(13)),
        failure_code: (state == LifecycleState::Failed).then(|| "FAILED".to_owned()),
    }
}

fn request(generation: u64) -> IndexGenerationArtifactRebinding {
    IndexGenerationArtifactRebinding {
        index_id: IndexId::parse("claim-current").unwrap(),
        generation: Generation(generation),
        logical_manifest_digest: Digest::blake3(b"logical"),
        expected_encryption: binding(1, b"old"),
        replacement_encryption: binding(2, b"new"),
        commit_seq: CommitSeq(99),
    }
}

fn publish(catalog: &IndexCatalog, value: GenerationRecord) {
    match value.state {
        LifecycleState::Ready => catalog.publish_ready(value).unwrap(),
        LifecycleState::Active => {
            let id = value.descriptor.id.clone();
            let generation = value.descriptor.generation;
            let mut ready = value;
            ready.state = LifecycleState::Ready;
            ready.activated_at = None;
            catalog.publish_ready(ready).unwrap();
            catalog
                .activate(&id, generation, None, CommitSeq(10))
                .unwrap();
        }
        LifecycleState::Retired => {
            let id = value.descriptor.id.clone();
            let generation = value.descriptor.generation;
            let mut ready = value;
            ready.state = LifecycleState::Ready;
            ready.retired_at = None;
            catalog.publish_ready(ready).unwrap();
            catalog
                .activate(&id, generation, None, CommitSeq(10))
                .unwrap();
            let mut successor = record(generation.0 + 1, LifecycleState::Ready);
            successor.descriptor.id = id.clone();
            catalog.publish_ready(successor).unwrap();
            catalog
                .activate(
                    &id,
                    Generation(generation.0 + 1),
                    Some(generation),
                    CommitSeq(10),
                )
                .unwrap();
        }
        _ => catalog.register(value).unwrap(),
    }
}

#[test]
fn ready_active_and_retired_rebinding_changes_only_encryption_and_replays_exactly() {
    for (generation, lifecycle) in [
        (1, LifecycleState::Ready),
        (3, LifecycleState::Active),
        (5, LifecycleState::Retired),
    ] {
        let catalog = IndexCatalog::default();
        publish(&catalog, record(generation, lifecycle));
        let request = request(generation);
        let before = catalog
            .get(&request.index_id, request.generation)
            .unwrap()
            .unwrap();
        let (active_before, live_before) = {
            let state = catalog.read().unwrap();
            (state.active.clone(), state.live.snapshot())
        };
        catalog.validate_artifact_rebinding(&request).unwrap();
        assert_eq!(
            serde_json::to_vec(
                &catalog
                    .get(&request.index_id, request.generation)
                    .unwrap()
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_vec(&before).unwrap()
        );
        catalog.rebind_artifact(&request).unwrap();
        let after = catalog
            .get(&request.index_id, request.generation)
            .unwrap()
            .unwrap();
        let mut expected = before;
        **expected
            .artifact
            .as_mut()
            .unwrap()
            .encryption
            .as_mut()
            .unwrap() = request.replacement_encryption.clone();
        assert_eq!(
            serde_json::to_vec(&after).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        let snapshot = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
        catalog.validate_artifact_rebinding(&request).unwrap();
        catalog.rebind_artifact(&request).unwrap();
        assert_eq!(
            serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
            snapshot
        );
        let state = catalog.read().unwrap();
        assert_eq!(state.active, active_before);
        assert_eq!(state.live.snapshot(), live_before);
    }
}

#[test]
fn invalid_or_stale_rebinding_never_mutates_catalog() {
    let missing = IndexCatalog::default();
    assert_eq!(
        missing.rebind_artifact(&request(1)).unwrap_err().code,
        "GENERATION_NOT_FOUND"
    );
    assert!(missing.all_records().unwrap().is_empty());

    type Mutation = Box<dyn Fn(&mut IndexGenerationArtifactRebinding)>;
    let mutations: Vec<Mutation> = vec![
        Box::new(|request| request.generation = Generation(0)),
        Box::new(|request| request.commit_seq = CommitSeq(0)),
        Box::new(|request| request.logical_manifest_digest = Digest::blake3(b"wrong logical")),
        Box::new(|request| request.expected_encryption = binding(1, b"third")),
        Box::new(|request| request.replacement_encryption = request.expected_encryption.clone()),
        Box::new(|request| request.replacement_encryption.format_version = 3),
        Box::new(|request| {
            request
                .replacement_encryption
                .encrypted_manifest_digest
                .value = "A".repeat(64)
        }),
    ];
    for mutate in mutations {
        let catalog = IndexCatalog::default();
        catalog
            .publish_ready(record(1, LifecycleState::Ready))
            .unwrap();
        let before = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
        let mut request = request(1);
        mutate(&mut request);
        assert!(catalog.validate_artifact_rebinding(&request).is_err());
        assert!(catalog.rebind_artifact(&request).is_err());
        assert_eq!(
            serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
            before
        );
    }
}

#[test]
fn unsupported_lifecycle_or_artifact_shape_never_mutates_catalog() {
    for lifecycle in [
        LifecycleState::Building,
        LifecycleState::Failed,
        LifecycleState::Reclaimed,
    ] {
        let catalog = IndexCatalog::default();
        let mut value = record(1, LifecycleState::Building);
        value.failure_code = None;
        value.reclaimed_at = None;
        catalog.register(value).unwrap();
        let mut state = catalog.write().unwrap();
        let value = state
            .entries
            .get_mut(&(request(1).index_id, Generation(1)))
            .unwrap();
        value.state = lifecycle;
        value.failure_code = (lifecycle == LifecycleState::Failed).then(|| "FAILED".to_owned());
        value.reclaimed_at = (lifecycle == LifecycleState::Reclaimed).then_some(CommitSeq(13));
        drop(state);
        let before = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
        assert!(catalog.rebind_artifact(&request(1)).is_err());
        assert_eq!(
            serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
            before
        );
    }

    for mutate in [
        |record: &mut GenerationRecord| record.artifact = None,
        |record: &mut GenerationRecord| record.artifact.as_mut().unwrap().encryption = None,
    ] {
        let catalog = IndexCatalog::default();
        let mut value = record(1, LifecycleState::Ready);
        mutate(&mut value);
        catalog.publish_ready(value).unwrap();
        let before = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
        assert!(catalog.rebind_artifact(&request(1)).is_err());
        assert_eq!(
            serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
            before
        );
    }
}

#[test]
fn v2_publication_is_valid_but_noncanonical_bindings_are_rejected() {
    let catalog = IndexCatalog::default();
    let mut revision = record(1, LifecycleState::Ready);
    let first_revision = binding(2, b"revision");
    revision.artifact.as_mut().unwrap().encryption = Some(Box::new(first_revision.clone()));
    catalog.publish_ready(revision).unwrap();
    let mut rotate_again = request(1);
    rotate_again.expected_encryption = first_revision;
    rotate_again.replacement_encryption = binding(2, b"second revision");
    catalog.rebind_artifact(&rotate_again).unwrap();
    assert_eq!(
        catalog
            .get(&rotate_again.index_id, rotate_again.generation)
            .unwrap()
            .unwrap()
            .artifact
            .unwrap()
            .encryption
            .unwrap()
            .as_ref(),
        &rotate_again.replacement_encryption
    );

    let mut uppercase = record(2, LifecycleState::Ready);
    uppercase
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap()
        .encrypted_manifest_digest
        .value = "A".repeat(64);
    assert_eq!(
        catalog.publish_ready(uppercase).unwrap_err().code,
        "INVALID_GENERATION"
    );
}
