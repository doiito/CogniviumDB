use super::*;
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, FormatVersion, IndexDescriptor, IndexVerificationReport,
    IndexWatermark, QueryCapability,
};
use cognivium_index_catalog::GenerationArtifact;
use cognivium_types::{Domain, ProviderId};
use std::collections::BTreeSet;

fn fixture() -> (IndexCatalog, IndexId) {
    let id = IndexId::parse("claim-fulltext").unwrap();
    let config =
        serde_json::to_vec(&serde_json::json!({"padding": "\"密文\\".repeat(16384)})).unwrap();
    let watermark = IndexWatermark {
        base_seq: CommitSeq(1),
        delta_seq: CommitSeq(1),
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    let record = GenerationRecord {
        descriptor: IndexDescriptor {
            id: id.clone(),
            provider: ProviderId::parse("builtin.bm25.paged").unwrap(),
            domain: Domain::Claim,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([
                    QueryCapability::FullText,
                    QueryCapability::Phrase,
                    QueryCapability::Exact,
                ]),
                consistency: ConsistencyCapability::DeltaAware,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(2),
            config_digest: Digest::blake3(&config),
        },
        provider_config: config,
        state: LifecycleState::Ready,
        target_seq: CommitSeq(1),
        watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: Digest::blake3(b"logical"),
            encryption: Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: Digest::blake3(b"encrypted"),
            })),
            watermark,
            total_bytes: 1,
            verification: IndexVerificationReport {
                checked_files: 1,
                ..Default::default()
            },
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    let catalog = IndexCatalog::default();
    catalog.publish_ready(record).unwrap();
    (catalog, id)
}
fn capture(
    memory: &SharedMemoryBudget,
    catalog: &IndexCatalog,
    id: &IndexId,
) -> Result<CapturedMetadata> {
    CapturedMetadata::capture(memory, catalog, id, Generation(2))
}
fn budget_error<T>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED")
    );
}

#[test]
fn generation_capture_large_original_account_exact_short_and_parent_pressure() {
    let (catalog, id) = fixture();
    let measuring = SharedMemoryBudget::new(8 * 1024 * 1024);
    let owned = capture(&measuring, &catalog, &id).unwrap();
    let charge = measuring.usage().used;
    assert!(charge > owned.record.provider_config.len());
    assert!(owned.shares_account(&measuring));
    assert!(!owned.shares_account(&SharedMemoryBudget::new(measuring.usage().limit)));
    assert!(
        catalog
            .visit_generation(&id, Generation(2), |source| {
                assert_eq!(source.provider_config, owned.record.provider_config);
                assert_ne!(
                    source.provider_config.as_ptr(),
                    owned.record.provider_config.as_ptr()
                );
                Ok::<_, Error>(owned.matches(source))
            })
            .unwrap()
            .unwrap()
            .unwrap()
    );
    drop(owned);
    assert_eq!(measuring.usage().used, 0);
    let short = SharedMemoryBudget::new(charge - 1);
    budget_error(capture(&short, &catalog, &id));
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(charge);
    let owned = capture(&exact, &catalog, &id).unwrap();
    assert_eq!(exact.usage().used, charge);
    drop(owned);
    assert_eq!(exact.usage().used, 0);
    let parent = SharedMemoryBudget::new(charge + 16);
    let child = parent.child(charge);
    let pressure = parent.reserve(17).unwrap();
    budget_error(capture(&child, &catalog, &id));
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 17);
    drop(pressure);
    drop(capture(&child, &catalog, &id).unwrap());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn generation_capture_lookup_validation_and_unwind_refund_original_account() {
    let (catalog, id) = fixture();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    assert!(CapturedMetadata::capture(&memory, &catalog, &id, Generation(99)).is_err());
    assert_eq!(memory.usage().used, 0);
    let mut invalid = catalog.get(&id, Generation(2)).unwrap().unwrap();
    invalid.state = LifecycleState::Building;
    let bad_catalog = IndexCatalog::default();
    bad_catalog.register(invalid).unwrap();
    assert!(capture(&memory, &bad_catalog, &id).is_err());
    assert_eq!(memory.usage().used, 0);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _owned = capture(&memory, &catalog, &id).unwrap();
            assert!(memory.usage().used > 0);
            panic!("unwind with actual original-account capture");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert!(allocation(usize::MAX).is_err());
}

#[test]
fn generation_cleanup_debt_keeps_separate_original_fee_after_capture_drops() {
    let (catalog, id) = fixture();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let owned = capture(&memory, &catalog, &id).unwrap();
    let source_charge = memory.usage().used;
    let cleanup = owned.prepare_cleanup().unwrap();
    let cleanup_charge = memory.usage().used - source_charge;
    assert!(cleanup_charge > 0);
    drop(owned);
    assert_eq!(memory.usage().used, cleanup_charge);
    assert_eq!(cleanup.key.index_id, id);
    assert_eq!(cleanup.logical_manifest_digest, Digest::blake3(b"logical"));
    drop(cleanup);
    assert_eq!(memory.usage().used, 0);
    let short = SharedMemoryBudget::new(source_charge + cleanup_charge - 1);
    let owned = capture(&short, &catalog, &id).unwrap();
    budget_error(owned.prepare_cleanup());
    assert_eq!(short.usage().used, source_charge);
    drop(owned);
    assert_eq!(short.usage().used, 0);
}

#[test]
fn generation_borrowed_recheck_keeps_original_fee_and_rejects_changed_source() {
    let (catalog, id) = fixture();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let owned = capture(&memory, &catalog, &id).unwrap();
    let before = memory.usage();
    let pressure = memory.reserve(before.limit - before.used).unwrap();
    assert!(
        catalog
            .visit_generation(&id, Generation(2), |source| {
                Ok::<_, Error>(owned.matches(source))
            })
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert_eq!(memory.usage().used, before.limit);
    let mut changed = owned.record.clone();
    changed.provider_config.push(0);
    assert!(!owned.matches(&changed));
    changed = owned.record.clone();
    changed
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap()
        .encrypted_manifest_digest = Digest::blake3(b"foreign revision");
    assert!(!owned.matches(&changed));
    changed = owned.record.clone();
    changed.failure_code = Some("late failure".into());
    assert!(!owned.matches(&changed));
    drop(pressure);
    drop(owned);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn active_rebinding_metadata_grows_only_original_token_with_exact_short_and_parent_pressure() {
    let (catalog, id) = fixture();
    let mut record = catalog.get(&id, Generation(2)).unwrap().unwrap();
    record.target_seq = CommitSeq(2);
    record.watermark.delta_seq = CommitSeq(2);
    let active = IndexCatalog::default();
    active.publish_ready(record).unwrap();
    active
        .activate(&id, Generation(2), None, CommitSeq(2))
        .unwrap();
    let replacement =
        EncryptedArtifactPhysicalBinding::new(2, Digest::blake3(b"replacement")).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let mut owned = capture(&memory, &active, &id).unwrap();
    let original = memory.usage().used;
    owned.admit_active_rebinding(&replacement).unwrap();
    let full = memory.usage().used;
    assert!(full > original);
    assert!(owned.shares_account(&memory));
    drop(owned);
    assert_eq!(memory.usage().used, 0);
    let short = SharedMemoryBudget::new(full - 1);
    let mut owned = capture(&short, &active, &id).unwrap();
    budget_error(owned.admit_active_rebinding(&replacement));
    assert_eq!(short.usage().used, original);
    drop(owned);
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(full);
    let mut owned = capture(&exact, &active, &id).unwrap();
    owned.admit_active_rebinding(&replacement).unwrap();
    assert_eq!(exact.usage().used, full);
    drop(owned);
    let parent = SharedMemoryBudget::new(full);
    let child = parent.child(full);
    let mut owned = capture(&child, &active, &id).unwrap();
    let pressure = parent.reserve(full - original).unwrap();
    budget_error(owned.admit_active_rebinding(&replacement));
    assert_eq!(child.usage().used, original);
    drop(pressure);
    drop(owned);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn rebinding_commit_admission_original_account_exact_short_parent_and_shared_unwind() {
    let (catalog, id) = fixture();
    let replacement =
        EncryptedArtifactPhysicalBinding::new(2, Digest::blake3(b"replacement")).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let mut owned = capture(&memory, &catalog, &id).unwrap();
    let original = memory.usage().used;
    let envelope = owned.admit_commit(&replacement, 4096).unwrap();
    let full = memory.usage().used;
    assert!(full > original && owned.shares_account(&memory));
    drop(envelope);
    drop(owned);
    assert_eq!(memory.usage().used, 0);
    let exact = SharedMemoryBudget::new(full);
    let mut owned = capture(&exact, &catalog, &id).unwrap();
    let envelope = owned.admit_commit(&replacement, 4096).unwrap();
    assert_eq!(exact.usage().used, full);
    let shared = Arc::new(owned);
    let retained = shared.clone();
    drop(shared);
    assert_eq!(exact.usage().used, full);
    drop(envelope);
    assert!(exact.usage().used > original);
    drop(retained);
    assert_eq!(exact.usage().used, 0);
    let short = SharedMemoryBudget::new(full - 1);
    let mut owned = capture(&short, &catalog, &id).unwrap();
    budget_error(owned.admit_commit(&replacement, 4096));
    // An envelope admitted before a failed grow must also be refunded.
    assert_eq!(short.usage().used, original);
    drop(owned);
    assert_eq!(short.usage().used, 0);
    let parent = SharedMemoryBudget::new(full);
    let child = parent.child(full);
    let mut owned = capture(&child, &catalog, &id).unwrap();
    let pressure = parent.reserve(full - original).unwrap();
    budget_error(owned.admit_commit(&replacement, 4096));
    assert_eq!(child.usage().used, original);
    drop(pressure);
    drop(owned);
    assert_eq!(parent.usage().used, 0);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut owned = capture(&exact, &catalog, &id).unwrap();
            let _envelope = owned.admit_commit(&replacement, 4096).unwrap();
            let _shared = Arc::new(owned);
            panic!("shared original capture and commit envelope unwind");
        }))
        .is_err()
    );
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn rebinding_commit_fee_math_covers_max_escaped_identity_and_checked_overflow() {
    // Generic ID bounds exceed the current Runtime's closed builtin names.
    // Exercise the shared fee math separately, without bypassing that policy.
    let id = IndexId::parse("\"\\\u{1}".repeat(1365) + "x").unwrap();
    assert_eq!(id.as_str().len(), 4096);
    let logical = Digest::blake3(b"logical");
    let source = Digest::blake3(b"source");
    let replacement = Digest::blake3(b"replacement");
    let bytes = commit_bytes(&id, &logical, &source, &replacement, 4096).unwrap();
    let memory = SharedMemoryBudget::new(bytes);
    let charge = memory.reserve(bytes).unwrap();
    let rebinding = IndexGenerationArtifactRebinding {
        index_id: id.clone(),
        generation: Generation(2),
        logical_manifest_digest: logical.clone(),
        expected_encryption: GenerationArtifactEncryption {
            format_version: 1,
            encrypted_manifest_digest: source.clone(),
        },
        replacement_encryption: GenerationArtifactEncryption {
            format_version: 2,
            encrypted_manifest_digest: replacement.clone(),
        },
        commit_seq: CommitSeq(3),
    };
    let scratch = serde_json::to_vec(&rebinding).unwrap();
    assert!(bytes > 2 * scratch.capacity() + 3 * id.as_str().len());
    drop(scratch);
    drop(rebinding);
    drop(charge);
    assert_eq!(memory.usage().used, 0);
    assert!(commit_bytes(&id, &logical, &source, &replacement, usize::MAX).is_err());
}
