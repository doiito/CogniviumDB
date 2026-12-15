use super::*;

#[test]
fn original_generation_match_covers_complete_identity_lifecycle_and_busy_without_mutation() {
    let catalog = RetentionCatalog::default();
    let original = building(1, 10);
    assert!(!catalog.matches_generation(&original).unwrap());
    catalog.register(original.clone()).unwrap();
    assert!(catalog.matches_generation(&original).unwrap());
    assert!(catalog.active().unwrap().is_none());
    let summary = catalog.summary().unwrap();
    let used = catalog.memory_usage().used;
    for mode in 0..16 {
        let mut changed = original.clone();
        match mode {
            0 => changed.descriptor.generation = Generation(2),
            1 => changed.descriptor.provider = ProviderId::parse("other.retention").unwrap(),
            2 => changed.descriptor.format.major += 1,
            3 => changed.descriptor.format.minor += 1,
            4 => {
                changed
                    .descriptor
                    .capabilities
                    .capabilities
                    .remove(&RetentionCapability::DueSchedule);
            }
            5 => changed.descriptor.config_digest = Digest::blake3(b"changed"),
            6 => changed.provider_config.push(b' '),
            7 => changed.state = RetentionLifecycleState::Failed,
            8 => changed.target_seq = CommitSeq(11),
            9 => changed.watermark.base_seq = CommitSeq(1),
            10 => changed.watermark.delta_seq = CommitSeq(1),
            11 => changed.artifact = ready(1, 10, 10).artifact,
            12 => changed.activated_at = Some(CommitSeq(11)),
            13 => changed.retired_at = Some(CommitSeq(11)),
            14 => changed.reclaimed_at = Some(CommitSeq(11)),
            _ => changed.failure_code = Some("OPEN_FAILED".into()),
        }
        assert!(
            !catalog.matches_generation(&changed).unwrap(),
            "changed field {mode}"
        );
        assert_eq!(catalog.summary().unwrap(), summary);
        assert_eq!(catalog.memory_usage().used, used);
    }
    let held = catalog.write().unwrap();
    assert_eq!(
        catalog.matches_generation(&original).unwrap_err().code,
        "RETENTION_CATALOG_BUSY"
    );
    drop(held);
    let mut published = ready(1, 10, 10);
    published.descriptor = original.descriptor.clone();
    published.provider_config = original.provider_config.clone();
    published.artifact.as_mut().unwrap().encryption = Some(Box::new(RetentionArtifactEncryption {
        format_version: 1,
        encrypted_manifest_digest: Digest::blake3(b"physical"),
    }));
    let prepared = catalog.prepare_ready(&published).unwrap();
    catalog.apply_prepared(prepared).unwrap();
    assert!(!catalog.matches_generation(&original).unwrap());
    assert!(catalog.matches_generation(&published).unwrap());
    for mode in 0..3 {
        let mut drift = published.clone();
        let binding = drift.artifact.as_mut().unwrap();
        match mode {
            0 => {
                binding
                    .encryption
                    .as_mut()
                    .unwrap()
                    .encrypted_manifest_digest = Digest::blake3(b"other physical")
            }
            1 => binding.authority.source_digest = Digest::blake3(b"other authority"),
            _ => binding.verification.checked_bytes += 1,
        }
        assert!(!catalog.matches_generation(&drift).unwrap());
    }
    catalog.mark_failed(Generation(1), "OPEN_FAILED").unwrap();
    assert!(!catalog.matches_generation(&published).unwrap());
    let failed = catalog.get(Generation(1)).unwrap().unwrap();
    assert!(catalog.matches_generation(&failed).unwrap());
}

#[test]
fn maximum_config_match_needs_no_admission_when_original_sibling_exhausts_ancestor() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let mut original = building(1, 10);
    original.provider_config = vec![b'x'; 64 * 1024];
    original.descriptor.config_digest = Digest::blake3(&original.provider_config);
    catalog.register(original.clone()).unwrap();
    let summary = catalog.summary().unwrap();
    let sibling = parent.child(parent.usage().limit);
    let held = sibling.reserve(parent.available_bytes()).unwrap();
    assert_eq!(parent.available_bytes(), 0);
    let used = parent.usage().used;
    assert!(catalog.matches_generation(&original).unwrap());
    let mut changed = original.clone();
    changed.provider_config[64 * 1024 - 1] = b'y';
    assert!(!catalog.matches_generation(&changed).unwrap());
    assert_eq!(parent.usage().used, used);
    assert_eq!(catalog.summary().unwrap(), summary);
    drop(held);
    assert_eq!(sibling.usage().used, 0);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}
