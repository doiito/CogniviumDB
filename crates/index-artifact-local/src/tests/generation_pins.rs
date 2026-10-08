use super::*;

#[test]
fn escaped_range_source_blocks_quarantine_across_independent_stores() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        directory.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let manifest = store.publish(seed(1), files()).unwrap();
    let snapshot = store
        .open_range(&artifact_key(1), &manifest.manifest_digest)
        .unwrap();
    let source = snapshot.files["postings.bin"].source.clone();
    drop(snapshot);
    let other = LocalArtifactStore::open(directory.path()).unwrap();
    let rejected = other.quarantine(&artifact_key(1), "retired").unwrap_err();
    assert_eq!(rejected.code, "ARTIFACT_GENERATION_BUSY");
    assert!(rejected.retryable);
    assert!(other.contains(&artifact_key(1)).unwrap());
    assert_eq!(
        fs::read_dir(directory.path().join("quarantine"))
            .unwrap()
            .count(),
        0
    );
    // The independently retained source must keep both disk protection and
    // the original parent reservation, not merely a still-open descriptor.
    assert!(parent.usage().used > 0);
    let mut bytes = [0; 5];
    source.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 2, 3, 5, 8]);
    drop(source);
    assert_eq!(parent.usage().used, 0);
    other.quarantine(&artifact_key(1), "retired").unwrap();
    assert!(!other.contains(&artifact_key(1)).unwrap());
}
