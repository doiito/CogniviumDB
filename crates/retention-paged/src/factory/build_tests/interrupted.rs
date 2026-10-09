//! Real final artifacts, exact recovery and a new build from the original pin.
use super::*;

#[test]
fn interrupted_final_publication_is_quarantined_and_rebuilt_from_the_same_source() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let candidate = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    let original = candidate.manifest().clone();
    drop(candidate); // Simulate loss of the volatile publication receipt, not a process crash.
    let mut preserved_seed = fixture.seed.clone();
    preserved_seed.key.generation.0 += 1;
    let preserved = fixture
        .store
        .inner
        .publish(
            preserved_seed,
            BTreeMap::from([("keep.bin".into(), b"unselected".to_vec())]),
        )
        .unwrap();
    let prepared = fixture.prepare().unwrap();
    let before = fixture.verification.snapshot().unwrap();
    let receipt = prepared
        .quarantine_interrupted_publication(&fixture.store.inner)
        .unwrap();
    assert!(receipt.moved_bytes > original.body.total_bytes);
    assert!(!fixture.store.inner.contains(&fixture.seed.key).unwrap());
    let after = fixture.verification.snapshot().unwrap();
    assert_eq!(before.remaining_candidates - after.remaining_candidates, 1);
    assert!(before.remaining_io_bytes > after.remaining_io_bytes);
    assert_eq!(before.deadline, after.deadline);
    let rebuilt = prepared.publish_and_open(&fixture.store).unwrap();
    assert_eq!(rebuilt.manifest(), &original);
    assert!(rebuilt.opened().verification.full_artifact);
    let quarantine = std::fs::read_dir(fixture._root.path().join("artifacts/quarantine"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(quarantine.len(), 1);
    let manifest: ArtifactManifest =
        serde_json::from_slice(&std::fs::read(quarantine[0].join("MANIFEST.json")).unwrap())
            .unwrap();
    assert_eq!(manifest, original);
    for (name, metadata) in &original.body.files {
        let bytes = std::fs::read(quarantine[0].join(name)).unwrap();
        assert_eq!(bytes.len() as u64, metadata.bytes);
        assert_eq!(Digest::blake3(&bytes), metadata.digest);
    }
    assert_eq!(
        fixture
            .store
            .inner
            .open(&preserved.body.seed.key, &preserved.manifest_digest)
            .unwrap()
            .files["keep.bin"],
        b"unselected"
    );
    let memory = fixture.memory.clone();
    drop((rebuilt, fixture));
    assert_eq!(memory.usage().used, 0);
}
