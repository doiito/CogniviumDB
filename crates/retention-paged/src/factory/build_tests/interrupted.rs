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

#[test]
fn ordinary_publish_collision_and_unsupported_recovery_never_use_key_only_quarantine() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let candidate = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    let original = candidate.manifest().clone();
    drop(candidate);
    let prepared = fixture.prepare().unwrap();
    assert_eq!(
        prepared
            .quarantine_interrupted_publication(&fixture.store)
            .unwrap_err()
            .code,
        "ARTIFACT_PUBLICATION_RECOVERY_UNSUPPORTED"
    );
    assert!(prepared.publish_and_open(&fixture.store).is_err());
    let reopened = fixture
        .store
        .inner
        .open_range(&fixture.seed.key, &original.manifest_digest)
        .unwrap();
    assert_eq!(reopened.manifest, original);
    assert_eq!(
        std::fs::read_dir(fixture._root.path().join("artifacts/quarantine"))
            .unwrap()
            .count(),
        0
    );
    let memory = fixture.memory.clone();
    drop((reopened, fixture));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn exhausted_original_verification_or_parent_prevents_recovery_without_metadata_work() {
    for denial in 0..3 {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        drop(
            fixture
                .prepare()
                .unwrap()
                .publish_and_open(&fixture.store)
                .unwrap(),
        );
        let prepared = fixture.prepare().unwrap();
        let pressure = if denial == 2 {
            Some(
                fixture
                    .memory
                    .reserve(fixture.memory.usage().limit - fixture.memory.usage().used)
                    .unwrap(),
            )
        } else {
            fixture
                .verification
                .with_budget(|budget| {
                    if denial == 0 {
                        budget.consume_candidates(budget.remaining_candidates())?;
                    } else {
                        budget.consume_io(budget.remaining_io_bytes())?;
                    }
                    Ok(())
                })
                .unwrap();
            None
        };
        let before = fixture.governor.snapshot().unwrap();
        assert_eq!(
            prepared
                .quarantine_interrupted_publication(&fixture.store.inner)
                .unwrap_err()
                .code,
            if denial == 2 {
                "ARTIFACT_MEMORY"
            } else {
                "BUDGET_EXCEEDED"
            }
        );
        assert_eq!(fixture.governor.snapshot().unwrap(), before);
        assert!(fixture.store.contains(&fixture.seed.key).unwrap());
        assert_eq!(
            std::fs::read_dir(fixture._root.path().join("artifacts/quarantine"))
                .unwrap()
                .count(),
            0
        );
        let memory = fixture.memory.clone();
        drop((pressure, prepared, fixture));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn original_verification_expiry_is_not_replaced_by_a_fresh_recovery_deadline() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    drop(
        fixture
            .prepare()
            .unwrap()
            .publish_and_open(&fixture.store)
            .unwrap(),
    );
    let prepared = fixture.prepare().unwrap();
    let expired = fixture.verification.with_budget(|budget| {
        budget.tighten_deadline(Deadline::after(Duration::ZERO));
        Ok(())
    });
    assert_eq!(expired.unwrap_err().code, "DEADLINE_EXCEEDED");
    let before = fixture.governor.snapshot().unwrap();
    assert_eq!(
        prepared
            .quarantine_interrupted_publication(&fixture.store.inner)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(fixture.governor.snapshot().unwrap(), before);
    assert!(fixture.store.contains(&fixture.seed.key).unwrap());
    let memory = fixture.memory.clone();
    drop((prepared, fixture));
    assert_eq!(memory.usage().used, 0);
}
