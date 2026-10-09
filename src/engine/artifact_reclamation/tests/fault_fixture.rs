//! Small fixture oracles: no production recursive scans or synthetic receipts.
use super::*;
pub(super) use cognivium_index_artifact_local::ReclamationFaultPoint as Point;

pub(super) const POINTS: [Point; 7] = [
    Point::ClaimBound,
    Point::BeforeRename,
    Point::Renamed,
    Point::BeforeGenerationsSync,
    Point::GenerationsSynced,
    Point::BeforeQuarantineSync,
    Point::QuarantineSynced,
];
pub(super) const REQUEST_KEY: &str = "reclamation-transition-matrix";

pub(super) fn write_with_report(
    db: &Database,
) -> Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
    let _guard = db.lock_commit()?;
    let operation = discard_operation(db);
    db.commit_integration_with_reclamation_receipt(
        "system",
        REQUEST_KEY,
        Digest::blake3(&serde_json::to_vec(&operation).unwrap()).value,
        operation,
        "reclaim.test",
        "reclaimed.test",
        "reclaim.test",
        2,
    )
}

pub(super) fn assert_failed_terminal(db: &Database, committed: bool) {
    let head = if committed { 8 } else { 7 };
    let state = db.state.read().unwrap();
    assert_eq!(state.commit_seq, head);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, head);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
    for generation in 1..=3 {
        let record = state
            .catalog
            .retention_catalog
            .get(Generation(generation))
            .unwrap()
            .unwrap();
        let expected = if committed && generation < 3 {
            RetentionLifecycleState::Reclaimed
        } else {
            RetentionLifecycleState::Failed
        };
        assert_eq!(record.state, expected);
        assert!(record.artifact.is_some());
    }
    let receipt = state
        .resource
        .integration_idempotency
        .get(&("system".into(), REQUEST_KEY.into()));
    assert_eq!(receipt.is_some(), committed);
    if let Some(receipt) = receipt {
        assert_eq!(receipt.commit_seq, head);
    }
}

pub(super) type Inventory = BTreeMap<(u64, String), (u64, Digest)>;

/// Verify the actual union of original and quarantine namespaces, including
/// manifest binding, every payload digest and duplicate generation rejection.
pub(super) fn inventory(root: &Path, index: &str) -> (Inventory, BTreeSet<u64>) {
    let mut files = BTreeMap::new();
    let mut moved = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let index_hash = Digest::blake3(index.as_bytes()).value;
    for (namespace, prefix) in [
        ("generations", format!("i-{index_hash}-g-")),
        ("quarantine", format!("q-{index_hash}-g-")),
    ] {
        for entry in fs::read_dir(root.join("index-artifacts").join(namespace)).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if !name.to_str().unwrap().starts_with(&prefix) {
                continue;
            }
            assert!(entry.file_type().unwrap().is_dir());
            let manifest_path = entry.path().join("MANIFEST.json");
            let manifest: cognivium_index_api::ArtifactManifest =
                serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
            assert_eq!(manifest.body.seed.key.index_id.as_str(), index);
            assert_eq!(
                manifest.manifest_digest,
                Digest::blake3(&serde_json::to_vec(&manifest.body).unwrap())
            );
            let generation = manifest.body.seed.key.generation.0;
            assert!(
                name.to_str()
                    .unwrap()
                    .starts_with(&format!("{prefix}{generation:020}"))
            );
            assert!(
                seen.insert(generation),
                "duplicate generation in namespaces"
            );
            if namespace == "quarantine" {
                moved.insert(generation);
            }
            let mut leaf_count = 0;
            for leaf in fs::read_dir(entry.path()).unwrap() {
                let leaf = leaf.unwrap();
                assert!(leaf.file_type().unwrap().is_file());
                let name = leaf.file_name().into_string().unwrap();
                let bytes = fs::read(leaf.path()).unwrap();
                let length = bytes.len() as u64;
                let digest = Digest::blake3(&bytes);
                if name != "MANIFEST.json" {
                    let expected = &manifest.body.files[&name];
                    assert_eq!(length, expected.bytes);
                    assert_eq!(digest, expected.digest);
                }
                assert!(files.insert((generation, name), (length, digest)).is_none());
                leaf_count += 1;
            }
            assert_eq!(leaf_count, manifest.body.files.len() + 1);
        }
    }
    (files, moved)
}

pub(super) fn bytes_for(files: &Inventory, generation: u64) -> u64 {
    files
        .iter()
        .filter(|((found, _), _)| *found == generation)
        .map(|(_, (bytes, _))| bytes)
        .sum()
}

/// Startup must finish committed debt without losing any manifest or payload.
/// The stopped writer's placement is not the placement after writable recovery.
pub(super) fn assert_recovered_artifacts(
    db: &Database,
    root: &Path,
    original: &Inventory,
    bindings: &[Digest; 3],
    committed: bool,
) {
    let (files, moved) = inventory(root, failed_key(1).index_id.as_str());
    assert_eq!(&files, original);
    let expected = if committed {
        BTreeSet::from([1, 2])
    } else {
        BTreeSet::new()
    };
    assert_eq!(moved, expected);
    for generation in 1..=3 {
        let present = db.artifact_store.contains(&failed_key(generation)).unwrap();
        assert_eq!(present, !moved.contains(&generation));
        if present {
            let artifact = db
                .artifact_store
                .open(
                    &failed_key(generation),
                    &bindings[(generation - 1) as usize],
                )
                .unwrap();
            assert_eq!(
                artifact.files["fixture.bin"],
                format!("generation-{generation}").as_bytes()
            );
            drop(artifact);
        }
    }
    quiet(db);
}

pub(super) fn quiet(db: &Database) {
    assert_eq!(db.artifact_store.load_memory_snapshot().memory.used, 0);
    let snapshot = db.resource_governor.device_io().snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    assert!(snapshot.classes.values().all(|class| class.queued == 0));
}

pub(super) fn index_policy() -> IndexReclaimRequest {
    IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 16,
        quarantine_grace_seconds: 3600,
    }
}

/// Stops without continuing the remainder of a batch (panic/exit/signal).
pub(super) fn moved_before_stop(point: Point, occurrence: u64) -> BTreeSet<u64> {
    let count = match point {
        Point::ClaimBound => 0,
        Point::BeforeRename => occurrence - 1,
        _ => occurrence,
    };
    (1..=count).collect()
}
