//! Exact physical publication identity; durable Building authorization is external.
use super::*;
use crate::ReclamationFaultPoint as Point;
use cognivium_testkit::fault::FaultAction;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(unix)]
mod process;

const POINTS: [Point; 7] = [
    Point::ClaimBound,
    Point::BeforeRename,
    Point::Renamed,
    Point::BeforeGenerationsSync,
    Point::GenerationsSynced,
    Point::BeforeQuarantineSync,
    Point::QuarantineSynced,
];

type Inventory = BTreeMap<(u64, String), Vec<u8>>;

fn inventory(root: &std::path::Path) -> (Inventory, BTreeSet<u64>) {
    let mut result = BTreeMap::new();
    let mut moved = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for namespace in ["generations", "quarantine"] {
        for entry in fs::read_dir(root.join(namespace)).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_dir());
            let manifest: crate::ArtifactManifest =
                serde_json::from_slice(&fs::read(entry.path().join(crate::MANIFEST_FILE)).unwrap())
                    .unwrap();
            let generation = manifest.body.seed.key.generation.0;
            assert!(seen.insert(generation));
            assert_eq!(
                manifest.manifest_digest,
                Digest::blake3(&serde_json::to_vec(&manifest.body).unwrap())
            );
            if namespace == "quarantine" {
                moved.insert(generation);
            }
            for file in fs::read_dir(entry.path()).unwrap() {
                let file = file.unwrap();
                assert!(file.file_type().unwrap().is_file());
                let name = file.file_name().into_string().unwrap();
                let bytes = fs::read(file.path()).unwrap();
                if name != crate::MANIFEST_FILE {
                    assert_eq!(bytes.len() as u64, manifest.body.files[&name].bytes);
                    assert_eq!(Digest::blake3(&bytes), manifest.body.files[&name].digest);
                }
                assert!(result.insert((generation, name), bytes).is_none());
            }
        }
    }
    (result, moved)
}

fn claim<'a>(
    fixture: &'a Fixture,
    budget: &mut ResourceBudget,
) -> Result<Box<dyn ArtifactReclamationClaim + 'a>> {
    fixture
        .store
        .claim_interrupted_publication(&fixture.manifest.body.seed, budget)
}

#[test]
fn exact_seed_claim_retains_real_digest_and_blocks_independent_readers_until_drop() {
    let fixture = Fixture::new();
    let original = inventory(fixture.root.path());
    let before = fixture.bytes_read();
    let mut budget = fixture.budget();
    let held = claim(&fixture, &mut budget).unwrap();
    assert_eq!(held.key(), &fixture.manifest.body.seed.key);
    assert_eq!(held.manifest_digest(), fixture.digest());
    assert_eq!(held.reserved_memory_bytes(), fixture.parent.usage().used);
    assert_eq!(fixture.bytes_read() - before, fixture.manifest_len());
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 0);
    let reader = LocalArtifactStore::open(fixture.root.path()).unwrap();
    assert_eq!(
        reader
            .open_range(&artifact_key(1), fixture.digest())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    drop(held);
    drop(
        reader
            .open_range(&artifact_key(1), fixture.digest())
            .unwrap(),
    );
    assert_eq!(inventory(fixture.root.path()), original);
    fixture.quiet();
}

#[test]
fn every_frozen_seed_field_conflict_preserves_all_content_and_refunds_claim() {
    let fixture = Fixture::new();
    let original = inventory(fixture.root.path());
    for field in 0..11 {
        let mut seed = fixture.manifest.body.seed.clone();
        match field {
            0 => seed.format.major += 1,
            1 => seed.format.minor += 1,
            2 => seed.key.index_id = cognivium_types::IndexId::parse("foreign").unwrap(),
            3 => seed.key.generation.0 += 1,
            4 => seed.provider = cognivium_types::ProviderId::parse("foreign").unwrap(),
            5 => seed.descriptor_digest = Digest::blake3(b"foreign-descriptor"),
            6 => seed.config_digest = Digest::blake3(b"foreign-config"),
            7 => seed.watermark.base_seq.0 -= 1,
            8 => seed.watermark.delta_seq.0 += 1,
            9 => seed.watermark.schema_generation.0 += 1,
            10 => seed.watermark.policy_generation.0 += 1,
            _ => unreachable!(),
        }
        let error = fixture
            .store
            .claim_interrupted_publication(&seed, &mut fixture.budget())
            .unwrap_err();
        assert_eq!(
            error.code,
            if field == 2 || field == 3 {
                "ARTIFACT_IO"
            } else {
                "ARTIFACT_PUBLICATION_CONFLICT"
            },
            "field {field}"
        );
        assert_eq!(inventory(fixture.root.path()), original);
        fixture.quiet();
    }
}

#[test]
fn corrupt_manifest_and_reforged_seed_do_not_authorize_a_move() {
    let fixture = Fixture::new();
    let mut forged = fixture.manifest.clone();
    forged.body.seed.provider = cognivium_types::ProviderId::parse("forged").unwrap();
    forged.manifest_digest = Digest::blake3(&serde_json::to_vec(&forged.body).unwrap());
    for (bytes, code) in [
        (
            serde_json::to_vec(&forged).unwrap(),
            "ARTIFACT_PUBLICATION_CONFLICT",
        ),
        (b"{}".to_vec(), "ARTIFACT_CORRUPT"),
        (
            serde_json::to_vec(&crate::ArtifactManifest {
                manifest_digest: Digest::blake3(b"wrong"),
                ..fixture.manifest.clone()
            })
            .unwrap(),
            "ARTIFACT_CORRUPT",
        ),
    ] {
        fs::write(fixture.manifest_path(), &bytes).unwrap();
        let before = fixture.bytes_read();
        assert_eq!(
            claim(&fixture, &mut fixture.budget()).unwrap_err().code,
            code
        );
        assert_eq!(fixture.bytes_read() - before, bytes.len() as u64);
        assert_eq!(fs::read(fixture.manifest_path()).unwrap(), bytes);
        fixture.no_quarantine();
        fixture.quiet();
    }
}

#[test]
fn candidate_io_deadline_parent_and_invalid_seed_refuse_before_filesystem_work() {
    let fixture = Fixture::new();
    for (candidates, bytes, until, code) in [
        (0, 1024, deadline(), "BUDGET_EXCEEDED"),
        (1, 0, deadline(), "BUDGET_EXCEEDED"),
        (
            1,
            1024,
            Deadline::after(Duration::ZERO),
            "DEADLINE_EXCEEDED",
        ),
    ] {
        let before = fixture.store.device_io.snapshot().unwrap();
        assert_eq!(
            claim(&fixture, &mut ResourceBudget::new(candidates, bytes, until))
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
        fixture.quiet();
    }
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - 1)
        .unwrap();
    let before = fixture.store.device_io.snapshot().unwrap();
    assert_eq!(
        claim(&fixture, &mut fixture.budget()).unwrap_err().code,
        "ARTIFACT_MEMORY"
    );
    for field in 0..4 {
        let mut seed = fixture.manifest.body.seed.clone();
        match field {
            0 => seed.key.generation.0 = 0,
            1 => seed.format.major = 0,
            2 => seed.config_digest.algorithm = "sha256".into(),
            3 => seed.watermark.policy_generation.0 = 0,
            _ => unreachable!(),
        }
        let mut budget = fixture.budget();
        assert!(
            fixture
                .store
                .claim_interrupted_publication(&seed, &mut budget)
                .is_err()
        );
        assert_eq!(budget.remaining_candidates(), 1);
    }
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
    drop(pressure);
    fixture.quiet();
    fixture.no_quarantine();
}

#[test]
fn escaped_reader_pin_blocks_recovery_then_same_seed_can_be_quarantined() {
    let fixture = Fixture::new();
    let original = inventory(fixture.root.path()).0;
    let reader = LocalArtifactStore::open(fixture.root.path()).unwrap();
    let range = reader
        .open_range(&artifact_key(1), fixture.digest())
        .unwrap();
    let source = range.files["postings.bin"].source.clone();
    drop((reader, range));
    let before = fixture.bytes_read();
    assert_eq!(
        claim(&fixture, &mut fixture.budget()).unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(fixture.bytes_read(), before);
    drop(source);
    let held = claim(&fixture, &mut fixture.budget()).unwrap();
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - held.reserved_memory_bytes())
        .unwrap();
    let receipt = held.quarantine("interrupted before Ready").unwrap();
    assert_eq!(
        receipt.moved_bytes,
        original
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum::<u64>()
    );
    let (files, moved) = inventory(fixture.root.path());
    assert_eq!(files, original);
    assert_eq!(moved, BTreeSet::from([1]));
    drop(pressure);
    fixture.quiet();
}

#[test]
fn readonly_and_original_scoped_metadata_limit_cannot_escape_into_recovery() {
    let fixture = Fixture::new();
    let reader = LocalArtifactStore::open_existing_read_only_with_resources(
        fixture.root.path(),
        fixture.store.device_io.clone(),
        ArtifactLoadMemory::new(fixture.parent.clone()),
    )
    .unwrap();
    let before = fixture.store.device_io.snapshot().unwrap();
    assert_eq!(
        reader
            .claim_interrupted_publication(&fixture.manifest.body.seed, &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_READ_ONLY"
    );
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
    for readonly in [true, false] {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: fixture.manifest_len() + 1,
            maximum_metadata_operations: 2,
        };
        let scope = if readonly {
            fixture
                .store
                .device_io
                .observe_scoped_read_operation(&memory, limits, deadline())
        } else {
            fixture
                .store
                .device_io
                .observe_scoped_operation(&memory, limits, deadline())
        }
        .unwrap();
        assert_eq!(
            scope
                .run(|| claim(&fixture, &mut fixture.budget()))
                .unwrap_err()
                .code,
            if readonly {
                "IO_OPERATION_READ_ONLY"
            } else {
                "IO_OPERATION_LIMIT"
            }
        );
        assert_eq!(
            scope.seal().unwrap().metadata_operations,
            if readonly { 0 } else { 2 }
        );
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn missing_eof_probe_and_manifest_memory_refuse_before_content_reads() {
    let fixture = Fixture::new();
    let before = fixture.bytes_read();
    let mut budget = ResourceBudget::new(1, fixture.manifest_len(), deadline());
    assert_eq!(
        claim(&fixture, &mut budget).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(fixture.bytes_read(), before);
    fixture.quiet();
    let held = claim(&fixture, &mut fixture.budget()).unwrap();
    let charge = held.reserved_memory_bytes();
    drop(held);
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - charge - 1)
        .unwrap();
    let before = fixture.bytes_read();
    assert_eq!(
        claim(&fixture, &mut fixture.budget()).unwrap_err().code,
        "ARTIFACT_MEMORY"
    );
    assert_eq!(fixture.bytes_read(), before);
    assert_eq!(fixture.parent.usage().used, pressure.bytes());
    drop(pressure);
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn escaped_recovery_claim_preserves_original_scoped_cap_on_another_thread() {
    let fixture = Fixture::new();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let scope = fixture
        .store
        .device_io
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: fixture.manifest_len() + 1,
                maximum_metadata_operations: 8,
            },
            deadline(),
        )
        .unwrap();
    let held = scope
        .run(|| claim(&fixture, &mut fixture.budget()))
        .unwrap();
    assert_eq!(scope.receipt().unwrap().metadata_operations, 8);
    drop(scope);
    assert_eq!(memory.usage().used, OPERATION_OBSERVER_MEMORY_BYTES);
    let before = fixture.store.device_io.snapshot().unwrap();
    let error = std::thread::scope(|threads| {
        threads
            .spawn(move || held.quarantine("interrupted"))
            .join()
            .unwrap()
    })
    .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_LIMIT");
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
    assert_eq!(memory.usage().used, 0);
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn every_real_recovery_boundary_error_and_unwind_preserves_both_namespaces() {
    let mut scenes = 0;
    for point in POINTS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let fixture = Fixture::new();
            let preserved = fixture.store.publish(seed(2), files()).unwrap();
            let original = inventory(fixture.root.path()).0;
            fixture
                .store
                .reclamation_faults()
                .arm(point, 1, action)
                .unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                claim(&fixture, &mut fixture.budget())?.quarantine("interrupted before Ready")
            }));
            assert!(fixture.store.reclamation_faults().was_triggered());
            if matches!(action, FaultAction::Error) {
                assert!(result.unwrap().is_err());
            } else {
                assert!(result.is_err());
            }
            let (content, moved) = inventory(fixture.root.path());
            assert_eq!(content, original);
            assert_eq!(
                moved,
                if matches!(point, Point::ClaimBound | Point::BeforeRename) {
                    BTreeSet::new()
                } else {
                    BTreeSet::from([1])
                }
            );
            drop(
                fixture
                    .store
                    .open_range(&artifact_key(2), &preserved.manifest_digest)
                    .unwrap(),
            );
            fixture.quiet();
            scenes += 1;
        }
    }
    assert_eq!(scenes, 14);
}
