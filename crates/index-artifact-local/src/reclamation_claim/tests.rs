use std::{
    fs,
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoClass, OPERATION_OBSERVER_MEMORY_BYTES,
};

use super::*;
use crate::{
    ArtifactLoadMemory,
    tests::{artifact_key, files, seed},
};

mod interrupted;

struct Fixture {
    root: tempfile::TempDir,
    store: LocalArtifactStore,
    parent: SharedMemoryBudget,
    manifest: crate::ArtifactManifest,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = LocalArtifactStore::open_with_resources(
            root.path(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            ArtifactLoadMemory::new(parent.clone()),
        )
        .unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        Self {
            root,
            store,
            parent,
            manifest,
        }
    }

    fn digest(&self) -> &Digest {
        &self.manifest.manifest_digest
    }
    fn directory(&self) -> std::path::PathBuf {
        self.store.generation_path(&artifact_key(1)).unwrap()
    }
    fn manifest_path(&self) -> std::path::PathBuf {
        self.directory().join(crate::MANIFEST_FILE)
    }
    fn manifest_len(&self) -> u64 {
        fs::metadata(self.manifest_path()).unwrap().len()
    }
    fn bytes_read(&self) -> u64 {
        self.store
            .device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .map(|class| class.completed_bytes_total)
            .sum()
    }
    fn budget(&self) -> ResourceBudget {
        ResourceBudget::new(1, self.manifest_len() + 1, deadline())
    }
    fn quiet(&self) {
        assert_eq!(self.parent.usage().used, 0);
        let snapshot = self.store.device_io.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert!(snapshot.classes.values().all(|class| class.queued == 0));
    }
    fn no_quarantine(&self) {
        assert_eq!(
            fs::read_dir(self.root.path().join("quarantine"))
                .unwrap()
                .count(),
            0
        );
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(10))
}
fn expire(deadline: Deadline) {
    while deadline.check().is_ok() {
        std::thread::yield_now();
    }
}

#[test]
fn acquired_identity_blocks_new_readers_exports_and_independent_reclaimers() {
    let fixture = Fixture::new();
    let before = fixture.bytes_read();
    let mut budget = fixture.budget();
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut budget)
        .unwrap();
    assert_eq!(claim.key(), &artifact_key(1));
    assert_eq!(claim.manifest_digest(), fixture.digest());
    assert_eq!(fixture.parent.usage().used, claim.reserved_memory_bytes());
    assert_eq!(fixture.bytes_read() - before, fixture.manifest_len());
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 0);
    let reader = LocalArtifactStore::open(fixture.root.path().join(".")).unwrap();
    assert_eq!(
        reader
            .open(&artifact_key(1), fixture.digest())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(
        reader
            .open_range(&artifact_key(1), fixture.digest())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(
        reader
            .export_view(&artifact_key(1), fixture.digest())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(
        reader
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    fixture.no_quarantine();
    drop(claim);
    drop(
        reader
            .open_range(&artifact_key(1), fixture.digest())
            .unwrap(),
    );
    fixture.quiet();
}

#[test]
fn escaped_source_prevents_claim_then_prepaid_consumption_has_actual_receipt() {
    let fixture = Fixture::new();
    let reader = LocalArtifactStore::open(fixture.root.path()).unwrap();
    let snapshot = reader
        .open_range(&artifact_key(1), fixture.digest())
        .unwrap();
    let source = snapshot.files["postings.bin"].source.clone();
    drop(snapshot);
    drop(reader);
    let before = fixture.bytes_read();
    let error = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_GENERATION_BUSY");
    assert!(error.retryable);
    assert_eq!(fixture.bytes_read(), before);
    fixture.quiet();
    let mut bytes = [0; 5];
    source.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 2, 3, 5, 8]);
    drop(source);
    let expected = fixture.manifest_len()
        + files()
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum::<u64>();
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
        .unwrap();
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - claim.reserved_memory_bytes() - 1)
        .unwrap();
    let before = fixture.bytes_read();
    let rejected = fixture.store.load_memory_snapshot().rejections;
    assert_eq!(
        claim.quarantine("durably reclaimed").unwrap().moved_bytes,
        expected
    );
    assert_eq!(fixture.bytes_read(), before);
    assert_eq!(fixture.store.load_memory_snapshot().rejections, rejected);
    assert_eq!(fixture.parent.usage().used, pressure.bytes());
    assert!(!fixture.store.contains(&artifact_key(1)).unwrap());
    let entry = fs::read_dir(fixture.root.path().join("quarantine"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    for (name, bytes) in files() {
        assert_eq!(fs::read(entry.path().join(name)).unwrap(), bytes);
    }
    drop(pressure);
    fixture.quiet();
}

#[test]
fn wrong_digest_reforged_seed_key_and_invalid_json_fail_without_payload_reads() {
    let fixture = Fixture::new();
    let wrong = Digest::blake3(b"not bound");
    let before = fixture.bytes_read();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), &wrong, &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(fixture.bytes_read() - before, fixture.manifest_len());
    let mut forged = fixture.manifest.clone();
    forged.body.seed.key = artifact_key(2);
    forged.manifest_digest = Digest::blake3(&serde_json::to_vec(&forged.body).unwrap());
    fs::write(
        fixture.manifest_path(),
        serde_json::to_vec(&forged).unwrap(),
    )
    .unwrap();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(
                &artifact_key(1),
                &forged.manifest_digest,
                &mut fixture.budget()
            )
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(
        fixture
            .store
            .export_view(&artifact_key(1), &forged.manifest_digest)
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    fs::write(fixture.manifest_path(), b"{}").unwrap();
    let before = fixture.bytes_read();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(fixture.bytes_read() - before, 2);
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn candidates_probe_and_expired_deadline_fail_before_any_filesystem_admission() {
    let fixture = Fixture::new();
    for (candidates, bytes, until, expected) in [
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
        let mut budget = ResourceBudget::new(candidates, bytes, until);
        assert_eq!(
            fixture
                .store
                .claim_reclamation(&artifact_key(1), fixture.digest(), &mut budget)
                .unwrap_err()
                .code,
            expected
        );
        assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
        fixture.quiet();
    }
    fixture.no_quarantine();
}

#[test]
fn insufficient_eof_probe_or_manifest_memory_never_reads_data() {
    let fixture = Fixture::new();
    let before = fixture.bytes_read();
    let mut budget = ResourceBudget::new(1, fixture.manifest_len(), deadline());
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut budget)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(fixture.bytes_read(), before);
    fixture.quiet();
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
        .unwrap();
    let charge = claim.reserved_memory_bytes();
    drop(claim);
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - charge - 1)
        .unwrap();
    let before = fixture.bytes_read();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_MEMORY"
    );
    assert_eq!(fixture.bytes_read(), before);
    assert_eq!(fixture.parent.usage().used, pressure.bytes());
    drop(pressure);
    fixture.quiet();
}

#[test]
fn claim_parent_rejection_precedes_metadata_and_invalid_identity_precedes_charge() {
    let fixture = Fixture::new();
    let pressure = fixture
        .parent
        .reserve(fixture.parent.usage().limit - 1)
        .unwrap();
    let before = fixture.store.device_io.snapshot().unwrap();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_MEMORY"
    );
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(0), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "INVALID_ARTIFACT_KEY"
    );
    let invalid = Digest {
        algorithm: "sha256".into(),
        value: Digest::blake3(b"a").value,
    };
    assert_eq!(
        fixture
            .store
            .claim_reclamation(&artifact_key(1), &invalid, &mut fixture.budget())
            .unwrap_err()
            .code,
        "INVALID_ARTIFACT_DIGEST"
    );
    assert_eq!(fixture.parent.usage().used, pressure.bytes());
    drop(pressure);
    fixture.quiet();
}

#[test]
fn readonly_and_exhausted_metadata_scopes_cannot_acquire_mutating_claims() {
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
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_READ_ONLY"
    );
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), before);
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: fixture.manifest_len() + 1,
        maximum_metadata_operations: 2,
    };
    let scope = fixture
        .store
        .device_io
        .observe_scoped_read_operation(&memory, limits, deadline())
        .unwrap();
    let before = fixture.bytes_read();
    assert_eq!(
        scope
            .run(|| fixture.store.claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut fixture.budget()
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_READ_ONLY"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    drop(scope);
    let scope = fixture
        .store
        .device_io
        .observe_scoped_operation(&memory, limits, deadline())
        .unwrap();
    assert_eq!(
        scope
            .run(|| fixture.store.claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut fixture.budget()
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 2);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(fixture.bytes_read(), before);
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn exact_inventory_cap_and_one_extra_entry_preserve_bounded_receipts_and_quanta() {
    for (extra, certifiable) in [
        (crate::MAX_ARTIFACT_FILES - 2, true),
        (crate::MAX_ARTIFACT_FILES - 1, false),
    ] {
        let fixture = Fixture::new();
        // Three original entries; zero-length extra files exercise the exact
        // flat-inventory limit without reading or retaining a payload corpus.
        for index in 0..extra {
            fs::write(fixture.directory().join(format!("extra-{index:05}")), []).unwrap();
        }
        let claim = fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap();
        let expected = if certifiable {
            fixture.manifest_len()
                + files()
                    .values()
                    .map(|bytes| bytes.len() as u64)
                    .sum::<u64>()
        } else {
            0
        };
        let before = fixture.store.device_io.snapshot().unwrap();
        let before_read = fixture.bytes_read();
        assert_eq!(
            claim.quarantine("inventory-boundary").unwrap().moved_bytes,
            expected
        );
        let after = fixture.store.device_io.snapshot().unwrap();
        // Namespace open/lock/initial identities (7), source identity (2),
        // three namespace checks (6), inventory open, rename and two syncs.
        let batches = (crate::MAX_ARTIFACT_FILES + 1).div_ceil(64) as u64;
        assert_eq!(
            after.classes[&IoClass::Maintenance].metadata_admitted_total
                - before.classes[&IoClass::Maintenance].metadata_admitted_total,
            batches + 19
        );
        assert_eq!(fixture.bytes_read(), before_read);
        fixture.quiet();
    }
}

#[test]
fn escaped_claim_keeps_original_metadata_cap_and_parent_account_on_another_thread() {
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
    let claim = scope
        .run(|| {
            fixture.store.claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut fixture.budget(),
            )
        })
        .unwrap();
    assert_eq!(scope.receipt().unwrap().metadata_operations, 8);
    drop(scope);
    assert_eq!(memory.usage().used, OPERATION_OBSERVER_MEMORY_BYTES);
    let before = fixture.store.device_io.snapshot().unwrap();
    let error = std::thread::scope(|threads| {
        threads
            .spawn(move || claim.quarantine("committed"))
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
fn escaped_claim_preserves_stricter_outer_deadline() {
    let fixture = Fixture::new();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let until = Deadline::after(Duration::from_secs(1));
    let scope = fixture
        .store
        .device_io
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: fixture.manifest_len() + 1,
                maximum_metadata_operations: 64,
            },
            until,
        )
        .unwrap();
    let claim = scope
        .run(|| {
            fixture.store.claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut fixture.budget(),
            )
        })
        .unwrap();
    drop(scope);
    expire(until);
    assert_eq!(
        claim.quarantine("expired after WAL").unwrap_err().code,
        "IO_OPERATION_DEADLINE"
    );
    assert_eq!(memory.usage().used, 0);
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn drop_unwind_and_caller_deadline_expiry_release_exclusive_without_moving() {
    let fixture = Fixture::new();
    let failed = catch_unwind(AssertUnwindSafe(|| {
        let _claim = fixture
            .store
            .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
            .unwrap();
        panic!("intentional bound owner unwind");
    }));
    assert!(failed.is_err());
    fixture.quiet();
    let until = Deadline::after(Duration::from_secs(1));
    let mut budget = ResourceBudget::new(1, fixture.manifest_len() + 1, until);
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut budget)
        .unwrap();
    expire(until);
    let before = fixture.store.device_io.snapshot().unwrap();
    assert_eq!(
        claim.quarantine("late").unwrap_err().code,
        "IO_ADMISSION_TIMEOUT"
    );
    // Expired admission performs no I/O, but ADR-0427 counts the refusal.
    // Compare every other field exactly; do not weaken this to just a code.
    let mut expected = before;
    let maintenance = expected.classes.get_mut(&IoClass::Maintenance).unwrap();
    maintenance.timed_out_total = maintenance.timed_out_total.checked_add(1).unwrap();
    assert_eq!(fixture.store.device_io.snapshot().unwrap(), expected);
    fixture.no_quarantine();
    fixture.quiet();
    drop(
        fixture
            .store
            .open_range(&artifact_key(1), fixture.digest())
            .unwrap(),
    );
    fixture.quiet();
}

#[test]
fn held_claim_refuses_rebound_inode_and_shared_guard_is_not_delete_authority() {
    let fixture = Fixture::new();
    let directory = fixture.directory();
    let shared = GenerationProtection::acquire(
        &fixture.store,
        &directory,
        FileLockMode::Shared,
        fixture.store.io_context(),
    )
    .unwrap();
    assert_eq!(
        crate::quarantine::move_generation_with_claim(
            &fixture.store,
            &artifact_key(1),
            "not exclusive",
            &shared
        )
        .unwrap_err()
        .code,
        "ARTIFACT_CLAIM_MODE"
    );
    drop(shared);
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
        .unwrap();
    let moved = fixture.root.path().join("renamed");
    fs::rename(&directory, &moved).unwrap();
    fs::create_dir(&directory).unwrap();
    assert_eq!(
        claim.quarantine("wrong inode").unwrap_err().code,
        "ARTIFACT_GENERATION_CHANGED"
    );
    assert_eq!(
        fs::read(moved.join("postings.bin")).unwrap(),
        files()["postings.bin"]
    );
    fixture.no_quarantine();
    fixture.quiet();
}

#[test]
fn claim_binds_manifest_not_payload_health_and_unknown_topology_reports_no_bytes() {
    let fixture = Fixture::new();
    fs::write(fixture.directory().join("postings.bin"), [9; 5]).unwrap();
    let before = fixture.bytes_read();
    let claim = fixture
        .store
        .claim_reclamation(&artifact_key(1), fixture.digest(), &mut fixture.budget())
        .unwrap();
    assert_eq!(fixture.bytes_read() - before, fixture.manifest_len());
    // Raw administrator mutation is outside the cooperating-lock sandbox;
    // even then, no guessed or recursively estimated receipt is returned.
    fs::create_dir(fixture.directory().join("unexpected")).unwrap();
    fs::write(
        fixture.directory().join("unexpected/nested"),
        b"not in manifest",
    )
    .unwrap();
    assert_eq!(
        claim.quarantine("corrupt generation").unwrap().moved_bytes,
        0
    );
    assert!(!fixture.store.contains(&artifact_key(1)).unwrap());
    fixture.quiet();
}

#[cfg(unix)]
#[test]
fn manifest_and_generation_symlinks_are_rejected_without_data_reads() {
    let fixture = Fixture::new();
    let saved = fixture.root.path().join("saved-manifest");
    fs::rename(fixture.manifest_path(), &saved).unwrap();
    std::os::unix::fs::symlink(&saved, fixture.manifest_path()).unwrap();
    let before = fixture.bytes_read();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut ResourceBudget::new(1, 4096, deadline())
            )
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(fixture.bytes_read(), before);
    let directory = fixture.directory();
    let moved = fixture.root.path().join("saved-generation");
    fs::rename(&directory, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, &directory).unwrap();
    assert_eq!(
        fixture
            .store
            .claim_reclamation(
                &artifact_key(1),
                fixture.digest(),
                &mut ResourceBudget::new(1, 4096, deadline())
            )
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(fixture.bytes_read(), before);
    fixture.no_quarantine();
    fixture.quiet();
}
