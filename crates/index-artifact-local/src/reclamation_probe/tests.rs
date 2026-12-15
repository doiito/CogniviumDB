use super::*;
use crate::{
    ArtifactLoadMemory,
    tests::{artifact_key, files, seed},
};
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};
use std::{fs, time::Duration};

struct Fixture {
    root: tempfile::TempDir,
    store: LocalArtifactStore,
    parent: SharedMemoryBudget,
    digest: Digest,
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
        let digest = store.publish(seed(1), files()).unwrap().manifest_digest;
        Self {
            root,
            store,
            parent,
            digest,
        }
    }
    fn budget(&self) -> ResourceBudget {
        ResourceBudget::new(1, 1024 * 1024, Deadline::after(Duration::from_secs(10)))
    }
    fn probe(&self) -> ArtifactReclamationAvailability {
        self.store
            .probe_reclamation(&artifact_key(1), &self.digest, &mut self.budget())
            .unwrap()
    }
    fn quiet(&self) {
        assert_eq!(self.parent.usage().used, 0);
        assert_eq!(
            self.store.device_io.snapshot().unwrap().inflight_operations,
            0
        );
        assert_eq!(
            fs::read_dir(self.root.path().join("quarantine"))
                .unwrap()
                .count(),
            0
        );
    }
}

#[test]
fn readonly_probe_observes_independent_pins_and_leaves_exact_content_untouched() {
    let fixture = Fixture::new();
    let directory = fixture.store.generation_path(&artifact_key(1)).unwrap();
    let before = fs::read(directory.join(crate::MANIFEST_FILE)).unwrap();
    let io = fixture
        .store
        .device_io
        .observe_scoped_read_operation(
            &fixture.parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        io.run(|| fixture.store.probe_reclamation(
            &artifact_key(1),
            &fixture.digest,
            &mut fixture.budget()
        ))
        .unwrap(),
        ArtifactReclamationAvailability::Available
    );
    let receipt = io.seal().unwrap();
    assert_eq!(receipt.completed_write_bytes, 0);
    assert!(receipt.completed_read_bytes > 0 && receipt.metadata_operations > 0);
    drop(io);
    let peer = LocalArtifactStore::open(fixture.root.path()).unwrap();
    let read = peer.open_range(&artifact_key(1), &fixture.digest).unwrap();
    let source = read.files["postings.bin"].source.clone();
    drop(read);
    drop(peer);
    assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Busy);
    fixture.quiet();
    drop(source);
    assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Available);
    assert_eq!(
        fs::read(directory.join(crate::MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(
        fixture
            .store
            .open(&artifact_key(1), &fixture.digest)
            .unwrap()
            .files,
        files()
    );
    fixture.quiet();
}

#[test]
fn probe_all_resource_refusals_release_fees_and_do_not_retain_exclusive_protection() {
    let fixture = Fixture::new();
    for (candidates, bytes, deadline) in [
        (0, 1024, Deadline::unbounded()),
        (1, 0, Deadline::unbounded()),
        (1, 1024, Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            fixture
                .store
                .probe_reclamation(
                    &artifact_key(1),
                    &fixture.digest,
                    &mut ResourceBudget::new(candidates, bytes, deadline)
                )
                .is_err()
        );
        fixture.quiet();
    }
    let held = fixture
        .parent
        .reserve(fixture.parent.usage().limit)
        .unwrap();
    assert!(
        fixture
            .store
            .probe_reclamation(&artifact_key(1), &fixture.digest, &mut fixture.budget())
            .is_err()
    );
    drop(held);
    for (data, metadata) in [(1, 100), (1024 * 1024, 1)] {
        let io = fixture
            .store
            .device_io
            .observe_scoped_read_operation(
                &fixture.parent,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: data,
                    maximum_metadata_operations: metadata,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        assert!(
            io.run(|| fixture.store.probe_reclamation(
                &artifact_key(1),
                &fixture.digest,
                &mut fixture.budget()
            ))
            .is_err()
        );
        drop(io);
        fixture.quiet();
        assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Available);
    }
    drop(
        fixture
            .store
            .open_range(&artifact_key(1), &fixture.digest)
            .unwrap(),
    );
    fixture.quiet();
}

#[test]
fn wrong_identity_missing_and_symlink_fail_closed_without_quarantine() {
    let fixture = Fixture::new();
    assert!(
        fixture
            .store
            .probe_reclamation(
                &artifact_key(1),
                &Digest::blake3(b"wrong"),
                &mut fixture.budget()
            )
            .is_err()
    );
    assert!(
        fixture
            .store
            .probe_reclamation(&artifact_key(2), &fixture.digest, &mut fixture.budget())
            .is_err()
    );
    let directory = fixture.store.generation_path(&artifact_key(1)).unwrap();
    let original = fixture.root.path().join("saved-generation");
    fs::rename(&directory, &original).unwrap();
    std::os::unix::fs::symlink(&original, &directory).unwrap();
    assert_eq!(
        fixture
            .store
            .probe_reclamation(&artifact_key(1), &fixture.digest, &mut fixture.budget())
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    fs::remove_file(&directory).unwrap();
    fs::rename(&original, &directory).unwrap();
    assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Available);
    fixture.quiet();
}

#[test]
fn independent_process_pin_release_term_and_kill_are_observed_by_new_probe() {
    use cognivium_testkit::process::{
        ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker,
    };
    use std::process::Command;
    for mode in ["release", "term", "kill"] {
        let fixture = Fixture::new();
        let mut child = ChildGuard::start(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "tests::generation_process::generation_pin_child_harness",
                    "--exact",
                    "--ignored",
                    "--nocapture",
                ])
                .env("COGNIVIUM_ARTIFACT_PIN_CHILD_ROOT", fixture.root.path())
                .env(
                    "COGNIVIUM_ARTIFACT_PIN_CHILD_MODE",
                    if mode == "release" { "release" } else { "kill" },
                )
                .env(
                    "COGNIVIUM_ARTIFACT_PIN_CHILD_DIGEST",
                    serde_json::to_string(&fixture.digest).unwrap(),
                ),
        )
        .unwrap();
        wait_for_pause_marker(&mut child, &fixture.root.path().join("ready")).unwrap();
        assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Busy);
        if mode == "release" {
            fs::write(fixture.root.path().join("control"), b"release").unwrap();
            assert!(child.wait().unwrap().success());
        } else {
            let status = signal_and_wait(
                &mut child,
                if mode == "term" {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                },
            )
            .unwrap();
            assert!(!status.success());
        }
        assert_eq!(fixture.probe(), ArtifactReclamationAvailability::Available);
        fixture.quiet();
    }
}
