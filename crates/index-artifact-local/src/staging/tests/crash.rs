use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::{Command, Stdio};

use cognivium_common::Digest;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, FormatVersion, IndexWatermark,
};
use cognivium_testkit::fault::FaultAction;
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};

use super::*;

const CHILD: &str = "COGNIVIUM_STAGING_CLEANUP_CHILD";
const ROOT: &str = "COGNIVIUM_STAGING_CLEANUP_ROOT";
const INDEX: &str = "COGNIVIUM_STAGING_CLEANUP_INDEX";
const OCCURRENCE: &str = "COGNIVIUM_STAGING_CLEANUP_OCCURRENCE";
const MARKER: &str = "COGNIVIUM_STAGING_CLEANUP_MARKER";
const POINTS: [CleanupEvent; 6] = [
    CleanupEvent::BeforeMemberRemove,
    CleanupEvent::MemberRemoved,
    CleanupEvent::MembersSynced,
    CleanupEvent::EmptyDirectorySynced,
    CleanupEvent::DirectoryRemoved,
    CleanupEvent::ParentSynced,
];

fn sentinel_seed() -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse("preserved").unwrap(),
            generation: Generation(1),
        },
        provider: ProviderId::parse("test.cleanup").unwrap(),
        descriptor_digest: Digest::blake3(b"descriptor"),
        config_digest: Digest::blake3(b"config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(1),
            delta_seq: CommitSeq(1),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    }
}

fn prepare(root: &Path) -> LocalArtifactStore {
    let store = LocalArtifactStore::open(root).unwrap();
    store
        .publish(
            sentinel_seed(),
            BTreeMap::from([("data.bin".into(), b"keep".to_vec())]),
        )
        .unwrap();
    let path = candidate(root);
    fs::create_dir(&path).unwrap();
    for id in 0..130 {
        fs::write(path.join(format!("f-{id:05}.bin")), b"partial").unwrap();
    }
    crate::io::sync_directory(&path, &store.device_io, IoContext::maintenance()).unwrap();
    crate::io::sync_directory(
        &root.join(DIRECTORY),
        &store.device_io,
        IoContext::maintenance(),
    )
    .unwrap();
    store
}

fn recover(root: &Path) {
    let store = LocalArtifactStore::open(root).unwrap();
    assert!(
        fs::read_dir(root.join(DIRECTORY))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == LAYOUT_MARKER_DIRECTORY)
    );
    let key = sentinel_seed().key;
    let manifest: cognivium_index_api::ArtifactManifest = serde_json::from_slice(
        &fs::read(store.generation_path(&key).unwrap().join(MANIFEST_FILE)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        store.open(&key, &manifest.manifest_digest).unwrap().files["data.bin"],
        b"keep"
    );
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
    drop(store);
    drop(LocalArtifactStore::open(root).unwrap());
}

#[test]
fn cleanup_member_and_sync_error_or_unwind_preserves_restartability() {
    for point in POINTS {
        let occurrences: &[usize] = if matches!(
            point,
            CleanupEvent::BeforeMemberRemove | CleanupEvent::MemberRemoved
        ) {
            &[1, 65, 130]
        } else {
            &[1]
        };
        for &occurrence in occurrences {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let root = persistent_root();
                let store = prepare(root.path());
                store.cleanup_fault.arm(point, occurrence, action).unwrap();
                let result = catch_unwind(AssertUnwindSafe(|| store.initialize_staging()));
                match action {
                    FaultAction::Error => assert!(result.unwrap().is_err()),
                    FaultAction::Panic => assert!(result.is_err()),
                    FaultAction::Exit => unreachable!(),
                }
                assert!(store.cleanup_fault.was_triggered());
                assert_eq!(store.load_memory_snapshot().memory.used, 0);
                drop(store);
                recover(root.path());
            }
        }
    }
}

fn child() -> ! {
    let path = std::env::var_os(ROOT).unwrap();
    let root = Path::new(&path);
    // Existing orphan must survive open until the test-only cleanup hook is armed.
    let mut store = LocalArtifactStore::open_existing_read_only_with_resources(
        root,
        cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap(),
        crate::ArtifactLoadMemory::isolated(1024 * 1024),
    )
    .unwrap();
    // Test-only deferred initialization: arm before invoking the real writable cleanup.
    store.read_only = false;
    let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
    let occurrence = std::env::var(OCCURRENCE).unwrap().parse::<usize>().unwrap();
    if std::env::var(CHILD).unwrap() == "exit" {
        store
            .cleanup_fault
            .arm(POINTS[index], occurrence, FaultAction::Exit)
            .unwrap();
    } else {
        store
            .cleanup_fault
            .arm_pause(
                POINTS[index],
                occurrence,
                std::env::var_os(MARKER).unwrap().into(),
                b"paused".to_vec(),
            )
            .unwrap();
    }
    store.initialize_staging().unwrap();
    std::process::exit(91)
}

#[cfg(unix)]
#[test]
fn process_termination_inside_member_cleanup_is_recoverable() {
    if std::env::var_os(CHILD).is_some() {
        child();
    }
    use std::os::unix::process::ExitStatusExt;
    for (index, point) in POINTS.iter().enumerate() {
        let occurrences: &[usize] = if matches!(
            point,
            CleanupEvent::BeforeMemberRemove | CleanupEvent::MemberRemoved
        ) {
            &[1, 65, 130]
        } else {
            &[1]
        };
        for &occurrence in occurrences {
            for mode in ["exit", "term", "kill"] {
                let root = persistent_root();
                let artifacts = root.path().join("artifacts");
                drop(prepare(&artifacts));
                let marker = root.path().join("pause");
                let mut child = ChildGuard(Command::new(std::env::current_exe().unwrap())
                    .arg("--exact").arg("staging::tests::crash::process_termination_inside_member_cleanup_is_recoverable")
                    .arg("--nocapture").env(CHILD, mode).env(ROOT, &artifacts).env(INDEX, index.to_string())
                    .env(OCCURRENCE, occurrence.to_string()).env(MARKER, &marker)
                    .stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
                if mode == "exit" {
                    assert_eq!(child.wait().unwrap().code(), Some(86));
                } else {
                    wait_for_pause_marker(&mut child, &marker).unwrap();
                    let signal = if mode == "term" {
                        ChildSignal::Terminate
                    } else {
                        ChildSignal::Kill
                    };
                    let status = signal_and_wait(&mut child, signal).unwrap();
                    assert_eq!(status.signal(), Some(if mode == "term" { 15 } else { 9 }));
                }
                drop(child);
                recover(&artifacts);
            }
        }
    }
}

#[test]
fn staging_drop_uses_its_prepaid_account_with_no_parent_headroom() {
    let root = persistent_root();
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap(),
        crate::ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let staging = OwnedStaging::create(&store, IoContext::maintenance()).unwrap();
    let path = staging.path.clone();
    for id in 0..65 {
        fs::write(path.join(format!("f-{id:05}.bin")), b"partial").unwrap();
    }
    assert_eq!(parent.usage().used, FLAT_CLEANUP_MEMORY_BYTES);
    let pressure = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    drop(staging);
    assert!(!path.exists());
    drop(pressure);
    assert_eq!(parent.usage().used, 0);
}
