//! Real process ownership; the ignored entry is a child harness, not coverage.
use super::*;
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const ROOT_ENV: &str = "COGNIVIUM_ARTIFACT_PIN_CHILD_ROOT";
const MODE_ENV: &str = "COGNIVIUM_ARTIFACT_PIN_CHILD_MODE";
const DIGEST_ENV: &str = "COGNIVIUM_ARTIFACT_PIN_CHILD_DIGEST";
const CHILD_TEST: &str = "tests::generation_process::generation_pin_child_harness";

#[test]
#[ignore = "explicit child harness: requires an owned persistent root and mode"]
fn generation_pin_child_harness() {
    let root = std::env::var_os(ROOT_ENV).expect("explicit child root required");
    let root = Path::new(&root);
    let mode = std::env::var(MODE_ENV).expect("explicit child mode required");
    assert!(matches!(mode.as_str(), "release" | "exit" | "kill"));
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root,
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let expected: Digest = serde_json::from_str(
        &std::env::var(DIGEST_ENV).expect("explicit parent manifest identity required"),
    )
    .unwrap();
    let snapshot = store.open_range(&artifact_key(1), &expected).unwrap();
    let source = snapshot.files["postings.bin"].source.clone();
    drop(snapshot);
    drop(store);
    let mut bytes = [0; 5];
    source.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 2, 3, 5, 8]);
    assert!(parent.usage().used > 0);
    fs::write(root.join("ready"), b"escaped-source-held").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if root.join("control").try_exists().unwrap() {
            source.read_exact_at(0, &mut bytes).unwrap();
            assert_eq!(bytes, [1, 2, 3, 5, 8]);
            match mode.as_str() {
                "release" => {
                    drop(source);
                    assert_eq!(parent.usage().used, 0);
                    return;
                }
                "exit" => std::process::exit(86),
                _ => panic!("kill mode must end with the actual signal"),
            }
        }
        assert!(
            Instant::now() < deadline,
            "child control deadline exhausted"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn assert_busy(store: &LocalArtifactStore, root: &Path) {
    let rejected = store.quarantine(&artifact_key(1), "retired").unwrap_err();
    assert_eq!(rejected.code, "ARTIFACT_GENERATION_BUSY");
    assert!(rejected.retryable);
    assert!(store.contains(&artifact_key(1)).unwrap());
    assert_eq!(fs::read_dir(root.join("quarantine")).unwrap().count(), 0);
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}

fn process_case(mode: &str) {
    let directory = tempfile::Builder::new()
        .prefix(".cognivium-artifact-pin-process-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let root = directory.path();
    let writer = LocalArtifactStore::open(root).unwrap();
    let manifest = writer.publish(seed(1), files()).unwrap();
    let mut child = ChildGuard::start(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", CHILD_TEST, "--nocapture"])
            .env(ROOT_ENV, root)
            .env(MODE_ENV, mode)
            .env(
                DIGEST_ENV,
                serde_json::to_string(&manifest.manifest_digest).unwrap(),
            ),
    )
    .unwrap();
    wait_for_pause_marker(&mut child, &root.join("ready")).unwrap();
    assert!(child.0.try_wait().unwrap().is_none());
    assert_eq!(
        fs::read(root.join("ready")).unwrap(),
        b"escaped-source-held"
    );
    let reclaimer = LocalArtifactStore::open(root).unwrap();
    let alias = LocalArtifactStore::open(root.join(".")).unwrap();
    assert_busy(&reclaimer, root);
    assert_busy(&alias, root);

    // A second independent reader is allowed. Its escaped source must outlive
    // the child's exit and keep the generation unavailable for reclamation.
    let reader = LocalArtifactStore::open(root).unwrap();
    let snapshot = reader
        .open_range(&artifact_key(1), &manifest.manifest_digest)
        .unwrap();
    let surviving_source = snapshot.files["postings.bin"].source.clone();
    drop(snapshot);
    let status = if mode == "kill" {
        signal_and_wait(&mut child, ChildSignal::Kill).unwrap()
    } else {
        fs::write(root.join("control"), mode.as_bytes()).unwrap();
        child.wait().unwrap()
    };
    match mode {
        "kill" => assert_eq!(status.signal(), Some(9)),
        "exit" => assert_eq!(status.code(), Some(86)),
        "release" => assert!(status.success(), "actual child failed: {status}"),
        _ => unreachable!(),
    }
    assert_busy(&reclaimer, root);
    let mut bytes = [0; 5];
    surviving_source.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 2, 3, 5, 8]);
    drop(surviving_source);
    assert_eq!(reader.load_memory_snapshot().memory.used, 0);

    // Kernel release alone is not integrity proof: verify the actual manifest
    // and payload before moving, then compare every moved byte afterwards.
    let verified = reclaimer
        .open(&artifact_key(1), &manifest.manifest_digest)
        .unwrap();
    let original_manifest = fs::read(
        reclaimer
            .generation_path(&artifact_key(1))
            .unwrap()
            .join(MANIFEST_FILE),
    )
    .unwrap();
    assert_eq!(verified.files, files());
    reclaimer.quarantine(&artifact_key(1), "retired").unwrap();
    assert!(!reclaimer.contains(&artifact_key(1)).unwrap());
    let moved: Vec<_> = fs::read_dir(root.join("quarantine"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(moved.len(), 1);
    assert_eq!(
        fs::read(moved[0].join(MANIFEST_FILE)).unwrap(),
        original_manifest
    );
    for (name, contents) in &verified.files {
        assert_eq!(&fs::read(moved[0].join(name)).unwrap(), contents);
    }
    drop(verified);
    assert_eq!(reclaimer.load_memory_snapshot().memory.used, 0);
}

#[test]
fn independent_process_normal_release_preserves_other_reader() {
    process_case("release");
}

#[test]
fn independent_process_exit_without_drop_preserves_other_reader() {
    process_case("exit");
}

#[test]
fn independent_process_sigkill_preserves_other_reader() {
    process_case("kill");
}
