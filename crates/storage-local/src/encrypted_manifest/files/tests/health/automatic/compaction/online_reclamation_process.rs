//! Park at real public reclaim boundaries, SIGKILL/join, then authenticate.
use super::*;
use cognivium_common::Deadline;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};

const CASE: &str = "encrypted_manifest::files::tests::health::automatic::compaction::online_reclamation_process::actual_reclaim_process_kills_preserve_exact_heads_payloads_and_retry";
const AUTOMATIC_CASE: &str = "encrypted_manifest::files::tests::health::automatic::compaction::online_reclamation_process::ordinary_commit_reclaim_process_kills_reopen_exact_heads_and_replay_tail";
const SCENE_ENV: &str = "COGNIVIUM_TEST_RECLAIM_KILL_SCENE";
const ROOT_ENV: &str = "COGNIVIUM_TEST_RECLAIM_KILL_ROOT";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Scene {
    entry: ReclaimEntry,
    point: StorageFaultPoint,
    occurrence: usize,
    selected_advance: u64,
}

struct RunningChild(Option<Child>);

impl RunningChild {
    fn kill_join(mut self) -> Output {
        let mut child = self.0.take().unwrap();
        let _ = child.kill();
        child.wait_with_output().unwrap()
    }
}

impl Drop for RunningChild {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn wait_for(path: &Path, deadline: Deadline) -> bool {
    while !path.is_file() {
        if deadline.check().is_err() {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    deadline.check().is_ok()
}

fn child(scene: &Scene, root: &Path) {
    assert_eq!(root.canonicalize().unwrap(), root);
    let database = root.join("database");
    fs::create_dir(&database).unwrap();
    let config = scene.entry.config();
    let storage = super::origins::open_shared(
        &database,
        &config,
        StorageResources::isolated(&config).unwrap(),
        Arc::new(PausedProvider::new()),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    if scene.entry == ReclaimEntry::AfterCommit {
        commit(&storage, &batch(5), 5);
    }
    let head = scene.entry.logical_head();
    let generation = storage.read_state().unwrap().file_view.manifest.generation;
    fs::write(
        root.join("parent-generation.json"),
        serde_json::to_vec(&generation).unwrap(),
    )
    .unwrap();
    let marker = root.join("reclaim.pause");
    storage
        .publication_hooks
        .controller
        .arm_pause(
            scene.point,
            scene.occurrence,
            marker.clone(),
            serde_json::to_vec(scene).unwrap(),
        )
        .unwrap();
    if scene.point != StorageFaultPoint::Installed {
        for observation in ["metrics", "snapshot"] {
            let reading = storage.clone();
            let marker = marker.clone();
            let receipt = root.join(format!("{observation}.json"));
            std::thread::spawn(move || {
                if !wait_for(&marker, Deadline::after(Duration::from_secs(30))) {
                    return;
                }
                let bytes = if observation == "metrics" {
                    serde_json::to_vec(&reading.encrypted_operational_snapshot().unwrap()).unwrap()
                } else {
                    let id = batch(1).mutations.remove(0).resource_id;
                    assert_eq!(
                        reading.snapshot(CommitSeq(head)).unwrap().get(&id).unwrap(),
                        Some(vec![head as u8; 8])
                    );
                    b"true".to_vec()
                };
                let pending = receipt.with_extension("pending");
                fs::write(&pending, bytes).unwrap();
                fs::rename(pending, receipt).unwrap();
            });
        }
    }
    match scene.entry {
        ReclaimEntry::Explicit => {
            storage.reclaim_storage().unwrap();
        }
        ReclaimEntry::AfterCommit => storage.finish_encrypted_commit_maintenance().unwrap(),
    }
    panic!("the original reclaim hook must park before returning");
}

fn namespace(database: &Path) -> Vec<(String, Vec<u8>)> {
    super::guards::names(database)
        .into_iter()
        .map(|name| {
            let bytes = fs::read(database.join("base").join(&name)).unwrap();
            (name.into_string().unwrap(), bytes)
        })
        .collect()
}

fn verify_versions(storage: &LocalStorage, head: u64) {
    assert_eq!(storage.head().unwrap(), CommitSeq(head));
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=head {
        assert_eq!(
            storage
                .snapshot(CommitSeq(value))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value as u8; 8])
        );
    }
}

fn scenario(scene: Scene) {
    let root = Root::new();
    let encoded = serde_json::to_string(&scene).unwrap();
    let case = match scene.entry {
        ReclaimEntry::Explicit => CASE,
        ReclaimEntry::AfterCommit => AUTOMATIC_CASE,
    };
    let process = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", case, "--nocapture", "--test-threads=1"])
        .env(SCENE_ENV, &encoded)
        .env(ROOT_ENV, root.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let running = RunningChild(Some(process));
    let entered = wait_for(
        &root.path().join("reclaim.pause"),
        Deadline::after(Duration::from_secs(30)),
    );
    let read_probe = scene.point != StorageFaultPoint::Installed;
    let endpoint = Deadline::after(Duration::from_secs(5));
    let metrics = !read_probe || wait_for(&root.path().join("metrics.json"), endpoint);
    let snapshot = !read_probe || wait_for(&root.path().join("snapshot.json"), endpoint);
    let output = running.kill_join();
    eprintln!(
        "reclaim-kill-observed scene={scene:?} entered={entered} read_probe={read_probe} metrics={metrics} snapshot={snapshot} signal={:?} child_stderr={}",
        output.status.signal(),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(entered, "real reclaim hook not reached: {scene:?}");
    assert_eq!(output.status.signal(), Some(9));
    assert_eq!(
        fs::read(root.path().join("reclaim.pause")).unwrap(),
        encoded.as_bytes()
    );
    assert!(
        metrics && snapshot,
        "independent State read waited at {scene:?}"
    );
    if read_probe {
        let metrics: serde_json::Value =
            serde_json::from_slice(&fs::read(root.path().join("metrics.json")).unwrap()).unwrap();
        assert_eq!(metrics["logical_head"], scene.entry.logical_head());
        assert_eq!(metrics["durable_delta_watermark"], 4);
        assert_eq!(
            fs::read(root.path().join("snapshot.json")).unwrap(),
            b"true"
        );
    }
    let prior: u64 =
        serde_json::from_slice(&fs::read(root.path().join("parent-generation.json")).unwrap())
            .unwrap();
    let database = root.path().join("database");
    let original = namespace(&database);
    let config = scene.entry.config();
    let provider = Arc::new(PausedProvider::new());
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        &database,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        prior + scene.selected_advance
    );
    assert_eq!(
        readonly.maintenance_snapshot().unwrap().retired_pending,
        if scene.selected_advance == 3 { 0 } else { 4 }
    );
    verify_versions(&readonly, 4);
    let suffix_receipt = || CommitReceipt {
        commit_seq: CommitSeq(5),
        durable_lsn: 5,
    };
    if scene.entry == ReclaimEntry::AfterCommit {
        readonly
            .replay_read_only_verified(&batch(5), suffix_receipt())
            .unwrap();
        verify_versions(&readonly, 5);
    }
    drop(readonly);
    assert_eq!(
        namespace(&database),
        original,
        "readonly modified the killed namespace"
    );
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        &database,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    if scene.entry == ReclaimEntry::AfterCommit {
        writable
            .replay_encrypted_writable_verified(&batch(5), suffix_receipt())
            .unwrap();
    }
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(scene.entry.logical_head()))
        .unwrap();
    match scene.entry {
        ReclaimEntry::Explicit => {
            assert_eq!(writable.reclaim_storage().unwrap().retired_pending, 0);
            verify_versions(&writable, 4);
        }
        ReclaimEntry::AfterCommit => {
            commit(&writable, &batch(6), 6);
            writable.finish_encrypted_commit_maintenance().unwrap();
            assert_eq!(writable.maintenance_snapshot().unwrap().retired_pending, 0);
            verify_versions(&writable, 6);
        }
    }
    assert!(writable.is_write_healthy());
    assert!(
        writable
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .is_empty()
    );
    assert!(
        !super::guards::names(&database)
            .iter()
            .any(|name| name.to_str().unwrap().starts_with(".retired-"))
    );
    eprintln!(
        "reclaim-kill point={:?} occurrence={} selected_advance={} entered=true signal=9 readonly_verified=true retry_verified=true read_probe={read_probe} metrics={metrics} snapshot={snapshot}",
        scene.point, scene.occurrence, scene.selected_advance
    );
}

#[test]
fn actual_reclaim_process_kills_preserve_exact_heads_payloads_and_retry() {
    process_matrix(ReclaimEntry::Explicit);
}

#[test]
fn ordinary_commit_reclaim_process_kills_reopen_exact_heads_and_replay_tail() {
    process_matrix(ReclaimEntry::AfterCommit);
}

fn process_matrix(entry: ReclaimEntry) {
    if let Ok(scene) = std::env::var(SCENE_ENV) {
        child(
            &serde_json::from_str(&scene).unwrap(),
            &PathBuf::from(std::env::var_os(ROOT_ENV).unwrap()),
        );
        return;
    }
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for phase in 1..=3 {
        for point in [
            StorageFaultPoint::EncryptedReclaimSlotFileSynced,
            StorageFaultPoint::EncryptedReclaimSlotReplaced,
            StorageFaultPoint::EncryptedReclaimSlotDirectorySynced,
            StorageFaultPoint::EncryptedReclaimHeadFileSynced,
            StorageFaultPoint::EncryptedReclaimHeadReplaced,
            StorageFaultPoint::EncryptedReclaimHeadDirectorySynced,
        ] {
            let selected = matches!(
                point,
                StorageFaultPoint::EncryptedReclaimHeadReplaced
                    | StorageFaultPoint::EncryptedReclaimHeadDirectorySynced
            );
            scenario(Scene {
                entry,
                point,
                occurrence: phase,
                selected_advance: (phase - 1) as u64 + u64::from(selected),
            });
        }
    }
    for (point, selected_advance) in [
        (StorageFaultPoint::EncryptedReclaimIntentPublished, 1),
        (StorageFaultPoint::EncryptedReclaimMoved, 1),
        (StorageFaultPoint::EncryptedReclaimMoveDirectorySynced, 1),
        (StorageFaultPoint::EncryptedReclaimQuarantined, 2),
        (StorageFaultPoint::EncryptedReclaimPurged, 2),
        (StorageFaultPoint::EncryptedReclaimDeleteDirectorySynced, 2),
        (StorageFaultPoint::EncryptedReclaimAcknowledged, 3),
        (StorageFaultPoint::BeforeInstall, 3),
        (StorageFaultPoint::Installed, 3),
    ] {
        scenario(Scene {
            entry,
            point,
            occurrence: 1,
            selected_advance,
        });
    }
}
