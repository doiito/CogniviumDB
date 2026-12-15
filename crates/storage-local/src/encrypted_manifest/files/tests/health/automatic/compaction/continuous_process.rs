//! Kill real automatic compaction at its original durable and cleanup boundaries.
use super::continuous_publication::{CONTROL_POINTS, selected_successor};
use super::*;
use cognivium_common::Deadline;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Output, Stdio};

const CASE: &str = "encrypted_manifest::files::tests::health::automatic::compaction::continuous_process::automatic_compaction_process_kills_preserve_exact_heads_history_and_new_writes";
const SCENE_ENV: &str = "COGNIVIUM_TEST_AUTOMATIC_COMPACTION_KILL_SCENE";
const ROOT_ENV: &str = "COGNIVIUM_TEST_AUTOMATIC_COMPACTION_KILL_ROOT";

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

fn verify_versions(storage: &LocalStorage, head: u8) {
    assert_eq!(storage.head().unwrap(), CommitSeq(u64::from(head)));
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=head {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
}

fn namespace(database: &Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
    super::guards::names(database)
        .into_iter()
        .map(|name| {
            let bytes = fs::read(database.join("base").join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

fn child(root: &Path, point: StorageFaultPoint, encoded: &[u8]) {
    assert_eq!(root.canonicalize().unwrap(), root);
    let database = root.join("database");
    fs::create_dir(&database).unwrap();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        &database,
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    let generation = storage.read_state().unwrap().file_view.manifest.generation;
    fs::write(
        root.join("parent-generation.json"),
        serde_json::to_vec(&generation).unwrap(),
    )
    .unwrap();
    let marker = root.join("compaction.pause");
    storage
        .publication_hooks
        .controller
        .arm_pause(point, 1, marker.clone(), encoded.to_vec())
        .unwrap();
    if point != StorageFaultPoint::Installed {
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
                    verify_versions(&reading, 4);
                    b"true".to_vec()
                };
                let pending = receipt.with_extension("pending");
                fs::write(&pending, bytes).unwrap();
                fs::rename(pending, receipt).unwrap();
            });
        }
    }
    if point == StorageFaultPoint::EncryptedRunDiscarded {
        provider.armed.store(true, Ordering::SeqCst);
        let merging = storage.clone();
        let worker = std::thread::spawn(move || merging.finish_encrypted_commit_maintenance());
        let (pause, _) = provider
            .changed
            .wait_timeout_while(
                provider.pause.lock().unwrap(),
                Duration::from_secs(10),
                |pause| !pause.entered,
            )
            .unwrap();
        let entered = pause.entered;
        drop(pause);
        if !entered {
            provider.release();
            panic!(
                "automatic merge provider did not enter: {:?}",
                worker.join()
            );
        }
        let pending = storage.prepare(&batch(5));
        provider.release();
        // Keep the actual admitted original candidate until the parent kills us.
        let _pending = pending.unwrap();
        worker.join().unwrap().unwrap();
    } else {
        storage.finish_encrypted_commit_maintenance().unwrap();
    }
    panic!("the real automatic compaction hook must pause before returning");
}

fn scenario(point: StorageFaultPoint) {
    let root = Root::new();
    let encoded = serde_json::to_string(&point).unwrap();
    let process = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CASE, "--nocapture", "--test-threads=1"])
        .env(SCENE_ENV, &encoded)
        .env(ROOT_ENV, root.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let running = RunningChild(Some(process));
    let entered = wait_for(
        &root.path().join("compaction.pause"),
        Deadline::after(Duration::from_secs(30)),
    );
    let read_probe = point != StorageFaultPoint::Installed;
    let deadline = Deadline::after(Duration::from_secs(5));
    let metrics = !read_probe || wait_for(&root.path().join("metrics.json"), deadline);
    let snapshot = !read_probe || wait_for(&root.path().join("snapshot.json"), deadline);
    let output = running.kill_join();
    eprintln!(
        "automatic-compaction-kill-observed point={point:?} entered={entered} metrics={metrics} snapshot={snapshot} signal={:?} stderr={}",
        output.status.signal(),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(entered, "actual compaction hook was not reached: {point:?}");
    assert_eq!(output.status.signal(), Some(9));
    assert_eq!(
        fs::read(root.path().join("compaction.pause")).unwrap(),
        encoded.as_bytes()
    );
    assert!(metrics && snapshot, "State reader waited at {point:?}");
    if read_probe {
        let metrics: serde_json::Value =
            serde_json::from_slice(&fs::read(root.path().join("metrics.json")).unwrap()).unwrap();
        assert_eq!(metrics["logical_head"], 4);
        assert_eq!(metrics["durable_delta_watermark"], 4);
        assert_eq!(
            fs::read(root.path().join("snapshot.json")).unwrap(),
            b"true"
        );
    }
    let generation: u64 =
        serde_json::from_slice(&fs::read(root.path().join("parent-generation.json")).unwrap())
            .unwrap();
    let selected = generation + u64::from(selected_successor(point));
    let database = root.path().join("database");
    let names = namespace(&database);
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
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
        selected
    );
    verify_versions(&readonly, 4);
    drop(readonly);
    assert_eq!(
        namespace(&database),
        names,
        "readonly changed killed inputs"
    );
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        &database,
        config,
        resources,
        provider,
        trusted_root(),
    )
    .unwrap();
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    writable.finish_encrypted_commit_maintenance().unwrap();
    commit(&writable, &batch(5), 5);
    writable.finish_encrypted_commit_maintenance().unwrap();
    verify_versions(&writable, 5);
    assert!(writable.is_write_healthy());
    assert_eq!(
        writable.maintenance_snapshot().unwrap().last_error_code,
        None
    );
    drop(writable);
    assert_eq!(account.usage().used, 0);
    eprintln!(
        "automatic-compaction-kill point={point:?} entered=true signal=9 selected={selected} readonly_verified=true new_write_verified=true read_probe={read_probe} refund_verified=true"
    );
}

#[test]
fn automatic_compaction_process_kills_preserve_exact_heads_history_and_new_writes() {
    if let Ok(encoded) = std::env::var(SCENE_ENV) {
        child(
            &std::path::PathBuf::from(std::env::var_os(ROOT_ENV).unwrap()),
            serde_json::from_str(&encoded).unwrap(),
            encoded.as_bytes(),
        );
        return;
    }
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for point in CONTROL_POINTS.into_iter().chain([
        StorageFaultPoint::EncryptedRunPrepared,
        StorageFaultPoint::BeforeInstall,
        StorageFaultPoint::Installed,
        StorageFaultPoint::EncryptedRunDiscarded,
    ]) {
        scenario(point);
    }
}
