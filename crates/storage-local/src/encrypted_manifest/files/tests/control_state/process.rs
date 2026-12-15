//! The original durable hooks park a real child process; kill/join before reopen.
use super::*;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};

const CASE: &str = "encrypted_manifest::files::tests::control_state::process::actual_control_io_boundaries_keep_state_readers_live_and_reopen_the_selected_head";
const CHILD_MODE: &str = "COGNIVIUM_TEST_CONTROL_STATE_CHILD_MODE";
const CHILD_ROOT: &str = "COGNIVIUM_TEST_CONTROL_STATE_CHILD_ROOT";

struct RunningChild(Option<Child>);

impl RunningChild {
    fn finish(mut self) -> Output {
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

fn child(mode: &str, root: &Path) {
    assert_eq!(root.canonicalize().unwrap(), root);
    let database = root.join("database");
    fs::create_dir(&database).unwrap();
    let provider = Arc::new(Provider::new());
    let storage = if mode == "flush-before-install" {
        let storage = super::super::health::storage(
            &database,
            StorageResources::isolated(&LocalStorageConfig::default()).unwrap(),
            provider,
        );
        seed(&storage);
        storage
    } else {
        Arc::new(super::super::history::fixture(&database, provider))
    };
    let point = match mode {
        "flush-before-install" => StorageFaultPoint::BeforeInstall,
        "history-head-synced" => StorageFaultPoint::EncryptedHistoryHeadFileSynced,
        "history-head-replaced" => StorageFaultPoint::EncryptedHistoryHeadReplaced,
        _ => panic!("unknown isolated Control state scenario"),
    };
    let marker = root.join("actual-control-io.pause");
    storage
        .fault_controller()
        .arm_pause(point, 1, marker.clone(), mode.as_bytes().to_vec())
        .unwrap();
    let head = if mode == "flush-before-install" {
        CommitSeq(1)
    } else {
        CommitSeq(3)
    };
    for observation in ["metrics", "snapshot"] {
        let reading = storage.clone();
        let marker = marker.clone();
        let receipt = root.join(format!("{observation}.json"));
        // Both readers start independently after the actual durable hook.
        std::thread::spawn(move || {
            if !wait_for(&marker, Deadline::after(Duration::from_secs(30))) {
                return;
            }
            let bytes = if observation == "metrics" {
                serde_json::to_vec(&reading.encrypted_operational_snapshot().unwrap()).unwrap()
            } else {
                drop(reading.snapshot(head).unwrap());
                b"true".to_vec()
            };
            let pending = receipt.with_extension("pending");
            fs::write(&pending, bytes).unwrap();
            fs::rename(pending, receipt).unwrap();
        });
    }
    if mode == "flush-before-install" {
        storage.flush_delta().unwrap();
    } else {
        super::super::history::reconcile(&storage, super::super::history::history()).unwrap();
    }
    panic!("the original fault hook must park before returning");
}

#[test]
fn actual_control_io_boundaries_keep_state_readers_live_and_reopen_the_selected_head() {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        let root = PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap());
        child(&mode, &root);
        return;
    }
    let mut results = Vec::new();
    for (mode, selected, prior_watermark) in [
        ("flush-before-install", 1, 0),
        ("history-head-synced", 2, 2),
        ("history-head-replaced", 3, 2),
    ] {
        let mut root = FailureRoot::new();
        let process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--nocapture", "--test-threads=1"])
            .env(CHILD_MODE, mode)
            .env(CHILD_ROOT, root.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let child = RunningChild(Some(process));
        let entered = wait_for(
            &root.path().join("actual-control-io.pause"),
            Deadline::after(Duration::from_secs(30)),
        );
        let endpoint = Deadline::after(Duration::from_secs(5));
        let metric_timely = wait_for(&root.path().join("metrics.json"), endpoint);
        let snapshot_timely = wait_for(&root.path().join("snapshot.json"), endpoint);
        let output = child.finish();
        let timely = entered && metric_timely && snapshot_timely;
        root.failed = !timely;
        eprintln!(
            "actual-Control-io mode={mode} entered={entered} metrics_timely={metric_timely} snapshot_timely={snapshot_timely} status={:?} child_stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(entered, "real durable Control hook not reached");
        assert_eq!(output.status.signal(), Some(9));
        assert_eq!(
            fs::read(root.path().join("actual-control-io.pause")).unwrap(),
            mode.as_bytes()
        );
        if metric_timely {
            let metrics: serde_json::Value =
                serde_json::from_slice(&fs::read(root.path().join("metrics.json")).unwrap())
                    .unwrap();
            assert_eq!(metrics["durable_delta_watermark"], prior_watermark);
            assert_eq!(metrics["logical_head"], if selected == 1 { 1 } else { 3 });
        }
        if snapshot_timely {
            assert_eq!(
                fs::read(root.path().join("snapshot.json")).unwrap(),
                b"true"
            );
        }
        let provider = TestProvider::new();
        let reopened = super::super::history::readonly(&root.path().join("database"), &provider);
        assert_eq!(reopened.head().unwrap(), CommitSeq(selected));
        let snapshot = reopened.snapshot(CommitSeq(selected)).unwrap();
        assert_eq!(
            super::super::history::get(snapshot.as_ref(), "meta:coverage"),
            (selected == 3).then(|| b"complete".to_vec())
        );
        results.push(timely);
    }
    assert!(
        results.iter().all(|result| *result),
        "new State readers waited at actual Control I/O: {results:?}"
    );
}
