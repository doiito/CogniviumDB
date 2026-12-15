#![cfg(feature = "fault-injection")]

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use cognivium_backup_local::{BackupLimits, verify};
use cognivium_soak_certification::SoakStore;

static MATRIX_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, Copy)]
enum ProcessAction {
    Error,
    Panic,
    Exit,
    Term,
    Kill,
}

impl ProcessAction {
    const ALL: [Self; 5] = [Self::Error, Self::Panic, Self::Exit, Self::Term, Self::Kill];

    const fn worker_name(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Panic => "panic",
            Self::Exit => "exit",
            Self::Term | Self::Kill => "pause",
        }
    }

    const fn expected_signal(self) -> Option<i64> {
        match self {
            Self::Term => Some(15),
            Self::Kill => Some(9),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Case {
    point: &'static str,
    occurrence: usize,
}

const CASES: [Case; 5] = [
    Case {
        point: "ingest_committed",
        occurrence: 1,
    },
    Case {
        point: "ingest_committed",
        occurrence: 2,
    },
    Case {
        point: "checkpoint_completed",
        occurrence: 1,
    },
    Case {
        point: "backup_completed",
        occurrence: 1,
    },
    Case {
        point: "restore_completed",
        occurrence: 1,
    },
];

#[derive(Debug)]
struct Fixture {
    _temporary: tempfile::TempDir,
    binary: PathBuf,
    control: PathBuf,
    database: PathBuf,
    backups: PathBuf,
    restores: PathBuf,
}

#[derive(Debug)]
struct SupervisedChild {
    child: Option<Child>,
}

impl SupervisedChild {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn child_mut(&mut self) -> &mut Child {
        self.child.as_mut().unwrap()
    }

    fn id(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn wait_with_output(mut self) -> Output {
        self.child.take().unwrap().wait_with_output().unwrap()
    }
}

impl Drop for SupervisedChild {
    fn drop(&mut self) {
        let Some(mut supervisor) = self.child.take() else {
            return;
        };
        let supervisor_pid = supervisor.id();
        let children = fs::read_to_string(format!(
            "/proc/{supervisor_pid}/task/{supervisor_pid}/children"
        ))
        .unwrap_or_default();
        for worker_pid in children
            .split_ascii_whitespace()
            .filter_map(|value| value.parse::<u32>().ok())
        {
            if verify_worker_identity(supervisor_pid, worker_pid).is_ok() {
                let _ = Command::new("kill")
                    .args(["-KILL", "--"])
                    .arg(format!("-{worker_pid}"))
                    .status();
            }
        }
        let _ = supervisor.kill();
        let _ = supervisor.wait();
    }
}

impl Fixture {
    fn new(label: &str) -> Self {
        let binary = fs::canonicalize(env!("CARGO_BIN_EXE_cognivium-soak")).unwrap();
        let parent = std::env::current_dir()
            .unwrap()
            .join("target/soak-business-fault-e2e");
        fs::create_dir_all(&parent).unwrap();
        let temporary = tempfile::Builder::new()
            .prefix(&format!("{label}."))
            .tempdir_in(parent)
            .unwrap();
        let control = temporary.path().join("control");
        let database = temporary.path().join("database");
        let backups = temporary.path().join("backups");
        let restores = temporary.path().join("restores");
        fs::create_dir(&database).unwrap();
        fs::create_dir(&backups).unwrap();
        fs::create_dir(&restores).unwrap();
        let fixture = Self {
            _temporary: temporary,
            binary,
            control,
            database,
            backups,
            restores,
        };
        fixture.initialize();
        fixture
    }

    fn initialize(&self) {
        let output = Command::new(&self.binary)
            .arg("init")
            .args(self.root_args())
            .args([
                "--revision",
                "4949494949494949494949494949494949494949",
                "--min-windows",
                "1",
                "--max-events",
                "2",
                "--backup-every-windows",
                "1",
                "--restore-every-windows",
                "1",
            ])
            .output()
            .unwrap();
        assert_success(&output, "initialize");
    }

    fn root_args(&self) -> Vec<&std::ffi::OsStr> {
        vec![
            std::ffi::OsStr::new("--control-root"),
            self.control.as_os_str(),
            std::ffi::OsStr::new("--database-root"),
            self.database.as_os_str(),
            std::ffi::OsStr::new("--backup-root"),
            self.backups.as_os_str(),
            std::ffi::OsStr::new("--restore-root"),
            self.restores.as_os_str(),
        ]
    }

    fn wrapper(
        &self,
        domain: &str,
        point: &str,
        occurrence: usize,
        action: ProcessAction,
        marker: &Path,
    ) -> PathBuf {
        let wrapper = self._temporary.path().join("fault-worker.sh");
        let mut script = format!(
            "#!/bin/sh\nexec {} \"$@\" --soak-fault-domain {} --soak-fault-point {} --soak-fault-action {} --soak-fault-occurrence {}",
            shell_word(&self.binary),
            domain,
            point,
            action.worker_name(),
            occurrence,
        );
        if matches!(action, ProcessAction::Term | ProcessAction::Kill) {
            script.push_str(" --soak-fault-ready ");
            script.push_str(&shell_word(marker));
        }
        script.push('\n');
        fs::write(&wrapper, script).unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
        fs::canonicalize(wrapper).unwrap()
    }

    fn run_command(&self, worker: Option<&Path>) -> Command {
        let mut command = Command::new(&self.binary);
        command.arg("run").args(self.root_args());
        if let Some(worker) = worker {
            command.arg("--worker-program").arg(worker);
        }
        command
            .arg("--max-attempts")
            .arg(if worker.is_some() { "1" } else { "2" });
        command
    }

    fn run_fault(
        &self,
        domain: &str,
        point: &str,
        occurrence: usize,
        action: ProcessAction,
    ) -> serde_json::Value {
        self.prepare_generation_cleanup(domain, point);
        let marker = self._temporary.path().join("fault-ready.json");
        let wrapper = self.wrapper(domain, point, occurrence, action, &marker);
        let output = if matches!(action, ProcessAction::Term | ProcessAction::Kill) {
            let child = self
                .run_command(Some(&wrapper))
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let mut child = SupervisedChild::new(child);
            let ready = wait_for_marker(child.child_mut(), &marker);
            assert_eq!(ready["domain"], domain.replace('-', "_"));
            assert_eq!(ready["point"], point);
            assert_eq!(ready["occurrence"], occurrence);
            let pid = verified_worker_pid(child.id(), &ready).unwrap();
            let signal = if matches!(action, ProcessAction::Term) {
                "-TERM"
            } else {
                "-KILL"
            };
            let status = Command::new("kill")
                .arg(signal)
                .arg("--")
                .arg(format!("-{pid}"))
                .status()
                .unwrap();
            assert!(status.success());
            child.wait_with_output()
        } else {
            self.run_command(Some(&wrapper)).output().unwrap()
        };
        assert!(!output.status.success(), "faulted supervisor succeeded");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let diagnostic: serde_json::Value =
            serde_json::from_str(stdout.lines().next().unwrap()).unwrap();
        assert_eq!(diagnostic["status"], "attempt_failed");
        assert_eq!(diagnostic["sequence"], 0);
        assert_eq!(diagnostic["attempt"], 1);
        assert_eq!(diagnostic["error_code"], "SOAK_WORKER_EXIT");
        match action.expected_signal() {
            Some(signal) => assert_eq!(diagnostic["terminating_signal"], signal),
            None => assert!(diagnostic["terminating_signal"].is_null()),
        }
        match action {
            ProcessAction::Error => assert_eq!(diagnostic["exit_code"], 1),
            ProcessAction::Panic => assert_eq!(diagnostic["exit_code"], 101),
            ProcessAction::Exit => assert_eq!(diagnostic["exit_code"], 86),
            ProcessAction::Term | ProcessAction::Kill => {
                assert!(diagnostic["exit_code"].is_null())
            }
        }
        diagnostic
    }

    fn prepare_generation_cleanup(&self, domain: &str, point: &str) {
        if !matches!(point, "staging_removed" | "removal_parent_synced") {
            return;
        }
        let root = match domain {
            "backup-generation" => &self.backups,
            "restore-generation" => &self.restores,
            _ => return,
        };
        let staging = root.join(".window-00000000000000000000.staging");
        fs::create_dir(&staging).unwrap();
        fs::write(staging.join("partial"), b"partial").unwrap();
    }

    fn recover_and_verify(&self) {
        let output = self.run_command(None).output().unwrap();
        assert_success(&output, "recover worker");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let records = stdout
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["status"], "event_committed");
        assert_eq!(records[0]["sequence"], 0);
        assert_eq!(records[0]["attempt"], 2);
        assert_eq!(records[1]["status"], "complete");

        let inspection = SoakStore::inspect(&self.control).unwrap();
        assert_eq!(inspection.aggregate.event_count, 1);
        assert_eq!(inspection.aggregate.final_database_head, 2);
        assert_eq!(inspection.diagnostic_count, 1);
        assert_eq!(inspection.current_failed_attempts, 0);
        assert_eq!(inspection.aggregate.operations.ingest, 2);
        assert_eq!(inspection.aggregate.operations.checkpoint, 1);
        assert_eq!(inspection.aggregate.operations.verify, 1);
        assert_eq!(inspection.aggregate.operations.backup, 1);
        assert_eq!(inspection.aggregate.operations.restore, 1);

        let name = "window-00000000000000000000";
        let backup = self.backups.join(name);
        let restored = self.restores.join(name);
        let backup_report = verify(&backup, &BackupLimits::default()).unwrap();
        let restore_report = verify(&restored, &BackupLimits::default()).unwrap();
        assert_eq!(backup_report.commit_seq, 2);
        assert_eq!(restore_report.commit_seq, 2);
        assert_eq!(backup_report.files, restore_report.files);
        assert_eq!(backup_report.bytes, restore_report.bytes);
        assert_eq!(
            backup_report.manifest_digest,
            restore_report.manifest_digest
        );
        assert!(!self.backups.join(format!(".{name}.staging")).exists());
        assert!(!self.restores.join(format!(".{name}.staging")).exists());
    }

    fn run_healthy(&self) {
        let output = self.run_command(None).output().unwrap();
        assert_success(&output, "healthy worker");
    }

    fn backup_shape(&self) -> (usize, usize) {
        let manifest: serde_json::Value = serde_json::from_slice(
            &fs::read(
                self.backups
                    .join("window-00000000000000000000/BACKUP-MANIFEST.json"),
            )
            .unwrap(),
        )
        .unwrap();
        let files = manifest["files"].as_object().unwrap();
        let mut directories = BTreeSet::new();
        for name in files.keys() {
            for (index, _) in name.match_indices('/') {
                directories.insert(&name[..index]);
            }
        }
        (files.len(), directories.len())
    }
}

fn wait_for_marker(child: &mut Child, marker: &Path) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(bytes) = fs::read(marker) {
            return serde_json::from_slice(&bytes).unwrap();
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("worker exited before fault rendezvous: {status}");
        }
        if Instant::now() >= deadline {
            let entries = marker
                .parent()
                .and_then(|parent| fs::read_dir(parent).ok())
                .into_iter()
                .flatten()
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            let children =
                fs::read_to_string(format!("/proc/{}/task/{}/children", child.id(), child.id()))
                    .unwrap_or_else(|error| format!("unavailable: {error}"));
            let pending = marker.parent().unwrap().join(format!(
                ".{}.pending",
                marker.file_name().unwrap().to_string_lossy()
            ));
            let pending_size = fs::metadata(&pending)
                .map(|metadata| format!("{} bytes", metadata.len()))
                .unwrap_or_else(|error| format!("unavailable: {error}"));
            let worker_wait = children
                .split_ascii_whitespace()
                .filter_map(|pid| pid.parse::<u32>().ok())
                .map(|pid| {
                    let state = fs::read_to_string(format!("/proc/{pid}/status"))
                        .ok()
                        .and_then(|status| {
                            status
                                .lines()
                                .find(|line| line.starts_with("State:"))
                                .map(str::to_owned)
                        })
                        .unwrap_or_else(|| "State: unavailable".to_owned());
                    let wait = fs::read_to_string(format!("/proc/{pid}/wchan"))
                        .unwrap_or_else(|error| format!("unavailable: {error}"));
                    format!("{pid} {state} wchan={}", wait.trim())
                })
                .collect::<Vec<_>>();
            panic!(
                "fault rendezvous timed out; marker={marker:?}; entries={entries:?}; pending_size={pending_size}; supervisor_children={children:?}; worker_wait={worker_wait:?}"
            );
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn verified_worker_pid(supervisor_pid: u32, marker: &serde_json::Value) -> Result<u32, String> {
    let raw = marker["pid"]
        .as_u64()
        .ok_or_else(|| "fault rendezvous PID is missing".to_owned())?;
    let pid = u32::try_from(raw).map_err(|_| "fault rendezvous PID exceeds u32".to_owned())?;
    verify_worker_identity(supervisor_pid, pid)?;
    Ok(pid)
}

fn verify_worker_identity(supervisor_pid: u32, pid: u32) -> Result<(), String> {
    if pid == 0 {
        return Err("fault rendezvous PID is zero".to_owned());
    }
    let status = fs::read_to_string(format!("/proc/{pid}/status"))
        .map_err(|error| format!("read fault worker status: {error}"))?;
    if status.len() > 64 * 1024 {
        return Err("fault worker status exceeds its bound".to_owned());
    }
    let parent = status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .ok_or_else(|| "fault worker status has no PPid".to_owned())?
        .trim()
        .parse::<u32>()
        .map_err(|_| "fault worker PPid is invalid".to_owned())?;
    if parent != supervisor_pid {
        return Err("fault rendezvous PID is not a direct supervisor child".to_owned());
    }

    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))
        .map_err(|error| format!("read fault worker stat: {error}"))?;
    if stat.len() > 4 * 1024 {
        return Err("fault worker stat exceeds its bound".to_owned());
    }
    let suffix = stat
        .rfind(") ")
        .and_then(|index| stat.get(index + 2..))
        .ok_or_else(|| "fault worker stat has no command boundary".to_owned())?;
    let process_group = suffix
        .split_ascii_whitespace()
        .nth(2)
        .ok_or_else(|| "fault worker stat has no process group".to_owned())?
        .parse::<u32>()
        .map_err(|_| "fault worker process group is invalid".to_owned())?;
    if process_group != pid {
        return Err("fault worker is not its process-group leader".to_owned());
    }
    Ok(())
}

fn assert_success(output: &Output, operation: &str) {
    assert!(
        output.status.success(),
        "{operation} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn shell_word(path: &Path) -> String {
    let text = path.to_str().unwrap();
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn matrix_guard() -> MutexGuard<'static, ()> {
    // A failed case must not hide later independent cases behind PoisonError.
    // Fixtures are private to each test; the mutex only serializes disk work.
    MATRIX_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[test]
fn fault_rendezvous_rejects_an_unrelated_pid() {
    let marker = serde_json::json!({"pid":std::process::id()});
    assert!(verified_worker_pid(u32::MAX, &marker).is_err());
}

#[test]
fn fault_rendezvous_publishes_then_terminates_the_exact_worker_group() {
    let _serial = matrix_guard();
    let fixture = Fixture::new("rendezvous-smoke");
    fixture.run_fault("business", "ingest_committed", 1, ProcessAction::Term);
    fixture.recover_and_verify();
}

#[test]
fn every_business_completion_boundary_recovers_after_error_panic_exit_term_and_kill() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for case in CASES {
            let label = format!("{}-{action:?}-{}", case.point, case.occurrence);
            let fixture = Fixture::new(&label);
            fixture.run_fault("business", case.point, case.occurrence, action);
            fixture.recover_and_verify();
        }
    }
}

fn point_name<T: serde::Serialize>(point: T) -> String {
    serde_json::to_value(point)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

fn lower_boundary_cases() -> Vec<(&'static str, String, usize)> {
    use cognivium_backup_local::FaultPoint as BackupPoint;
    use cognivium_recovery_pack_local::FaultPoint as PackPoint;
    use cognivium_storage_local::FaultPoint as StoragePoint;
    use cognivium_wal::FaultPoint as WalPoint;

    let mut cases = Vec::new();
    cases.extend(
        WalPoint::APPEND
            .into_iter()
            .map(|point| ("ingest-wal", point_name(point), 1)),
    );
    cases.extend(
        [
            StoragePoint::ManifestCreated,
            StoragePoint::ManifestWritten,
            StoragePoint::BeforeFileSync,
            StoragePoint::FileSynced,
            StoragePoint::BeforeReplace,
            StoragePoint::ManifestReplaced,
            StoragePoint::DirectorySynced,
            StoragePoint::BeforeInstall,
            StoragePoint::Installed,
        ]
        .into_iter()
        .map(|point| ("checkpoint-storage", point_name(point), 1)),
    );
    cases.extend(
        PackPoint::ALL
            .into_iter()
            .map(|point| ("checkpoint-pack", point_name(point), 1)),
    );
    cases.extend(
        WalPoint::RETENTION
            .into_iter()
            .map(|point| ("checkpoint-wal", point_name(point), 1)),
    );
    cases.extend(
        BackupPoint::ALL
            .into_iter()
            .map(|point| ("backup-publisher", point_name(point), 1)),
    );
    cases.extend(
        [
            "staging_removed",
            "removal_parent_synced",
            "staging_built",
            "staging_verified",
            "final_renamed",
            "parent_synced",
            "final_verified",
        ]
        .into_iter()
        .map(|point| ("backup-generation", point.to_owned(), 1)),
    );
    cases.extend(
        BackupPoint::ALL
            .into_iter()
            .map(|point| ("restore-publisher", point_name(point), 1)),
    );
    cases.extend(
        [
            "staging_removed",
            "removal_parent_synced",
            "staging_built",
            "staging_verified",
            "final_renamed",
            "parent_synced",
            "final_verified",
        ]
        .into_iter()
        .map(|point| ("restore-generation", point.to_owned(), 1)),
    );
    cases
}

fn additional_occurrences(count: usize) -> Vec<usize> {
    let mut occurrences = BTreeSet::new();
    if count > 1 {
        occurrences.insert(count.div_ceil(2));
        occurrences.insert(count);
    }
    occurrences.into_iter().filter(|value| *value > 1).collect()
}

fn repeatable_boundary_cases() -> Vec<(&'static str, String, usize)> {
    use cognivium_backup_local::FaultPoint as BackupPoint;
    use cognivium_wal::FaultPoint as WalPoint;

    let shape = Fixture::new("repeatable-shape");
    shape.run_healthy();
    let (files, directories) = shape.backup_shape();
    assert!(files > 1);
    assert!(directories > 1);

    let mut cases = Vec::new();
    cases.extend(
        WalPoint::APPEND
            .into_iter()
            .map(|point| ("ingest-wal", point_name(point), 2)),
    );
    for domain in ["backup-publisher", "restore-publisher"] {
        for point in [BackupPoint::DirectoryCreated, BackupPoint::DirectorySynced] {
            for occurrence in additional_occurrences(directories) {
                cases.push((domain, point_name(point), occurrence));
            }
        }
        for point in [
            BackupPoint::FileCreated,
            BackupPoint::FileCopied,
            BackupPoint::FileSynced,
            BackupPoint::FileVerified,
        ] {
            for occurrence in additional_occurrences(files) {
                cases.push((domain, point_name(point), occurrence));
            }
        }
    }
    cases
}

fn run_lower_boundary_matrix(action: ProcessAction) {
    let _serial = matrix_guard();
    for (domain, point, occurrence) in lower_boundary_cases() {
        let label = format!("{domain}-{point}-{action:?}-{occurrence}");
        let fixture = Fixture::new(&label);
        fixture.run_fault(domain, &point, occurrence, action);
        fixture.recover_and_verify();
    }
}

#[test]
fn every_lower_durable_boundary_recovers_after_exit() {
    run_lower_boundary_matrix(ProcessAction::Exit);
}

#[test]
fn every_lower_durable_boundary_recovers_after_term() {
    run_lower_boundary_matrix(ProcessAction::Term);
}

#[test]
fn every_lower_durable_boundary_recovers_after_kill() {
    run_lower_boundary_matrix(ProcessAction::Kill);
}

#[test]
fn every_lower_durable_boundary_recovers_after_error() {
    run_lower_boundary_matrix(ProcessAction::Error);
}

#[test]
fn every_lower_durable_boundary_recovers_after_panic() {
    run_lower_boundary_matrix(ProcessAction::Panic);
}

fn run_repeatable_boundary_matrix(action: ProcessAction) {
    let _serial = matrix_guard();
    for (domain, point, occurrence) in repeatable_boundary_cases() {
        let label = format!("repeat-{domain}-{point}-{action:?}-{occurrence}");
        let fixture = Fixture::new(&label);
        fixture.run_fault(domain, &point, occurrence, action);
        fixture.recover_and_verify();
    }
}

#[test]
fn repeatable_durable_boundaries_recover_after_exit() {
    run_repeatable_boundary_matrix(ProcessAction::Exit);
}

#[test]
fn repeatable_durable_boundaries_recover_after_term() {
    run_repeatable_boundary_matrix(ProcessAction::Term);
}

#[test]
fn repeatable_durable_boundaries_recover_after_kill() {
    run_repeatable_boundary_matrix(ProcessAction::Kill);
}

#[test]
fn repeatable_durable_boundaries_recover_after_error() {
    run_repeatable_boundary_matrix(ProcessAction::Error);
}

#[test]
fn repeatable_durable_boundaries_recover_after_panic() {
    run_repeatable_boundary_matrix(ProcessAction::Panic);
}
