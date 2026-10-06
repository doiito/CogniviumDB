use super::format_admission::snapshot;
use super::*;
use std::path::PathBuf;

const CONFIG_ENV: &str = "COGNIVIUM_LEARNED_SPARSE_CONFIG";
const PRIVACY_ENV: &str = cognivium_learned_sparse_fastembed::NATIVE_TELEMETRY_OPT_OUT;
const EXAMPLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/config/learned-sparse.json"
));

struct Case {
    temporary: tempfile::TempDir,
    control: PathBuf,
    database: PathBuf,
    backups: PathBuf,
    restores: PathBuf,
    configuration: PathBuf,
}

impl Case {
    fn new() -> Self {
        let parent = std::env::current_dir()
            .unwrap()
            .join("target/soak-product-e2e");
        fs::create_dir_all(&parent).unwrap();
        let temporary = tempfile::Builder::new()
            .prefix("sparse-config.")
            .tempdir_in(parent)
            .unwrap();
        let control = temporary.path().join("control");
        let database = temporary.path().join("database");
        let backups = temporary.path().join("backups");
        let restores = temporary.path().join("restores");
        for directory in [&database, &backups, &restores] {
            fs::create_dir(directory).unwrap();
        }
        let configuration = temporary.path().join("runtime with spaces.json");
        fs::write(&configuration, EXAMPLE).unwrap();
        Self {
            temporary,
            control,
            database,
            backups,
            restores,
            configuration,
        }
    }

    fn command(&self, action: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-soak"));
        command
            .env(PRIVACY_ENV, "1")
            .env_remove(CONFIG_ENV)
            .arg(action)
            .args([
                "--control-root",
                text(&self.control),
                "--database-root",
                text(&self.database),
                "--backup-root",
                text(&self.backups),
                "--restore-root",
                text(&self.restores),
            ]);
        if action == "init" {
            command.args([
                "--revision",
                "6666666666666666666666666666666666666666",
                "--min-windows",
                "1",
                "--max-events",
                "1",
            ]);
        }
        command
    }
}

fn success(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn failure(command: &mut Command, expected: &str) -> Output {
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(expected),
        "expected {expected}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
fn malformed_cli_and_environment_configuration_never_publish_database_or_control() {
    let case = Case::new();
    fs::write(
        &case.configuration,
        br#"{"private-customer-key":"secret-value"}"#,
    )
    .unwrap();
    let before = snapshot(case.temporary.path());
    for explicit in [false, true] {
        let mut command = case.command("init");
        command.env(CONFIG_ENV, &case.configuration);
        if explicit {
            command
                .env(CONFIG_ENV, "/missing/must-not-be-read.json")
                .arg("--learned-sparse-config")
                .arg(&case.configuration);
        }
        let rejected = failure(&mut command, "SPARSE_CONFIG_JSON");
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains("private-customer"));
        assert_eq!(snapshot(case.temporary.path()), before);
    }
    for action in [
        "serve",
        "verify",
        "checkpoint",
        "checkpoint-range",
        "backup",
    ] {
        for explicit in [false, true] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_cogniviumd"));
            command
                .arg(action)
                .arg("--data-dir")
                .arg(&case.database)
                .env(CONFIG_ENV, &case.configuration);
            if action == "serve" {
                command.args(["--api-keys", "test-key=tenant"]);
            }
            if action == "backup" {
                command
                    .arg("--output")
                    .arg(case.backups.join("must-not-be-published"));
            }
            if explicit {
                command
                    .env(CONFIG_ENV, "/missing/must-not-be-read.json")
                    .arg("--learned-sparse-config")
                    .arg(&case.configuration);
            }
            let rejected = failure(&mut command, "SPARSE_CONFIG_JSON");
            assert!(!String::from_utf8_lossy(&rejected.stderr).contains("private-customer"));
            assert_eq!(snapshot(case.temporary.path()), before);
        }
    }
    assert!(!case.control.exists());
}

#[test]
fn native_privacy_rejection_precedes_control_recovery_and_worker_publication() {
    let case = Case::new();
    success(case.command("init").env(CONFIG_ENV, &case.configuration));
    fs::write(
        case.control.join("state/authority/slot-0.bin"),
        b"damaged accelerator requiring recovery",
    )
    .unwrap();
    let before = snapshot(case.temporary.path());
    for value in [None, Some("0"), Some("true"), Some("private-opt-out-value")] {
        let mut command = case.command("run");
        command
            .env(CONFIG_ENV, &case.configuration)
            .args(["--max-attempts", "0"]);
        if let Some(value) = value {
            command.env(PRIVACY_ENV, value);
        } else {
            command.env_remove(PRIVACY_ENV);
        }
        let rejected = failure(&mut command, "SPARSE_NATIVE_PRIVACY");
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains("private-opt-out-value"));
        assert_eq!(snapshot(case.temporary.path()), before);
        assert!(fs::read_dir(&case.database).unwrap().next().is_none());
    }
}

#[test]
fn changed_or_missing_configuration_rejects_before_accelerator_recovery_or_worker_request() {
    let case = Case::new();
    // The example binds placeholders. init must not load any model/native code.
    success(case.command("init").env(CONFIG_ENV, &case.configuration));
    let identity = SoakStore::inspect(&case.control).unwrap();
    let changed = case.temporary.path().join("changed.json");
    let mut value: serde_json::Value = serde_json::from_slice(EXAMPLE).unwrap();
    value["runtime"]["query_timeout_millis"] = 30001.into();
    fs::write(&changed, serde_json::to_vec(&value).unwrap()).unwrap();
    let slot = case.control.join("state/authority/slot-0.bin");
    fs::write(&slot, b"damaged accelerator requiring recovery").unwrap();
    let before = snapshot(case.temporary.path());
    let control_before = snapshot(&case.control);
    for action in ["run", "worker", "report"] {
        for config in [None, Some(&changed)] {
            let mut command = case.command(action);
            if let Some(config) = config {
                command.env(CONFIG_ENV, config);
            }
            if action == "worker" {
                command
                    .arg("--soak-request")
                    .arg(case.control.join("state/requests/not-published.request"));
            }
            failure(
                &mut command,
                "runtime Database configuration does not match the immutable soak plan",
            );
            assert_eq!(snapshot(case.temporary.path()), before);
        }
    }
    assert_eq!(
        SoakStore::inspect(&case.control).unwrap().plan,
        identity.plan
    );
    // Matching configuration releases/reacquires the same lock and may recover
    // the accelerator, but the zero-attempt boundary never starts a model.
    failure(
        case.command("run")
            .env(CONFIG_ENV, &case.configuration)
            .args(["--max-attempts", "0"]),
        "SOAK_COMMAND_LIMIT",
    );
    assert!(fs::read_dir(&case.database).unwrap().next().is_none());
    assert_ne!(snapshot(&case.control), control_before);
    let _writer = SoakStore::open(&case.control).unwrap();
}

#[test]
fn report_configuration_drift_preserves_complete_and_truncated_pending_then_recovers() {
    let case = Case::new();
    success(&mut case.command("init"));
    success(&mut case.command("run"));
    let initial = success(&mut case.command("report"));
    let initial: serde_json::Value = serde_json::from_slice(&initial.stdout).unwrap();
    let final_path = case.control.join("report/FINAL.json");
    let expected = fs::read(&final_path).unwrap();
    let pending = case.control.join(format!(
        "report/FINAL-{}.pending",
        initial["report_digest"].as_str().unwrap()
    ));
    for truncated in [false, true] {
        fs::rename(&final_path, &pending).unwrap();
        if truncated {
            fs::write(&pending, b"{\n").unwrap();
        }
        let before = snapshot(case.temporary.path());
        for action in ["run", "report"] {
            failure(
                case.command(action).env(CONFIG_ENV, &case.configuration),
                "runtime Database configuration does not match the immutable soak plan",
            );
            assert_eq!(snapshot(case.temporary.path()), before);
        }
        let mut inspect = Command::new(env!("CARGO_BIN_EXE_cognivium-soak"));
        inspect
            .args(["inspect", "--control-root", text(&case.control)])
            .env(CONFIG_ENV, "/missing/ignored-by-inspect.json");
        success(&mut inspect);
        assert_eq!(snapshot(case.temporary.path()), before);
        success(&mut case.command("report"));
        assert_eq!(fs::read(&final_path).unwrap(), expected);
        assert!(!pending.exists());
    }
}
