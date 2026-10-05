use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

use cognivium_soak_certification::{CertificationDecision, ReportStatus, SoakStore};

#[path = "soak_product_process/format_admission.rs"]
mod format_admission;
#[path = "soak_product_process/sparse_config.rs"]
mod sparse_config;

fn run(binary: &Path, arguments: &[&str]) -> Output {
    let output = Command::new(binary).args(arguments).output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn run_failure(binary: &Path, arguments: &[&str]) -> Output {
    let output = Command::new(binary).args(arguments).output().unwrap();
    assert!(!output.status.success());
    output
}

fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[test]
fn incomplete_production_profile_fails_before_control_publication() {
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_cognivium-soak")).unwrap();
    let current = std::env::current_dir().unwrap();
    let parent = current.join("target/soak-product-e2e");
    fs::create_dir_all(&parent).unwrap();
    let temporary = tempfile::Builder::new()
        .prefix("production-profile-reject.")
        .tempdir_in(&parent)
        .unwrap();
    let control = temporary.path().join("control");
    let database = temporary.path().join("database");
    let backups = temporary.path().join("backups");
    let restores = temporary.path().join("restores");
    fs::create_dir(&database).unwrap();
    fs::create_dir(&backups).unwrap();
    fs::create_dir(&restores).unwrap();
    let rejected = run_failure(
        &binary,
        &[
            "init",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--revision",
            "3333333333333333333333333333333333333333",
            "--profile",
            "production-complete",
        ],
    );
    assert!(
        String::from_utf8_lossy(&rejected.stderr)
            .contains("is not executable until its complete operation modules")
    );
    assert!(!control.exists());
}

#[test]
fn root_soak_runs_three_real_process_windows_on_the_workspace_filesystem() {
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_cognivium-soak")).unwrap();
    let current = std::env::current_dir().unwrap();
    let parent = current.join("target/soak-product-e2e");
    fs::create_dir_all(&parent).unwrap();
    let temporary = tempfile::Builder::new()
        .prefix("run.")
        .tempdir_in(&parent)
        .unwrap();
    let control = temporary.path().join("control");
    let database = temporary.path().join("database");
    let backups = temporary.path().join("backups");
    let restores = temporary.path().join("restores");
    fs::create_dir(&database).unwrap();
    fs::create_dir(&backups).unwrap();
    fs::create_dir(&restores).unwrap();
    let initialized = run(
        &binary,
        &[
            "init",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--revision",
            "1111111111111111111111111111111111111111",
        ],
    );
    let initialized: serde_json::Value = serde_json::from_slice(&initialized.stdout).unwrap();
    assert_eq!(initialized["status"], "initialized");
    assert_eq!(initialized["volatile_test_only"], false);
    assert_eq!(initialized["certified"], false);

    let executed = run(
        &binary,
        &[
            "run",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--max-attempts",
            "4",
        ],
    );
    let lines = String::from_utf8(executed.stdout).unwrap();
    let records = lines
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 4);
    assert!(records[..3].iter().all(|value| {
        value["status"] == "event_committed"
            && value["attempt"] == 1
            && value["authority_recovery"] == "unchanged_state"
    }));
    assert_eq!(records[3]["status"], "complete");
    assert_eq!(records[3]["authority_recovery"], "unchanged_state");
    assert_eq!(records[3]["decision"], "smoke_only");
    assert_eq!(records[3]["certified"], false);

    let inspection = SoakStore::inspect(&control).unwrap();
    assert_eq!(inspection.aggregate.event_count, 3);
    assert_eq!(inspection.aggregate.final_database_head, 6);
    let mut root_format_hash = blake3::Hasher::new();
    root_format_hash.update(b"cognivium-database-root-format-v1\0");
    root_format_hash.update(&fs::read(database.join("FORMAT")).unwrap());
    assert_eq!(
        cogniviumdb::database_root_format_digest(),
        *root_format_hash.finalize().as_bytes()
    );
    assert_eq!(
        inspection.aggregate.decision,
        CertificationDecision::SmokeOnly
    );
    assert_eq!(inspection.diagnostic_count, 0);
    assert_eq!(inspection.aggregate.operations.ingest, 6);
    assert_eq!(inspection.aggregate.operations.query, 6);
    assert_eq!(inspection.aggregate.operations.historical_query, 3);
    assert_eq!(inspection.aggregate.operations.checkpoint, 3);
    assert_eq!(inspection.aggregate.operations.verify, 3);
    assert_eq!(inspection.aggregate.operations.backup, 1);
    assert_eq!(inspection.aggregate.operations.restore, 1);
    assert_eq!(inspection.aggregate.operations.process_restart, 3);
    assert!(
        backups
            .join("window-00000000000000000001/BACKUP-MANIFEST.json")
            .is_file()
    );
    assert!(
        restores
            .join("window-00000000000000000001/BACKUP-MANIFEST.json")
            .is_file()
    );

    let sealed = run(
        &binary,
        &[
            "report",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
        ],
    );
    let sealed: serde_json::Value = serde_json::from_slice(&sealed.stdout).unwrap();
    assert_eq!(sealed["status"], "sealed");
    assert_eq!(sealed["event_count"], 3);
    assert_eq!(sealed["certified"], false);
    assert!(control.join("report/FINAL.json").is_file());
    let final_report: serde_json::Value =
        serde_json::from_slice(&fs::read(control.join("report/FINAL.json")).unwrap()).unwrap();
    let latency = &final_report["body"]["timing"]["operation_latency"];
    assert_eq!(latency["algorithm"], "binary_significand_4_v1");
    assert_eq!(latency["query"]["count"], 9);
    assert_eq!(latency["write"]["count"], 6);
    assert_eq!(latency["maintenance"]["count"], 8);
    assert!(
        final_report["body"]["verdict"]["blockers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|blocker| blocker != "operation_latency_missing")
    );

    let sealed_inspection = SoakStore::inspect(&control).unwrap();
    assert!(matches!(
        sealed_inspection.report,
        ReportStatus::Sealed {
            cleanup_pending: false,
            certified: false,
            ..
        }
    ));
    let rejected = run_failure(
        &binary,
        &[
            "run",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--max-attempts",
            "1",
        ],
    );
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("SOAK_CONFLICT"));

    let repeated = run(
        &binary,
        &[
            "report",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
        ],
    );
    let repeated: serde_json::Value = serde_json::from_slice(&repeated.stdout).unwrap();
    assert_eq!(repeated["report_digest"], sealed["report_digest"]);
}

#[test]
fn committed_business_work_replays_after_worker_receipt_is_lost() {
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_cognivium-soak")).unwrap();
    let current = std::env::current_dir().unwrap();
    let parent = current.join("target/soak-product-e2e");
    fs::create_dir_all(&parent).unwrap();
    let temporary = tempfile::Builder::new()
        .prefix("replay.")
        .tempdir_in(&parent)
        .unwrap();
    let control = temporary.path().join("control");
    let database = temporary.path().join("database");
    let backups = temporary.path().join("backups");
    let restores = temporary.path().join("restores");
    fs::create_dir(&database).unwrap();
    fs::create_dir(&backups).unwrap();
    fs::create_dir(&restores).unwrap();
    run(
        &binary,
        &[
            "init",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--revision",
            "2222222222222222222222222222222222222222",
            "--min-windows",
            "1",
            "--max-events",
            "2",
            "--max-backup-generations",
            "1",
        ],
    );

    let wrapper = temporary.path().join("discard-receipt-worker.sh");
    fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\n\"{}\" \"$@\" >/dev/null\nexit 23\n",
            binary.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    let failed = run_failure(
        &binary,
        &[
            "run",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--worker-program",
            text(&wrapper),
            "--max-attempts",
            "1",
        ],
    );
    let failed_stdout = String::from_utf8(failed.stdout).unwrap();
    let failure: serde_json::Value =
        serde_json::from_str(failed_stdout.lines().next().unwrap()).unwrap();
    assert_eq!(failure["status"], "attempt_failed");
    assert_eq!(failure["attempt"], 1);
    assert_eq!(failure["error_code"], "SOAK_WORKER_EXIT");

    let resumed = run(
        &binary,
        &[
            "run",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--max-attempts",
            "2",
        ],
    );
    let resumed = String::from_utf8(resumed.stdout).unwrap();
    let committed: serde_json::Value =
        serde_json::from_str(resumed.lines().next().unwrap()).unwrap();
    assert_eq!(committed["status"], "event_committed");
    assert_eq!(committed["sequence"], 0);
    assert_eq!(committed["attempt"], 2);
    let inspection = SoakStore::inspect(&control).unwrap();
    assert_eq!(inspection.aggregate.event_count, 1);
    assert_eq!(inspection.aggregate.final_database_head, 2);
    assert_eq!(inspection.diagnostic_count, 1);
    assert_eq!(inspection.current_failed_attempts, 0);

    run(
        &binary,
        &[
            "report",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
        ],
    );
    let final_report: serde_json::Value =
        serde_json::from_slice(&fs::read(control.join("report/FINAL.json")).unwrap()).unwrap();
    let latency = &final_report["body"]["timing"]["operation_latency"];
    assert_eq!(latency["query"]["count"], 3);
    assert_eq!(latency["write"]["count"], 2);
    assert_eq!(latency["maintenance"]["count"], 2);
}
