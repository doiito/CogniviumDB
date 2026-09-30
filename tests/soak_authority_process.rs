#![cfg(feature = "fault-injection")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use cognivium_soak_certification::{
    AttemptDiagnostic, AuthorityRecoveryMode, AuthorityStateFaultPoint, FailureStage, SoakStore,
    WINDOW_AUTHORITY_STATE_BYTES, WINDOW_DIAGNOSTIC_BYTES,
};
use cognivium_testkit::process::run;

fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn initialize(root: &Path) {
    let database = root.join("database");
    let backups = root.join("backups");
    let restores = root.join("restores");
    fs::create_dir(&database).unwrap();
    fs::create_dir(&backups).unwrap();
    fs::create_dir(&restores).unwrap();
    let status = run(Command::new(env!("CARGO_BIN_EXE_cognivium-soak")).args([
        "init",
        "--control-root",
        text(&root.join("control")),
        "--database-root",
        text(&database),
        "--backup-root",
        text(&backups),
        "--restore-root",
        text(&restores),
        "--revision",
        "1111111111111111111111111111111111111111",
        "--min-windows",
        "1",
        "--max-events",
        "2",
    ]))
    .unwrap();
    assert!(status.success());
}

fn next_diagnostic(store: &SoakStore) -> AttemptDiagnostic {
    let attempt = store.current_failed_attempts().checked_add(1).unwrap();
    AttemptDiagnostic {
        run_id: store.plan().run_id,
        plan_digest: store.plan_digest(),
        request_digest: [0x42; 32],
        previous_diagnostic_digest: store.previous_diagnostic_digest(),
        sequence: store.next_sequence(),
        attempt,
        stage: FailureStage::WorkerExit,
        error_code: "SOAK_WORKER_EXIT".into(),
        exit_code: Some(86),
        terminating_signal: None,
        timed_out: false,
        started_unix_ms: 1_700_000_001_000 + u64::from(attempt),
        finished_unix_ms: 1_700_000_001_001 + u64::from(attempt),
        stderr_observed_bytes: 0,
        stderr_digest: *blake3::hash(&[]).as_bytes(),
        stderr_truncated: false,
    }
}

fn authority_slot_paths(control: &Path) -> Vec<PathBuf> {
    let mut paths = fs::read_dir(control.join("state/authority"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    paths.sort_unstable();
    assert_eq!(paths.len(), 2);
    paths
}

fn corrupt_both_authority_state_slots(control: &Path) {
    let directory = control.join("state/authority");
    for path in authority_slot_paths(control) {
        let mut bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), WINDOW_AUTHORITY_STATE_BYTES);
        bytes[700] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        fs::File::open(path).unwrap().sync_all().unwrap();
    }
    fs::File::open(directory).unwrap().sync_all().unwrap();
}

#[test]
fn authority_state_exit_at_every_publication_boundary_recovers_and_retries() {
    for point in AuthorityStateFaultPoint::ALL {
        let temporary = tempfile::tempdir().unwrap();
        initialize(temporary.path());
        let control = temporary.path().join("control");
        let mut seeded = SoakStore::open(&control).unwrap();
        let first = next_diagnostic(&seeded);
        seeded.append_diagnostic(&first).unwrap();
        drop(seeded);
        assert_eq!(authority_slot_paths(&control).len(), 2);
        let reset = AuthorityStateFaultPoint::RESET.contains(&point);
        if reset {
            corrupt_both_authority_state_slots(&control);
        }
        let encoded = serde_json::to_value(point).unwrap();
        let status = run(
            Command::new(env!("CARGO_BIN_EXE_cognivium-soak-authority-probe"))
                .arg("--control-root")
                .arg(&control)
                .arg("--point")
                .arg(encoded.as_str().unwrap()),
        )
        .unwrap();
        assert_eq!(status.code(), Some(86), "fault point {point:?}");

        let recovered = SoakStore::open(&control).unwrap();
        if reset {
            assert_eq!(recovered.recovery_mode(), AuthorityRecoveryMode::FullScan);
        } else {
            assert!(matches!(
                recovered.recovery_mode(),
                AuthorityRecoveryMode::TailReplay | AuthorityRecoveryMode::UnchangedState
            ));
        }
        let committed = if reset { 1 } else { 2 };
        assert_eq!(recovered.diagnostic_count(), committed);
        assert_eq!(
            recovered.current_failed_attempts(),
            u32::try_from(committed).unwrap()
        );
        let committed_digest = recovered.previous_diagnostic_digest();
        drop(recovered);

        let entries = fs::read_dir(control.join("diagnostics"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(entries.len(), usize::try_from(committed).unwrap());
        for entry in entries {
            assert_eq!(
                entry.metadata().unwrap().len(),
                WINDOW_DIAGNOSTIC_BYTES as u64
            );
        }
        let inspection = SoakStore::inspect(&control).unwrap();
        assert_eq!(inspection.diagnostic_count, committed);
        assert_eq!(
            inspection.current_failed_attempts,
            u32::try_from(committed).unwrap()
        );
        assert_eq!(inspection.final_diagnostic_digest, committed_digest);

        let mut retry = SoakStore::open(&control).unwrap();
        let diagnostic = next_diagnostic(&retry);
        retry.append_diagnostic(&diagnostic).unwrap();
        drop(retry);
        let final_reopen = SoakStore::open(&control).unwrap();
        assert_eq!(final_reopen.diagnostic_count(), committed + 1);
        assert_eq!(
            final_reopen.current_failed_attempts(),
            u32::try_from(committed + 1).unwrap()
        );
        drop(final_reopen);
        let final_inspection = SoakStore::inspect(&control).unwrap();
        assert_eq!(final_inspection.diagnostic_count, committed + 1);
        assert_eq!(
            final_inspection.current_failed_attempts,
            u32::try_from(committed + 1).unwrap()
        );
    }
}
