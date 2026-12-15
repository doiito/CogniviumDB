//! Actual abrupt process exit; parent retains physical admission and evidence.
use super::*;
use std::{
    path::Path,
    process::{Command, Stdio},
    time::Instant,
};

const ROOT: &str = "COGNIVIUM_ACTIVE_COMMIT_EXIT_ROOT";
const MODE: &str = "COGNIVIUM_ACTIVE_COMMIT_EXIT_MODE";
const ENTRY: &str = "engine::initialization::encrypted_bootstrap::tests::retention_restore::online::process::actual_process_exit_before_wal_and_after_state_reopens_the_original_active_history";

fn child(root: &Path, mode: &str) {
    let provider = Arc::new(ControlledProvider::default());
    let mut config = DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.wal.segment_bytes = 1024;
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, resources).unwrap());
    if mode == "before-wal" {
        assert_eq!(
            db.ingest(
                "kms-seed",
                "fill-original-current",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
            4
        );
        let weak = Arc::downgrade(&db);
        provider.set(move |context, generate| {
            if generate && context[64] == ObjectKind::Wal as u8 {
                assert_eq!(
                    weak.upgrade().unwrap().active_retention_window_for_test(),
                    (true, true)
                );
                eprintln!("ACTIVE_PROCESS_EXIT before original WAL append");
                std::process::exit(86);
            }
        });
        let case = db.active_business_case_for_test(0);
        case(&db, "original-exit-record").unwrap();
    } else {
        assert_eq!(mode, "after-state");
        let weak = Arc::downgrade(&db);
        crate::engine::authority::with_evidence_read_hook(
            Box::new(move || {
                let db = weak.upgrade().unwrap();
                assert_eq!(db.active_retention_window_for_test(), (true, true));
                pending(db.ready().unwrap_err());
                eprintln!("ACTIVE_PROCESS_EXIT actual durable after-authority point");
                std::process::exit(86);
            }),
            || {
                db.ingest(
                    "tenant",
                    "original-exit-record",
                    crate::engine::tests::input(),
                )
            },
        )
        .unwrap();
    }
    panic!("actual process fault point was not reached: {mode}");
}

#[test]
fn actual_process_exit_before_wal_and_after_state_reopens_the_original_active_history() {
    if let Some(root) = std::env::var_os(ROOT) {
        child(Path::new(&root), &std::env::var(MODE).unwrap());
        unreachable!();
    }
    let _physical = crate::engine::test_native_admission::physical_permit();
    for mode in ["before-wal", "after-state"] {
        let f = seed_with_wal(true, 0, None, None, Some(1024));
        let output = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let stdout = std::fs::File::create(output.path().join("child.stdout")).unwrap();
        let stderr = std::fs::File::create(output.path().join("child.stderr")).unwrap();
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args([ENTRY, "--exact", "--nocapture"])
            .env(ROOT, f.root.path())
            .env(MODE, mode)
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
        let endpoint = Instant::now() + Duration::from_secs(120);
        let status = loop {
            if let Some(status) = process.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= endpoint {
                process.kill().unwrap();
                process.wait().unwrap();
                panic!("actual Active process did not finish within its test controller bound");
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(
            status.code(),
            Some(86),
            "{mode}: {}",
            std::fs::read_to_string(output.path().join("child.stderr")).unwrap()
        );
        let (db, _, _) = public(&f);
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), 4);
        if mode == "before-wal" {
            let case = db.active_business_case_for_test(0);
            assert_eq!(case(&db, "original-exit-record").unwrap(), (5, false));
            assert_eq!(case(&db, "original-exit-record").unwrap(), (5, true));
        } else {
            let response = db
                .ingest(
                    "tenant",
                    "original-exit-record",
                    crate::engine::tests::input(),
                )
                .unwrap();
            assert!(response.idempotent_replay && response.commit_seq == 4);
            assert_eq!(
                db.ingest(
                    "tenant",
                    "after-process-recovery",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
                5
            );
        }
        db.ready().unwrap();
        assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
        eprintln!(
            "ACTIVE_RETENTION_PROCESS {}",
            serde_json::json!({"mode":mode,"actual_exit_code":status.code(),"recovered_head":4,"continued_head":db.commit_seq().unwrap(),"process_exit_not_hardware_power_loss":true})
        );
    }
}
