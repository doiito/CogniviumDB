use super::format_identity::directory_snapshot;
use super::*;
use std::cell::Cell;

#[test]
fn checked_report_rejects_before_pending_recovery_and_releases_writer_lock() {
    // Complete pending, truncated pending, and already-sealed cleanup are all
    // recovery writes. No one of them may happen before caller admission.
    for state in 0..4 {
        let temporary = tempdir().unwrap();
        let root = temporary.path().join("control");
        let (plan, workload, environment) = completed_report_store(&root);
        let report = SoakStore::publish_final_report(&root, environment.clone()).unwrap();
        let final_path = root.join("report/FINAL.json");
        let pending = root.join(format!(
            "report/FINAL-{:?}.pending",
            Hex32::new(report.digest())
        ));
        if state == 2 {
            fs::hard_link(&final_path, &pending).unwrap();
        } else if state < 2 {
            fs::rename(&final_path, &pending).unwrap();
            if state == 1 {
                fs::write(&pending, b"{\n").unwrap();
            }
        }
        let before = directory_snapshot(&root);
        let open_error = SoakStore::open_checked(&root, |actual, actual_workload| {
            assert_eq!(actual, &plan);
            assert_eq!(actual_workload, &workload);
            Err(cognivium_common::StableError::new(
                "TEST_CONFIG_MISMATCH",
                "configuration rejected",
            ))
        })
        .unwrap_err();
        assert_eq!(open_error.code, "TEST_CONFIG_MISMATCH");
        assert_eq!(directory_snapshot(&root), before);
        // Correct identity never bypasses the report's write fence.
        assert_eq!(
            SoakStore::open_checked(&root, |_, _| Ok(()))
                .unwrap_err()
                .code,
            "SOAK_CONFLICT"
        );
        assert_eq!(directory_snapshot(&root), before);
        let calls = Cell::new(0);
        let error = SoakStore::publish_final_report_checked(
            &root,
            environment.clone(),
            |actual, actual_workload| {
                calls.set(calls.get() + 1);
                assert_eq!(actual, &plan);
                assert_eq!(actual_workload, &workload);
                assert_eq!(
                    SoakStore::publish_final_report(&root, environment.clone())
                        .unwrap_err()
                        .code,
                    "SOAK_CONFLICT"
                );
                Err(cognivium_common::StableError::new(
                    "TEST_CONFIG_MISMATCH",
                    "configuration rejected",
                ))
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "TEST_CONFIG_MISMATCH");
        assert_eq!(calls.get(), 1);
        assert_eq!(directory_snapshot(&root), before);
        let recovered = SoakStore::publish_final_report_checked(
            &root,
            environment,
            |actual, actual_workload| {
                assert_eq!(actual, &plan);
                assert_eq!(actual_workload, &workload);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(recovered.bytes(), report.bytes());
        assert!(final_path.is_file());
        assert!(!pending.exists());
    }
}

#[test]
fn checked_report_panic_has_no_publication_and_does_not_poison_writer_lock() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("control");
    let (plan, workload, environment) = completed_report_store(&root);
    let before = directory_snapshot(&root);
    let result = std::panic::catch_unwind(|| {
        let _ = SoakStore::publish_final_report_checked(
            &root,
            environment.clone(),
            |actual, actual_workload| {
                assert_eq!(actual, &plan);
                assert_eq!(actual_workload, &workload);
                panic!("injected pure admission unwind");
            },
        );
    });
    assert!(result.is_err());
    assert_eq!(directory_snapshot(&root), before);
    let report =
        SoakStore::publish_final_report_checked(&root, environment, |_, _| Ok(())).unwrap();
    assert_eq!(report.body().run.run_id.into_inner(), plan.run_id);
    assert!(root.join("report/FINAL.json").is_file());
}
