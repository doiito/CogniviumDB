//! Functional/control evidence only: these fixtures do not execute a model.
use std::cell::Cell;

use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::engine::LearnedSparseInferenceSnapshot;
use cogniviumdb::{Database, DatabaseConfig};

use super::case::{ArmRequest, execute, execute_body, observe_build};
use super::journal::Journal;
use super::record::{
    ArmReceipt, Failure, STAGES, Stage, WorkCounters, resources_zero, verify_counts,
};
use crate::paired_samples::{Arm, PairPlan, Sample};
use crate::paths::RuntimeRoots;
use crate::runtime_config::RuntimeConfig;

fn sample(arm: Arm) -> Sample {
    Sample {
        pair: 0,
        arm,
        series_identity: [1; 32],
        pair_identity: [4; 32],
        passed: false,
    }
}

fn receipt(arm: Arm) -> ArmReceipt {
    ArmReceipt::new(
        sample(arm),
        if arm == Arm::Disabled {
            [2; 32]
        } else {
            [3; 32]
        },
        [5; 32],
    )
}

fn counters(database: &Database, arm: Arm) -> WorkCounters {
    let mut value: WorkCounters = database.metrics().unwrap().into();
    value.commit_seq = 1495;
    value.inference = Some(LearnedSparseInferenceSnapshot {
        configured_sessions: 1,
        available_sessions: 1,
        in_use_sessions: 0,
        queued_waiters: 0,
        peak_in_use_sessions: 0,
        peak_queued_waiters: 0,
        acquisitions: 0,
        deadline_rejections: 0,
        queue_rejections: 0,
        execution: Default::default(),
        document_reuse: cognivium_learned_sparse_cache::DocumentReuseSnapshot {
            enabled: arm == Arm::Reuse,
            ..Default::default()
        },
    });
    value
}

pub(super) fn complete_control_receipt(sample: Sample, database: Database) -> ArmReceipt {
    let observer = database.benchmark_resource_observer().unwrap();
    let mut record = ArmReceipt::new(
        sample,
        if sample.arm == Arm::Disabled {
            [2; 32]
        } else {
            [3; 32]
        },
        [5; 32],
    );
    record.completed = STAGES.to_vec();
    record.current = Stage::Close;
    record.build_elapsed_nanos = Some(1);
    record.before = Some(counters(&database, sample.arm));
    let mut after = record.before.unwrap();
    after.commit_seq = 1496;
    after.external.source_pull_records_total = 256;
    after
        .inference
        .as_mut()
        .unwrap()
        .document_reuse
        .document_hits = 1;
    record.after = Some(after);
    drop(database);
    record.close = Some(observer.snapshot().unwrap());
    record
}

#[test]
fn original_count_and_cache_assertions_reject_missing_underflow_and_no_hit() {
    let root = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    for arm in [Arm::Disabled, Arm::Reuse] {
        let before = counters(&database, arm);
        let mut after = before;
        after.commit_seq = 1496;
        after.external.source_pull_records_total = 256;
        after
            .inference
            .as_mut()
            .unwrap()
            .document_reuse
            .document_hits = 1;
        assert!(verify_counts(&before, &after, arm).is_ok());
        for mutation in 0..6 {
            let mut broken = after;
            match mutation {
                0 => broken.external.source_pull_records_total = 255,
                1 => broken.external.source_pull_errors_total = 1,
                2 => broken.commit_seq = 1497,
                3 => broken.inference = None,
                4 => broken.inference.as_mut().unwrap().document_reuse.enabled = arm != Arm::Reuse,
                _ => broken.external.source_pull_records_total = u64::MAX,
            }
            assert!(verify_counts(&before, &broken, arm).is_err());
        }
        let mut underflow = before;
        underflow.external.source_pull_records_total = 257;
        assert!(verify_counts(&underflow, &after, arm).is_err());
        after
            .inference
            .as_mut()
            .unwrap()
            .document_reuse
            .document_hits = 0;
        assert_eq!(
            verify_counts(&before, &after, arm).is_ok(),
            arm == Arm::Disabled
        );
    }
}

#[test]
fn real_database_error_and_unwind_drop_owners_before_close_observation() {
    for panic in [false, true] {
        for stage in [Stage::SourceVerify, Stage::Build, Stage::ResultVerify] {
            let root = tempfile::tempdir().unwrap();
            let result = execute_body(
                receipt(Arm::Disabled),
                &mut |_| Ok(()),
                |receipt, observer, _| {
                    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
                    *observer = Some(database.benchmark_resource_observer().unwrap());
                    receipt.before = Some(database.metrics().unwrap().into());
                    receipt.current = stage;
                    receipt.diagnostic_failure = Some(Failure::new(stage, "DIAGNOSTIC_FAILURE"));
                    if stage == Stage::ResultVerify {
                        // Simulated completed build timing; never a measured model sample.
                        receipt.build_elapsed_nanos = Some(17);
                        receipt.after = Some(database.metrics().unwrap().into());
                    }
                    if panic {
                        panic!("injected stage unwind");
                    }
                    Err(Failure::new(stage, "PRIMARY_FAILURE"))
                },
            );
            assert!(!result.passed());
            assert!(resources_zero(result.close.as_ref().unwrap()));
            assert_eq!(result.close_failure, None);
            assert_eq!(
                result.failure,
                Some(Failure::new(
                    stage,
                    if panic {
                        "SPARSE_PAIR_PANIC"
                    } else {
                        "PRIMARY_FAILURE"
                    }
                ))
            );
            assert_eq!(
                result.diagnostic_failure,
                Some(Failure::new(stage, "DIAGNOSTIC_FAILURE"))
            );
            assert_eq!(
                result.build_elapsed_nanos,
                (stage == Stage::ResultVerify).then_some(17)
            );
            assert_eq!(result.after.is_some(), stage == Stage::ResultVerify);
            assert!(result.before.is_some());
            // A surviving observer must not keep the lock/model/database owner alive.
            drop(Database::open(DatabaseConfig::new(root.path())).unwrap());
        }
    }
}

#[test]
fn missing_observer_and_close_failure_never_masquerade_as_zero() {
    let first = execute_body(receipt(Arm::Disabled), &mut |_| Ok(()), |_, _, _| {
        Err(Failure::new(Stage::Open, "PRIMARY_FAILURE"))
    });
    assert!(first.close.is_none());
    assert_eq!(
        first.close_failure,
        Some(Failure::new(Stage::Close, "SPARSE_PAIR_CLOSE_UNOBSERVED"))
    );
    for panic in [false, true] {
        let result = execute_body(
            receipt(Arm::Disabled),
            &mut |stage| {
                assert_eq!(stage, Stage::Close);
                if panic {
                    panic!("injected close observation unwind");
                }
                Err(Failure::new(Stage::Close, "CLOSE_FAILURE"))
            },
            |_, _, _| Err(Failure::new(Stage::Build, "PRIMARY_FAILURE")),
        );
        assert_eq!(
            result.failure,
            Some(Failure::new(Stage::Build, "PRIMARY_FAILURE"))
        );
        assert!(result.close.is_none() && !result.passed());
        assert_eq!(
            result.close_failure,
            Some(Failure::new(
                Stage::Close,
                if panic {
                    "SPARSE_PAIR_PANIC"
                } else {
                    "CLOSE_FAILURE"
                }
            ))
        );
    }
}

#[test]
fn returned_build_failure_is_preserved_when_metric_capture_errors_or_panics() {
    for panic in [false, true] {
        let mut receipt = receipt(Arm::Disabled);
        let result = observe_build::<()>(
            &mut receipt,
            || Err(cogniviumdb::Error::DeadlineExceeded),
            || {
                if panic {
                    panic!("injected metric capture unwind");
                }
                Err(cogniviumdb::Error::NotFound)
            },
        );
        assert_eq!(result, Err(Failure::new(Stage::Build, "DEADLINE_EXCEEDED")));
        assert!(receipt.build_elapsed_nanos.is_some());
        assert!(receipt.after.is_none() && receipt.diagnostic_failure.is_some());
        assert!(!receipt.passed());
    }
}

#[test]
fn zero_predicate_checks_every_resource_domain() {
    let root = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let observer = database.benchmark_resource_observer().unwrap();
    drop(database);
    let zero = observer.snapshot().unwrap();
    assert!(resources_zero(&zero));
    for domain in 0..5 {
        let mut held = zero.clone();
        match domain {
            0 => held.retained_memory.used = 1,
            1 => held.device_io.inflight_operations = 1,
            2 => held.device_io.inflight_bytes = 1,
            3 => held.device_io.capacity.reserved_bytes = 1,
            _ => held.device_io.classes.values_mut().next().unwrap().queued = 1,
        }
        assert!(!resources_zero(&held));
    }
}

#[test]
fn completed_receipts_can_publish_but_missing_stage_timing_or_observation_cannot_pass() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("series.jsonl");
    let mut journal = Journal::create(
        &path,
        PairPlan::parse("pilot", "1").unwrap(),
        [1; 32],
        [[2; 32], [3; 32]],
    )
    .unwrap();
    for arm in [Arm::Disabled, Arm::Reuse] {
        let database = Database::open(DatabaseConfig::new(root.path().join(arm.name()))).unwrap();
        let observer = database.benchmark_resource_observer().unwrap();
        let mut record = receipt(arm);
        record.completed = STAGES.to_vec();
        record.current = Stage::Close;
        record.build_elapsed_nanos = Some(1);
        record.before = Some(counters(&database, arm));
        let mut after = record.before.unwrap();
        after.commit_seq = 1496;
        after.external.source_pull_records_total = 256;
        after
            .inference
            .as_mut()
            .unwrap()
            .document_reuse
            .document_hits = 1;
        record.after = Some(after);
        drop(database);
        record.close = Some(observer.snapshot().unwrap());
        assert!(record.passed());
        let saved = record.completed.pop();
        assert!(!record.passed());
        record.completed.push(saved.unwrap());
        record.build_elapsed_nanos = None;
        assert!(!record.passed());
        record.build_elapsed_nanos = Some(1);
        let close = record.close.take();
        assert!(!record.passed());
        record.close = close;
        journal.record(&record).unwrap();
    }
    let summary = journal.finish().unwrap();
    assert!(summary.complete && summary.all_passed);
    assert!(!summary.production_certified); // Synthetic counters do not establish a model SLA.
}

#[test]
fn functionally_complete_slow_build_cannot_pass_wall_gate() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let mut record = complete_control_receipt(sample(Arm::Disabled), database);
    assert!(record.passed());
    for elapsed in [60_000_000_001, 60_435_449_489, 65_493_688_123, u64::MAX] {
        record.build_elapsed_nanos = Some(elapsed);
        assert!(!record.passed(), "accepted slow build: {elapsed} ns");
    }
}

#[test]
fn real_restore_detects_frozen_manifest_drift_before_opening_model() {
    let root = tempfile::tempdir().unwrap();
    let source = Database::open(DatabaseConfig::new(root.path().join("source"))).unwrap();
    let backup = root.path().join("backup");
    let mut manifest = source.backup(&backup).unwrap();
    drop(source);
    manifest.created_at += 1;
    let target = root.path().join("target");
    let (_, workload) = super::super::rotation_test_support::plan_and_workload_for_windows(68);
    let document = LearnedSparseConfigDocument::parse(
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/config/learned-sparse.json"
        )),
        &Default::default(),
    )
    .unwrap();
    let runtime = RuntimeConfig::new(
        &RuntimeRoots {
            control: root.path().join("control"),
            database: target.clone(),
            backups: root.path().join("backups"),
            restores: root.path().join("restores"),
            volatile_test_only: true,
        },
        &workload,
        Some(document),
    )
    .unwrap();
    let opened = Cell::new(false);
    let result = execute(
        ArmRequest {
            backup: &backup,
            database_root: &target,
            expected_manifest: &manifest,
            runtime: &runtime,
            sample: sample(Arm::Disabled),
        },
        |stage| {
            if stage == Stage::Open {
                opened.set(true);
            }
            Ok(())
        },
    );
    assert_eq!(
        result.failure,
        Some(Failure::new(Stage::Restore, "SPARSE_PAIR_SOURCE_IDENTITY"))
    );
    assert!(!opened.get());
    assert!(result.close.is_none() && !result.passed());
    assert!(target.is_dir()); // Restored failure evidence remains; executor does not remove it.
    assert!(cognivium_backup_local::verify(&target, &Default::default()).is_ok());
}

#[test]
fn failures_serialize_codes_not_database_text_or_panic_payloads() {
    let secret = "sensitive tenant query text";
    for error in [
        cogniviumdb::Error::InvalidInput(secret.into()),
        cogniviumdb::Error::CodedConflict {
            code: "SAFE_CODE".into(),
            message: secret.into(),
        },
        cogniviumdb::Error::Backpressure {
            code: secret.into(),
            message: secret.into(),
        },
    ] {
        let failure = Failure::database(Stage::Build, &error);
        assert!(!serde_json::to_string(&failure).unwrap().contains(secret));
    }
    assert_eq!(
        Failure::new(Stage::Open, &"A".repeat(97)).code,
        "SPARSE_PAIR_INVALID_ERROR_CODE"
    );
}
