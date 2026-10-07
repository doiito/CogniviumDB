//! Deterministic control receipts: no sleeps and no simulated model SLA claims.
use cogniviumdb::{Database, DatabaseConfig};

use super::journal::Journal;
use super::policy::ACCEPTANCE_POLICY;
use super::record::{Failure, STAGES, Stage};
use super::series;
use super::tests::complete_control_receipt;
use crate::paired_samples::{Arm, PairPlan, Sample};

fn sample(arm: Arm) -> Sample {
    Sample {
        pair: 0,
        arm,
        series_identity: [1; 32],
        pair_identity: [4; 32],
        passed: false,
    }
}

#[test]
fn wall_failure_keeps_functional_success_and_durable_two_dimension_summary() {
    for primary_failure in [false, true] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let report = root.path().join("series.jsonl");
        let mut journal = Journal::create(
            &report,
            PairPlan::parse("pilot", "1").unwrap(),
            [1; 32],
            [[2; 32], [3; 32]],
        )
        .unwrap();
        for arm in [Arm::Disabled, Arm::Reuse] {
            let database =
                Database::open(DatabaseConfig::new(root.path().join(arm.name()))).unwrap();
            let mut receipt = complete_control_receipt(sample(arm), database);
            if arm == Arm::Disabled {
                receipt.build_elapsed_nanos = Some(ACCEPTANCE_POLICY.build_wall_limit_nanos + 1);
                if primary_failure {
                    receipt.failure = Some(Failure::new(Stage::Build, "PRIMARY_FAILURE"));
                }
                assert_eq!(receipt.functional_passed(), !primary_failure);
                assert!(!receipt.wall_passed() && !receipt.passed());
            } else {
                receipt.build_elapsed_nanos = Some(ACCEPTANCE_POLICY.build_wall_limit_nanos);
                assert!(receipt.passed());
            }
            journal.record(&receipt).unwrap();
        }
        let summary = journal.finish().unwrap();
        assert!(summary.complete && !summary.all_passed && !summary.production_certified);
        assert_eq!(summary.failed_arms, 1); // Not the sum of failure dimensions.
        assert_eq!(summary.functional_failed_arms, u16::from(primary_failure));
        assert_eq!(summary.wall_failed_arms, 1);
        assert_eq!(summary.acceptance_policy, ACCEPTANCE_POLICY);
        let frames = std::fs::read_to_string(report)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(frames.len(), 4);
        assert_eq!(
            frames[0]["acceptance_policy"],
            serde_json::to_value(ACCEPTANCE_POLICY).unwrap()
        );
        assert_eq!(
            frames[3]["functional_failed_arms"],
            u16::from(primary_failure)
        );
        assert_eq!(frames[3]["wall_failed_arms"], 1);
        assert_eq!(
            frames[1]["receipt"]["completed"],
            serde_json::to_value(STAGES).unwrap()
        );
        if primary_failure {
            assert_eq!(frames[1]["receipt"]["failure"]["code"], "PRIMARY_FAILURE");
        } else {
            assert!(frames[1]["receipt"]["failure"].is_null());
        }
    }
}

#[test]
fn slow_functional_success_executes_other_arm_and_preserves_pair_and_parent() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let owner = tempfile::tempdir_in(root.path()).unwrap();
    let owner_path = owner.path().to_owned();
    let mut journal = Journal::create(
        &root.path().join("series.jsonl"),
        PairPlan::parse("pilot", "1").unwrap(),
        [1; 32],
        [[2; 32], [3; 32]],
    )
    .unwrap();
    let mut executed = Vec::new();
    let summary = series::run(owner, &mut journal, |_, path, sample| {
        let database = Database::open(DatabaseConfig::new(path.join(sample.arm.name()))).unwrap();
        let mut receipt = complete_control_receipt(sample, database);
        assert!(receipt.functional_passed());
        assert_eq!(receipt.completed, STAGES);
        if sample.arm == Arm::Disabled {
            receipt.build_elapsed_nanos = Some(65_493_688_123);
        }
        executed.push((sample.arm, path.to_owned()));
        Ok(receipt)
    })
    .unwrap();
    assert_eq!(
        executed.iter().map(|(arm, _)| *arm).collect::<Vec<_>>(),
        vec![Arm::Disabled, Arm::Reuse]
    );
    assert!(summary.complete && !summary.all_passed);
    assert_eq!(
        (
            summary.failed_arms,
            summary.functional_failed_arms,
            summary.wall_failed_arms
        ),
        (1, 0, 1)
    );
    assert!(owner_path.is_dir());
    assert_eq!(executed[0].1, executed[1].1);
    assert!(executed[0].1.is_dir());
}
