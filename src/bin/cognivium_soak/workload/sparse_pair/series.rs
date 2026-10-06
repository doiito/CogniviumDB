//! Pair ordering and private ownership, independent of model inference/binding.
use std::os::unix::ffi::OsStrExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

use super::journal::{DurableSink, Journal, JournalError, Summary};
use super::record::ArmReceipt;
use crate::paired_samples::Sample;

pub(super) trait Workspace {
    fn path(&self) -> &Path;
    fn retain(self);
}

impl Workspace for tempfile::TempDir {
    fn path(&self) -> &Path {
        self.path()
    }
    fn retain(self) {
        eprintln!("retained paired workspace: {}", self.keep().display());
    }
}

impl Workspace for crate::assets::Fixture {
    fn path(&self) -> &Path {
        self.directory.path()
    }
    fn retain(self) {
        // The shared bundle and nested failed pairs must survive together.
        eprintln!(
            "retained paired fixture: {}",
            self.directory.keep().display()
        );
    }
}

pub(super) struct Preserve<O: Workspace> {
    owner: Option<O>,
    successful: bool,
}

impl<O: Workspace> Preserve<O> {
    pub fn new(owner: O) -> Self {
        Self {
            owner: Some(owner),
            successful: false,
        }
    }
    pub fn owner(&self) -> &O {
        self.owner.as_ref().expect("owner has not been transferred")
    }
    pub fn into_owner(mut self) -> O {
        self.owner.take().expect("owner has not been transferred")
    }
}

impl<O: Workspace> Drop for Preserve<O> {
    fn drop(&mut self) {
        if !self.successful
            && let Some(owner) = self.owner.take()
        {
            owner.retain();
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SeriesError {
    Journal(JournalError),
    Filesystem,
    Setup,
    ExecutorPanic,
    Infrastructure,
}

pub(super) fn run<O: Workspace, W: DurableSink>(
    owner: O,
    journal: &mut Journal<W>,
    mut execute: impl FnMut(&O, &Path, Sample) -> Result<ArmReceipt, SeriesError>,
) -> Result<Summary, SeriesError> {
    let mut series = Preserve {
        owner: Some(owner),
        successful: false,
    };
    if journal.recorded() != 0 {
        return Err(SeriesError::Setup);
    }
    let owner = series.owner.as_ref().expect("owned until function returns");
    let plan = journal.plan();
    for pair in 0..plan.count() {
        let directory = tempfile::Builder::new()
            .prefix("pair-")
            .tempdir_in(owner.path())
            .map_err(|_| SeriesError::Filesystem)?;
        let mut pair_owner = Preserve {
            owner: Some(directory),
            successful: false,
        };
        let root = pair_owner
            .owner
            .as_ref()
            .expect("owned until both arms finish")
            .path();
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium-sparse-pair-workspace-v1\0");
        hash.update(&journal.identity());
        hash.update(&pair.to_le_bytes());
        hash.update(root.as_os_str().as_bytes());
        let pair_identity = *hash.finalize().as_bytes();
        let mut passed = true;
        for arm in plan.order(pair).map_err(|_| SeriesError::Setup)? {
            let sample = Sample {
                pair,
                arm,
                series_identity: journal.identity(),
                pair_identity,
                passed: false,
            };
            let receipt = catch_unwind(AssertUnwindSafe(|| execute(owner, root, sample)))
                .map_err(|_| SeriesError::ExecutorPanic)??;
            let actual = receipt.sample().map_err(|_| SeriesError::Infrastructure)?;
            if actual.pair != sample.pair
                || actual.arm != sample.arm
                || actual.series_identity != sample.series_identity
                || actual.pair_identity != sample.pair_identity
            {
                return Err(SeriesError::Infrastructure);
            }
            passed &= receipt.passed();
            journal.record(&receipt).map_err(SeriesError::Journal)?;
            // Ordinary build failures still run the other arm. Shared identity,
            // capacity or evidence infrastructure failures must stop the series.
            if receipt.failure.as_ref().is_some_and(|failure| {
                matches!(
                    failure.code.as_str(),
                    "SPARSE_PAIR_SOURCE_IDENTITY"
                        | "SPARSE_PAIR_RUNTIME_CONFIG"
                        | "SPARSE_PAIR_CONFIG_MISSING"
                        | "SPARSE_PAIR_CAPACITY"
                        | "SPARSE_PAIR_ROOT"
                        | "SPARSE_PAIR_ROOT_IDENTITY"
                )
            }) {
                return Err(SeriesError::Infrastructure);
            }
        }
        pair_owner.successful = passed;
    }
    let summary = journal.finish().map_err(SeriesError::Journal)?;
    // A failed pair keeps its parent too. A synced all-pass summary is required
    // before permitting the owner's normal cleanup, including shared model data.
    series.successful = summary.all_passed;
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::super::record::{Failure, Stage};
    use super::*;
    use crate::paired_samples::{Arm, PairPlan};

    #[test]
    fn ordinary_failures_complete_both_arms_alternate_and_retain_parent_and_children() {
        let outer = tempfile::tempdir().unwrap();
        let owned = tempfile::tempdir_in(outer.path()).unwrap();
        let owned_path = owned.path().to_owned();
        std::fs::write(
            owned_path.join("shared-model-marker"),
            b"functional fixture",
        )
        .unwrap();
        let plan = PairPlan::parse("pilot", "2").unwrap();
        let mut journal = Journal::create(
            &outer.path().join("report.jsonl"),
            plan,
            [1; 32],
            [[2; 32], [3; 32]],
        )
        .unwrap();
        let mut seen = Vec::new();
        let summary = run(owned, &mut journal, |_, path, sample| {
            seen.push((sample.pair, sample.arm, path.to_owned()));
            let mut receipt = ArmReceipt::new(
                sample,
                if sample.arm == Arm::Disabled {
                    [2; 32]
                } else {
                    [3; 32]
                },
                [5; 32],
            );
            receipt.failure = Some(Failure::new(Stage::Build, "DEADLINE_EXCEEDED"));
            Ok(receipt)
        })
        .unwrap();
        assert!(summary.complete && !summary.all_passed);
        assert_eq!(summary.recorded_arms, 4);
        assert_eq!(summary.failed_arms, 4);
        assert_eq!(
            seen.iter()
                .map(|(pair, arm, _)| (*pair, *arm))
                .collect::<Vec<_>>(),
            vec![
                (0, Arm::Disabled),
                (0, Arm::Reuse),
                (1, Arm::Reuse),
                (1, Arm::Disabled)
            ]
        );
        assert_eq!(seen[0].2, seen[1].2);
        assert_eq!(seen[2].2, seen[3].2);
        assert_ne!(seen[0].2, seen[2].2);
        assert!(seen.iter().all(|(_, _, path)| path.is_dir()));
        assert!(owned_path.join("shared-model-marker").is_file());
    }

    #[test]
    fn infrastructure_or_executor_panic_stops_without_success_summary_or_cleanup() {
        for fault in 0..3 {
            let outer = tempfile::tempdir().unwrap();
            let owned = tempfile::tempdir_in(outer.path()).unwrap();
            let owned_path = owned.path().to_owned();
            let report = outer.path().join("report.jsonl");
            let plan = PairPlan::parse("pilot", "1").unwrap();
            let mut journal = Journal::create(&report, plan, [1; 32], [[2; 32], [3; 32]]).unwrap();
            let mut calls = 0;
            let result = run(owned, &mut journal, |_, _, sample| {
                calls += 1;
                if fault == 0 {
                    panic!("injected executor preparation panic");
                }
                let mut receipt = ArmReceipt::new(sample, [2; 32], [5; 32]);
                if fault == 1 {
                    receipt.series_identity = [9; 32];
                } else {
                    receipt.failure = Some(Failure::new(Stage::Open, "SPARSE_PAIR_CAPACITY"));
                }
                Ok(receipt)
            });
            assert!(result.is_err());
            assert_eq!(calls, 1);
            assert!(owned_path.is_dir());
            assert!(
                !std::fs::read_to_string(report)
                    .unwrap()
                    .contains("\"kind\":\"summary\"")
            );
        }
    }

    #[test]
    fn cleanup_only_releases_successful_pairs_and_never_orphans_failed_children() {
        use cogniviumdb::{Database, DatabaseConfig};
        for fail_first in [false, true] {
            let outer = tempfile::tempdir().unwrap();
            let owned = tempfile::tempdir_in(outer.path()).unwrap();
            let owned_path = owned.path().to_owned();
            let report = outer.path().join("report.jsonl");
            let plan = PairPlan::parse("pilot", "2").unwrap();
            let mut journal = Journal::create(&report, plan, [1; 32], [[2; 32], [3; 32]]).unwrap();
            let mut pairs = Vec::new();
            let summary = run(owned, &mut journal, |_, root, sample| {
                pairs.push(root.to_owned());
                let database =
                    Database::open(DatabaseConfig::new(root.join(sample.arm.name()))).unwrap();
                let mut receipt = super::super::tests::complete_control_receipt(sample, database);
                if fail_first && sample.pair == 0 && sample.arm == Arm::Disabled {
                    receipt.failure = Some(Failure::new(Stage::Build, "DEADLINE_EXCEEDED"));
                }
                Ok(receipt)
            })
            .unwrap();
            assert!(summary.complete);
            assert_eq!(summary.all_passed, !fail_first);
            assert_eq!(summary.failed_arms, u16::from(fail_first));
            assert_eq!(owned_path.exists(), fail_first);
            assert_eq!(pairs[0].exists(), fail_first);
            assert!(!pairs[2].exists());
            assert!(report.is_file());
        }
    }
}
