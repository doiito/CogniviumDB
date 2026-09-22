//! Deterministic, paired execution of one complete operational scenario matrix.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use cognivium_replication_api::ReplicationBatch;
use cognivium_replication_local::hdd_benchmark::HddArm;

use super::cache::CacheController;
use super::environment::OperationalEnvironmentEvidence;
use super::foreground::ForegroundWorkload;
use super::report::{
    OperationalConfiguration, OperationalDataset, OperationalReportBuilder, OperationalVariant,
};
use super::scenario::{PersistentPackageSource, ScenarioSampleReceipt, run_scenario_sample};
use crate::{Error, Result};

#[derive(Debug, Clone)]
pub struct OperationalPackageCase {
    variant: OperationalVariant,
    dataset: OperationalDataset,
    configuration: OperationalConfiguration,
    source_root: PathBuf,
    payload_path: PathBuf,
    batch: ReplicationBatch,
}

impl OperationalPackageCase {
    pub fn open(
        variant: OperationalVariant,
        dataset: OperationalDataset,
        configuration: OperationalConfiguration,
        source_root: impl AsRef<Path>,
        payload_path: impl AsRef<Path>,
        batch: ReplicationBatch,
    ) -> Result<Self> {
        let source_root = canonical_directory(source_root.as_ref(), "package source root")?;
        let payload_path = canonical_file(payload_path.as_ref(), "package payload")?;
        PersistentPackageSource::open(&source_root, &payload_path, &batch)?;
        Ok(Self {
            variant,
            dataset,
            configuration,
            source_root,
            payload_path,
            batch,
        })
    }

    pub const fn variant(&self) -> OperationalVariant {
        self.variant
    }

    pub const fn dataset(&self) -> OperationalDataset {
        self.dataset
    }

    pub const fn encoded_payload_bytes(&self) -> u64 {
        self.batch.payload_bytes
    }

    pub(crate) fn source_root(&self) -> &Path {
        &self.source_root
    }
}

pub trait OperationalSampleExecutor: std::fmt::Debug {
    fn execute(
        &mut self,
        case: &OperationalPackageCase,
        arm: HddArm,
    ) -> Result<ScenarioSampleReceipt>;
}

#[derive(Debug)]
pub struct PersistentScenarioExecutor<'a> {
    workspace: PathBuf,
    cache: &'a dyn CacheController,
    foreground: &'a dyn ForegroundWorkload,
}

impl<'a> PersistentScenarioExecutor<'a> {
    pub fn new(
        workspace: impl AsRef<Path>,
        environment: &OperationalEnvironmentEvidence,
        cache: &'a dyn CacheController,
        foreground: &'a dyn ForegroundWorkload,
    ) -> Result<Self> {
        let workspace = canonical_directory(workspace.as_ref(), "operational matrix workspace")?;
        if workspace.starts_with("/tmp") || workspace.starts_with("/dev/shm") {
            return Err(invalid(
                "operational matrix workspace must be a persistent regular directory",
            ));
        }
        environment.require_same_mount(&workspace)?;
        Ok(Self {
            workspace,
            cache,
            foreground,
        })
    }
}

impl OperationalSampleExecutor for PersistentScenarioExecutor<'_> {
    fn execute(
        &mut self,
        case: &OperationalPackageCase,
        arm: HddArm,
    ) -> Result<ScenarioSampleReceipt> {
        let mut source =
            PersistentPackageSource::open(&case.source_root, &case.payload_path, &case.batch)?;
        run_scenario_sample(
            &self.workspace,
            &case.batch,
            arm,
            &mut source,
            self.cache,
            self.foreground,
        )
    }
}

pub fn run_operational_matrix(
    mut report: OperationalReportBuilder,
    cases: Vec<OperationalPackageCase>,
    executor: &mut dyn OperationalSampleExecutor,
) -> Result<OperationalReportBuilder> {
    let cases = validate_cases(&report, cases)?;
    for ordinal in 0..report.samples_per_case() {
        for (variant, dataset, arm) in schedule_round(ordinal) {
            let case = cases
                .get(&(variant, dataset))
                .ok_or_else(|| invalid("operational package matrix has a gap"))?;
            let receipt = executor.execute(case, arm)?;
            report.push_sample(variant, dataset, arm, case.encoded_payload_bytes(), receipt)?;
        }
    }
    Ok(report)
}

fn validate_cases(
    report: &OperationalReportBuilder,
    cases: Vec<OperationalPackageCase>,
) -> Result<BTreeMap<(OperationalVariant, OperationalDataset), OperationalPackageCase>> {
    let mut validated = BTreeMap::new();
    for case in cases {
        report.require_configuration(case.variant, &case.configuration)?;
        report.require_same_mount(case.source_root())?;
        let key = (case.variant, case.dataset);
        if validated.insert(key, case).is_some() {
            return Err(invalid("operational package matrix contains a duplicate"));
        }
    }
    if validated.len() != OperationalVariant::ALL.len() * OperationalDataset::ALL.len() {
        return Err(invalid("operational package matrix is incomplete"));
    }
    Ok(validated)
}

fn schedule_round(ordinal: usize) -> Vec<(OperationalVariant, OperationalDataset, HddArm)> {
    let mut schedule = Vec::with_capacity(
        OperationalVariant::ALL.len() * OperationalDataset::ALL.len() * HddArm::ALL.len(),
    );
    for arm_offset in 0..HddArm::ALL.len() {
        let arm_index = rotated_index(ordinal, arm_offset, HddArm::ALL.len());
        let arm = HddArm::ALL[arm_index];
        for dataset_offset in 0..OperationalDataset::ALL.len() {
            let dataset_index = rotated_index(
                ordinal / HddArm::ALL.len(),
                dataset_offset,
                OperationalDataset::ALL.len(),
            );
            let dataset = OperationalDataset::ALL[dataset_index];
            let variants = if ordinal.is_multiple_of(2) {
                OperationalVariant::ALL
            } else {
                [OperationalVariant::Candidate, OperationalVariant::Current]
            };
            for variant in variants {
                schedule.push((variant, dataset, arm));
            }
        }
    }
    schedule
}

fn rotated_index(round: usize, offset: usize, length: usize) -> usize {
    let start = round % length;
    if round.is_multiple_of(2) {
        (start + offset) % length
    } else {
        (start + length - (offset % length)) % length
    }
}

fn canonical_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        return Err(invalid(&format!("{name} is not a regular directory")));
    }
    Ok(fs::canonicalize(path)?)
}

fn canonical_file(path: &Path, name: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return Err(invalid(&format!("{name} is not a regular file")));
    }
    Ok(fs::canonicalize(path)?)
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn schedule_is_complete_paired_and_rotates_first_arm() {
        let mut first_arms = BTreeSet::new();
        for ordinal in 0..HddArm::ALL.len() {
            let schedule = schedule_round(ordinal);
            assert_eq!(schedule.len(), 36);
            assert_eq!(schedule.iter().copied().collect::<BTreeSet<_>>().len(), 36);
            first_arms.insert(schedule[0].2);
            for pair in schedule.as_chunks::<2>().0 {
                assert_eq!(pair[0].1, pair[1].1);
                assert_eq!(pair[0].2, pair[1].2);
                assert_ne!(pair[0].0, pair[1].0);
            }
            if ordinal.is_multiple_of(2) {
                assert_eq!(schedule[0].0, OperationalVariant::Current);
            } else {
                assert_eq!(schedule[0].0, OperationalVariant::Candidate);
            }
        }
        assert_eq!(first_arms.len(), HddArm::ALL.len());
    }
}
