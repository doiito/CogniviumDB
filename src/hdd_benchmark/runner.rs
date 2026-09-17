//! Production orchestration for one physical-HDD operational scenario.

use std::path::PathBuf;

use cognivium_common::Digest;
use cognivium_testkit::benchmark::replication_hdd_operational::read_selection;

use super::cache::{
    COLD_CACHE_OPT_IN_TOKEN, CacheController, LinuxColdCacheController, LinuxSysfsBlockReadSampler,
    WarmVerifiedPreread,
};
use super::environment::OperationalEnvironmentEvidence;
use super::input::load_operational_packages;
use super::matrix::{PersistentScenarioExecutor, run_operational_matrix};
use super::report::{
    OperationalCacheMode, OperationalInterferenceMode, OperationalReportBuilder,
    OperationalReportPlan,
};
use super::workload_input::load_foreground_workload;
use crate::{Error, Result};

#[derive(Debug, Clone)]
pub struct OperationalRunConfig {
    pub selection: PathBuf,
    pub package_root: PathBuf,
    pub package_manifest: PathBuf,
    pub workspace: PathBuf,
    pub output: PathBuf,
    pub cache_mode: OperationalCacheMode,
    pub interference_mode: OperationalInterferenceMode,
    pub host_exclusive: bool,
    pub cold_opt_in_token: Option<String>,
    pub cold_lock_path: Option<PathBuf>,
    pub foreground_root: Option<PathBuf>,
    pub foreground_manifest: Option<PathBuf>,
}

impl OperationalRunConfig {
    fn validate(&self) -> Result<()> {
        for (name, path) in [
            ("selection", &self.selection),
            ("package root", &self.package_root),
            ("package manifest", &self.package_manifest),
            ("workspace", &self.workspace),
            ("output", &self.output),
        ] {
            if !path.is_absolute() || path.to_str().is_none() {
                return Err(invalid(&format!("{name} path must be absolute UTF-8")));
            }
        }
        if !self.host_exclusive {
            return Err(invalid(
                "physical HDD operational runs require host exclusivity",
            ));
        }
        if self.output.file_name().is_none() {
            return Err(invalid("operational report output has no filename"));
        }
        match self.cache_mode {
            OperationalCacheMode::Warm => {
                if self.cold_opt_in_token.is_some() || self.cold_lock_path.is_some() {
                    return Err(invalid("warm cache mode rejects cold-only options"));
                }
            }
            OperationalCacheMode::Cold => {
                if self.cold_opt_in_token.as_deref() != Some(COLD_CACHE_OPT_IN_TOKEN)
                    || self
                        .cold_lock_path
                        .as_ref()
                        .is_none_or(|path| !path.is_absolute() || path.to_str().is_none())
                {
                    return Err(invalid(
                        "cold cache mode requires the exact opt-in token and an absolute lock path",
                    ));
                }
            }
        }
        match self.interference_mode {
            OperationalInterferenceMode::IdleQd1 => {
                if self.foreground_root.is_some() || self.foreground_manifest.is_some() {
                    return Err(invalid("idle scenario rejects foreground input"));
                }
            }
            _ => {
                if self
                    .foreground_root
                    .as_ref()
                    .is_none_or(|path| !path.is_absolute() || path.to_str().is_none())
                    || self
                        .foreground_manifest
                        .as_ref()
                        .is_none_or(|path| !path.is_absolute() || path.to_str().is_none())
                {
                    return Err(invalid(
                        "non-idle scenario requires absolute foreground root and manifest paths",
                    ));
                }
            }
        }
        Ok(())
    }
}

pub fn run_operational_scenario(config: OperationalRunConfig) -> Result<Digest> {
    config.validate()?;
    let selection = read_selection(&config.selection)?;
    let environment = OperationalEnvironmentEvidence::capture(
        &config.workspace,
        config.host_exclusive,
        config.cache_mode.controller(),
    )?;
    environment.require_same_mount(&config.package_root)?;
    let output_parent = config
        .output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| invalid("operational report output has no parent directory"))?;
    environment.require_same_mount(output_parent)?;
    let loaded =
        load_operational_packages(&config.package_root, &config.package_manifest, &selection)?;
    let (cases, logical_package_matrix_digest) = loaded.into_parts();
    let foreground = load_foreground_workload(
        &environment,
        config.interference_mode,
        config.foreground_root.as_deref(),
        config.foreground_manifest.as_deref(),
    )?;
    let cache = build_cache_controller(&config, &environment)?;
    let plan = OperationalReportPlan::from_selection(
        &selection,
        environment.clone(),
        logical_package_matrix_digest,
        config.cache_mode,
        config.interference_mode,
    )?;
    let report = OperationalReportBuilder::new(plan)?;
    let mut executor = PersistentScenarioExecutor::new(
        &config.workspace,
        &environment,
        cache.as_ref(),
        foreground.as_ref(),
    )?;
    run_operational_matrix(report, cases, &mut executor)?.write_create_new(&config.output)
}

fn build_cache_controller(
    config: &OperationalRunConfig,
    environment: &OperationalEnvironmentEvidence,
) -> Result<Box<dyn CacheController>> {
    let sampler = Box::new(LinuxSysfsBlockReadSampler::new(&environment.leaf_names())?);
    match config.cache_mode {
        OperationalCacheMode::Warm => Ok(Box::new(WarmVerifiedPreread::new(sampler))),
        OperationalCacheMode::Cold => Ok(Box::new(LinuxColdCacheController::new(
            config
                .cold_opt_in_token
                .as_deref()
                .ok_or_else(|| invalid("cold cache opt-in token is missing"))?,
            config.host_exclusive,
            config
                .cold_lock_path
                .as_ref()
                .ok_or_else(|| invalid("cold cache lock path is missing"))?,
            sampler,
        )?)),
    }
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> OperationalRunConfig {
        OperationalRunConfig {
            selection: PathBuf::from("/data/selection.json"),
            package_root: PathBuf::from("/data/packages"),
            package_manifest: PathBuf::from("/data/packages/run.json"),
            workspace: PathBuf::from("/data/workspace"),
            output: PathBuf::from("/data/report.json"),
            cache_mode: OperationalCacheMode::Warm,
            interference_mode: OperationalInterferenceMode::IdleQd1,
            host_exclusive: true,
            cold_opt_in_token: None,
            cold_lock_path: None,
            foreground_root: None,
            foreground_manifest: None,
        }
    }

    #[test]
    fn validates_mode_specific_authority_and_inputs() {
        assert!(config().validate().is_ok());
        let mut cold = config();
        cold.cache_mode = OperationalCacheMode::Cold;
        assert!(cold.validate().is_err());
        cold.cold_opt_in_token = Some(COLD_CACHE_OPT_IN_TOKEN.into());
        cold.cold_lock_path = Some(PathBuf::from("/run/lock/cognivium-hdd.lock"));
        assert!(cold.validate().is_ok());

        let mut query = config();
        query.interference_mode = OperationalInterferenceMode::ForegroundQueryRead;
        assert!(query.validate().is_err());
        query.foreground_root = Some(PathBuf::from("/data/foreground"));
        query.foreground_manifest = Some(PathBuf::from("/data/foreground/query.json"));
        assert!(query.validate().is_ok());
    }
}
