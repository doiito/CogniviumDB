use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use super::evidence_io::{Result, hex};
use crate::paired_samples::PairPlan;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Roots {
    pub assets: PathBuf,
    pub data: PathBuf,
    pub backup: PathBuf,
    pub reports: PathBuf,
    pub target: PathBuf,
    pub temporary: PathBuf,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Launch {
    pub schema_version: u16,
    pub mode: String,
    pub pairs: u16,
    pub source_root: PathBuf,
    pub run_root: PathBuf,
    pub roots: Roots,
    pub source_revision: String,
    pub source_dirty: bool,
    pub source_status_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SelectedArtifact {
    pub package_id: String,
    pub manifest_path: PathBuf,
    pub executable: PathBuf,
    pub opt_level: String,
    pub debug_assertions: bool,
    pub overflow_checks: bool,
    pub test: bool,
    pub features: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BuildArtifact {
    pub schema_version: u16,
    pub requested_profile: String,
    pub selected: SelectedArtifact,
    pub executable_sha256: String,
    pub source_revision: String,
    pub source_dirty: bool,
    pub source_status_sha256: String,
}

pub(super) struct Compiled<'a> {
    pub revision: &'a str,
    pub dirty: &'a str,
    pub opt_level: &'a str,
    pub debug_assertions: bool,
    pub executable_sha256: &'a str,
}

pub(super) fn validate(
    launch: &Launch,
    build: &BuildArtifact,
    actual: Compiled<'_>,
) -> Result<PairPlan> {
    let plan =
        PairPlan::parse(&launch.mode, &launch.pairs.to_string()).map_err(|_| "SPARSE_PAIR_PLAN")?;
    if launch.schema_version != 1
        || build.schema_version != 1
        || build.requested_profile != "production"
        || !(hex(&launch.source_revision, 40) || hex(&launch.source_revision, 64))
        || !hex(&launch.source_status_sha256, 64)
        || !hex(&build.executable_sha256, 64)
        || launch.source_revision != build.source_revision
        || launch.source_revision != actual.revision
        || launch.source_dirty != build.source_dirty
        || actual.dirty != if launch.source_dirty { "true" } else { "false" }
        || launch.source_status_sha256 != build.source_status_sha256
        || build.executable_sha256 != actual.executable_sha256
        || build.selected.opt_level != "3"
        || actual.opt_level != "3"
        || build.selected.debug_assertions
        || actual.debug_assertions
        || !build.selected.overflow_checks
        || !build.selected.test
        || build.selected.manifest_path != launch.source_root.join("Cargo.toml")
        || build.selected.features.len() > 128
        || !build
            .selected
            .features
            .iter()
            .any(|feature| feature == "hdd-benchmark")
    {
        return Err("SPARSE_PAIR_BUILD_IDENTITY");
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn runtime_profile_labels_cannot_override_actual_build_source_or_binary() {
        let launch: Launch = serde_json::from_value(serde_json::json!({
            "schema_version":1,"mode":"formal","pairs":30,"source_root":"/source","run_root":"/reports/run",
            "roots":{"assets":"/assets","data":"/data","backup":"/backup","reports":"/reports","target":"/target","temporary":"/tmp"},
            "source_revision":"a".repeat(40),"source_dirty":true,"source_status_sha256":"b".repeat(64)
        })).unwrap();
        let build: BuildArtifact = serde_json::from_value(serde_json::json!({
            "schema_version":1,"requested_profile":"production","source_revision":"a".repeat(40),
            "source_dirty":true,"source_status_sha256":"b".repeat(64),"executable_sha256":"c".repeat(64),
            "selected":{"package_id":"fixture","manifest_path":"/source/Cargo.toml","executable":"/target/test",
                "opt_level":"3","debug_assertions":false,"overflow_checks":true,"test":true,"features":["hdd-benchmark"]}
        })).unwrap();
        let make = || Compiled {
            revision: &launch.source_revision,
            dirty: "true",
            opt_level: "3",
            debug_assertions: false,
            executable_sha256: &build.executable_sha256,
        };
        assert!(validate(&launch, &build, make()).is_ok());
        for change in 0..5 {
            let mut actual = make();
            match change {
                0 => actual.opt_level = "0",
                1 => actual.dirty = "false",
                2 => actual.revision = "unknown",
                3 => actual.debug_assertions = true,
                _ => actual.executable_sha256 = "unknown",
            }
            assert!(validate(&launch, &build, actual).is_err());
        }
        let mut changed = build;
        changed.selected.test = false;
        assert!(
            validate(
                &launch,
                &changed,
                Compiled {
                    revision: &launch.source_revision,
                    dirty: "true",
                    opt_level: "3",
                    debug_assertions: false,
                    executable_sha256: &changed.executable_sha256
                }
            )
            .is_err()
        );
    }
}
