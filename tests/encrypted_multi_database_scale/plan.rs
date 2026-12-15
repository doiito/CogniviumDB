use std::{env, path::PathBuf, process::Command};

use serde::Serialize;

pub const CERTIFICATION_DATABASE_COUNTS: [usize; 3] = [2, 8, 32];
pub const CERTIFICATION_CASES_PER_COUNT: usize = 30;
pub const CERTIFICATION_MUTATIONS_PER_DATABASE: usize = 16;
pub const CERTIFICATION_READS_PER_DATABASE: usize = 64;
pub const SMOKE_DATABASES: usize = 2;
pub const SMOKE_CASES: usize = 1;
pub const SMOKE_MUTATIONS_PER_DATABASE: usize = 4;
pub const SMOKE_READS_PER_DATABASE: usize = 8;
pub const PER_DATABASE_RETAINED_MEMORY_BYTES: u64 = 4 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScaleCasePlan {
    pub databases: usize,
    pub cases: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLimits {
    pub base_high_water_bytes: u64,
    pub per_database_high_water_bytes: u64,
    pub base_file_descriptors: u64,
    pub per_database_file_descriptors: u64,
    pub maximum_threads: u64,
}

impl ResourceLimits {
    pub fn maximum_high_water_bytes(&self, databases: usize) -> Result<u64, String> {
        let databases = u64::try_from(databases).map_err(|_| "database count overflows")?;
        self.per_database_high_water_bytes
            .checked_mul(databases)
            .and_then(|value| value.checked_add(self.base_high_water_bytes))
            .ok_or_else(|| "high-water resource limit overflows".to_owned())
    }

    pub fn maximum_file_descriptors(&self, databases: usize) -> Result<u64, String> {
        let databases = u64::try_from(databases).map_err(|_| "database count overflows")?;
        self.per_database_file_descriptors
            .checked_mul(databases)
            .and_then(|value| value.checked_add(self.base_file_descriptors))
            .ok_or_else(|| "file-descriptor resource limit overflows".to_owned())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScalePlan {
    pub version: u32,
    pub certify: bool,
    pub smoke_only: bool,
    pub cases: Vec<ScaleCasePlan>,
    pub mutations_per_database: usize,
    pub reads_per_database: usize,
    pub maximum_concurrency: usize,
    pub startup_deadline_seconds: u64,
    pub request_deadline_seconds: u64,
    pub shutdown_deadline_seconds: u64,
    pub request_p99_limit_millis: u64,
    pub sample_interval_millis: u64,
    pub total_deadline_seconds: u64,
    pub per_database_retained_memory_bytes: u64,
    pub resources: ResourceLimits,
}

impl ScalePlan {
    pub fn new(certify: bool) -> Self {
        let (cases, mutations, reads, total_deadline_seconds) = if certify {
            (
                CERTIFICATION_DATABASE_COUNTS
                    .into_iter()
                    .map(|databases| ScaleCasePlan {
                        databases,
                        cases: CERTIFICATION_CASES_PER_COUNT,
                    })
                    .collect(),
                CERTIFICATION_MUTATIONS_PER_DATABASE,
                CERTIFICATION_READS_PER_DATABASE,
                12 * 60 * 60,
            )
        } else {
            (
                vec![ScaleCasePlan {
                    databases: SMOKE_DATABASES,
                    cases: SMOKE_CASES,
                }],
                SMOKE_MUTATIONS_PER_DATABASE,
                SMOKE_READS_PER_DATABASE,
                15 * 60,
            )
        };
        Self {
            version: 1,
            certify,
            smoke_only: !certify,
            cases,
            mutations_per_database: mutations,
            reads_per_database: reads,
            maximum_concurrency: 32,
            startup_deadline_seconds: 60,
            request_deadline_seconds: 10,
            shutdown_deadline_seconds: 30,
            request_p99_limit_millis: 5_000,
            sample_interval_millis: 10,
            total_deadline_seconds,
            per_database_retained_memory_bytes: PER_DATABASE_RETAINED_MEMORY_BYTES,
            resources: ResourceLimits {
                base_high_water_bytes: 512 * 1024 * 1024,
                per_database_high_water_bytes: 64 * 1024 * 1024,
                base_file_descriptors: 128,
                per_database_file_descriptors: 32,
                maximum_threads: 128,
            },
        }
    }

    pub fn aggregate_retained_memory_bytes(&self, databases: usize) -> Result<u64, String> {
        self.per_database_retained_memory_bytes
            .checked_mul(u64::try_from(databases).map_err(|_| "database count overflows")?)
            .ok_or_else(|| "aggregate retained-memory limit overflows".to_owned())
    }
}

#[derive(Debug)]
pub struct RuntimePlan {
    pub plan: ScalePlan,
    pub root: PathBuf,
    pub report: PathBuf,
    pub daemon_binary: PathBuf,
    pub source_revision: String,
    pub source_tree: String,
    pub source_dirty: bool,
}

impl RuntimePlan {
    pub fn from_environment() -> Result<Self, String> {
        let certify = exact_bool("COGNIVIUM_MULTI_SCALE_CERTIFY")?;
        let plan = ScalePlan::new(certify);
        let root = absolute_path("COGNIVIUM_MULTI_SCALE_ROOT")?;
        let report = absolute_path("COGNIVIUM_MULTI_SCALE_REPORT")?;
        let daemon_binary = absolute_path("COGNIVIUMD_BIN")?;
        if !daemon_binary.is_file() {
            return Err("COGNIVIUMD_BIN must be a regular file".into());
        }
        let source_revision = bounded_hex("COGNIVIUM_MULTI_SCALE_SOURCE_REVISION", 40)?;
        let source_tree = bounded_hex("COGNIVIUM_MULTI_SCALE_SOURCE_TREE", 40)?;
        let source_dirty = exact_bool("COGNIVIUM_MULTI_SCALE_SOURCE_DIRTY")?;
        if !matches!(std::env::consts::ARCH, "x86_64" | "aarch64") {
            return Err("multi-database scale gate requires native x86-64 or ARM64 Linux".into());
        }
        if certify {
            if source_dirty {
                return Err("multi-database scale certification requires a clean checkout".into());
            }
            verify_source(&source_revision, &source_tree)?;
            verify_toolchain()?;
        }
        Ok(Self {
            plan,
            root,
            report,
            daemon_binary,
            source_revision,
            source_tree,
            source_dirty,
        })
    }
}

fn exact_bool(name: &str) -> Result<bool, String> {
    match env::var(name)
        .map_err(|_| format!("{name} is required"))?
        .as_str()
    {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(format!("{name} must be exactly 0 or 1")),
    }
}

fn absolute_path(name: &str) -> Result<PathBuf, String> {
    let value = env::var_os(name).ok_or_else(|| format!("{name} is required"))?;
    let path = PathBuf::from(value);
    if !path.is_absolute() {
        return Err(format!("{name} must be absolute"));
    }
    Ok(path)
}

fn bounded_hex(name: &str, width: usize) -> Result<String, String> {
    let value = env::var(name).map_err(|_| format!("{name} is required"))?;
    if value.len() != width || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("{name} must be exactly {width} hexadecimal bytes"));
    }
    Ok(value.to_ascii_lowercase())
}

fn verify_source(revision: &str, tree: &str) -> Result<(), String> {
    if command("git", &["rev-parse", "--verify", "HEAD"])? != revision
        || command("git", &["rev-parse", "--verify", "HEAD^{tree}"])? != tree
    {
        return Err("multi-database source binding differs from checkout".into());
    }
    if !command(
        "git",
        &["status", "--porcelain=v1", "--untracked-files=all"],
    )?
    .is_empty()
    {
        return Err("multi-database certification checkout became dirty".into());
    }
    Ok(())
}

fn verify_toolchain() -> Result<(), String> {
    let rust = command("rustc", &["--version"])?;
    if !rust.starts_with("rustc 1.98.1 ") {
        return Err("multi-database certification requires rustc 1.98.1".into());
    }
    let compiler = env::var("CC")
        .map_err(|_| "multi-database certification requires explicit CC".to_owned())?;
    let compiler_path = PathBuf::from(&compiler);
    if !compiler_path.is_absolute() || !compiler_path.is_file() {
        return Err("multi-database certification CC must be an absolute regular file".into());
    }
    let gcc = command(&compiler, &["-dumpfullversion"])?;
    if gcc != "14.2.0" {
        return Err("multi-database certification requires GCC 14.2.0".into());
    }
    Ok(())
}

fn command(program: &str, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .map_err(|error| format!("run {program}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{program} failed during plan validation"));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_owned())
        .map_err(|_| format!("{program} output is not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certification_shape_is_frozen_and_smoke_cannot_certify() {
        let certification = ScalePlan::new(true);
        assert_eq!(
            certification.cases,
            vec![
                ScaleCasePlan {
                    databases: 2,
                    cases: 30
                },
                ScaleCasePlan {
                    databases: 8,
                    cases: 30
                },
                ScaleCasePlan {
                    databases: 32,
                    cases: 30
                }
            ]
        );
        assert_eq!(certification.mutations_per_database, 16);
        assert_eq!(certification.reads_per_database, 64);
        assert!(!certification.smoke_only);

        let smoke = ScalePlan::new(false);
        assert_eq!(smoke.cases.len(), 1);
        assert_eq!(smoke.cases[0].databases, 2);
        assert_eq!(smoke.cases[0].cases, 1);
        assert!(smoke.smoke_only);
        assert!(!smoke.certify);
    }

    #[test]
    fn aggregate_and_resource_limits_use_checked_arithmetic() {
        let plan = ScalePlan::new(true);
        assert_eq!(
            plan.aggregate_retained_memory_bytes(32).unwrap(),
            128_u64 << 30
        );
        assert_eq!(
            plan.resources.maximum_high_water_bytes(32).unwrap(),
            2_684_354_560
        );
        assert_eq!(plan.resources.maximum_file_descriptors(32).unwrap(), 1_152);
        assert!(
            ResourceLimits {
                base_high_water_bytes: u64::MAX,
                per_database_high_water_bytes: 1,
                ..plan.resources
            }
            .maximum_high_water_bytes(1)
            .is_err()
        );
    }
}
