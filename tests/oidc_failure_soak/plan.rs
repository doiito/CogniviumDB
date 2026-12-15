use std::env;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

const CERTIFICATION_SECONDS: u64 = 24 * 60 * 60;
const MINIMUM_SMOKE_SECONDS: u64 = 120;
const MAXIMUM_SECONDS: u64 = 31 * 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SoakPlan {
    pub format: String,
    pub certify: bool,
    pub duration_seconds: u64,
    pub sample_interval_millis: u64,
    pub maximum_sample_gap_millis: u64,
    pub maximum_response_latency_millis: u64,
    pub maximum_rss_bytes: u64,
    pub maximum_rss_growth_bytes: u64,
    pub maximum_rss_final_growth_bytes: u64,
    pub maximum_rss_slope_bytes_per_hour: u64,
    pub maximum_fd_growth: u64,
    pub maximum_fd_final_growth: u64,
    pub maximum_thread_growth: u64,
    pub maximum_thread_final_growth: u64,
    pub maximum_cpu_basis_points: u64,
    pub segment_samples: usize,
}

impl SoakPlan {
    pub fn new(
        certify: bool,
        duration_seconds: u64,
        sample_interval_millis: u64,
    ) -> Result<Self, String> {
        if !(MINIMUM_SMOKE_SECONDS..=MAXIMUM_SECONDS).contains(&duration_seconds) {
            return Err(format!(
                "duration must be in {MINIMUM_SMOKE_SECONDS}..={MAXIMUM_SECONDS} seconds"
            ));
        }
        if certify && duration_seconds < CERTIFICATION_SECONDS {
            return Err(format!(
                "certification requires at least {CERTIFICATION_SECONDS} seconds"
            ));
        }
        if !(250..=5_000).contains(&sample_interval_millis) {
            return Err("sample interval must be in 250..=5000 milliseconds".to_owned());
        }
        let maximum_sample_gap_millis = sample_interval_millis
            .checked_mul(4)
            .ok_or_else(|| "sample gap overflow".to_owned())?
            .clamp(5_000, 15_000);
        Ok(Self {
            format: "cognivium.oidc-wall-clock-soak-plan.v1".to_owned(),
            certify,
            duration_seconds,
            sample_interval_millis,
            maximum_sample_gap_millis,
            maximum_response_latency_millis: 3_000,
            maximum_rss_bytes: 2 * 1024 * 1024 * 1024,
            maximum_rss_growth_bytes: 128 * 1024 * 1024,
            maximum_rss_final_growth_bytes: 32 * 1024 * 1024,
            maximum_rss_slope_bytes_per_hour: 8 * 1024 * 1024,
            maximum_fd_growth: 32,
            maximum_fd_final_growth: 4,
            maximum_thread_growth: 8,
            maximum_thread_final_growth: 2,
            maximum_cpu_basis_points: 1_000,
            segment_samples: 60,
        })
    }
}

#[derive(Debug)]
pub struct RuntimePlan {
    pub plan: SoakPlan,
    pub root: PathBuf,
    pub report: PathBuf,
    pub source_revision: String,
    pub source_tree: String,
    pub source_dirty: bool,
}

impl RuntimePlan {
    pub fn from_environment() -> Result<Self, String> {
        let certify = exact_bool("COGNIVIUM_OIDC_SOAK_CERTIFY")?;
        let duration_seconds = unsigned("COGNIVIUM_OIDC_SOAK_DURATION_SECONDS")?;
        let sample_interval_millis =
            optional_unsigned("COGNIVIUM_OIDC_SOAK_SAMPLE_INTERVAL_MILLIS", 1_000)?;
        let plan = SoakPlan::new(certify, duration_seconds, sample_interval_millis)?;
        let root = absolute_path("COGNIVIUM_OIDC_SOAK_ROOT")?;
        let report = absolute_path("COGNIVIUM_OIDC_SOAK_REPORT")?;
        let source_revision = bounded_identity("COGNIVIUM_OIDC_SOAK_SOURCE_REVISION", 40)?;
        let source_tree = bounded_identity("COGNIVIUM_OIDC_SOAK_SOURCE_TREE", 40)?;
        let source_dirty = exact_bool("COGNIVIUM_OIDC_SOAK_SOURCE_DIRTY")?;
        if plan.certify && source_dirty {
            return Err("certification requires a clean source tree".to_owned());
        }
        if plan.certify {
            verify_certification_source(&source_revision, &source_tree)?;
            verify_certification_toolchain()?;
        }
        Ok(Self {
            plan,
            root,
            report,
            source_revision,
            source_tree,
            source_dirty,
        })
    }
}

fn verify_certification_source(revision: &str, tree: &str) -> Result<(), String> {
    if command_output("git", &["rev-parse", "--verify", "HEAD"])? != revision {
        return Err("certification source revision differs from the running checkout".to_owned());
    }
    if command_output("git", &["rev-parse", "--verify", "HEAD^{tree}"])? != tree {
        return Err("certification source tree differs from the running checkout".to_owned());
    }
    if !command_output(
        "git",
        &["status", "--porcelain=v1", "--untracked-files=all"],
    )?
    .is_empty()
    {
        return Err("certification source checkout is dirty".to_owned());
    }
    Ok(())
}

fn verify_certification_toolchain() -> Result<(), String> {
    let rustc = command_output("rustc", &["--version"])?;
    if !rustc.starts_with("rustc 1.98.1 ") {
        return Err(format!("certification requires Rust 1.98.1, got {rustc}"));
    }
    let cc = env::var("CC").map_err(|_| "certification requires explicit CC".to_owned())?;
    let cc_path = PathBuf::from(&cc);
    if !cc_path.is_absolute() || !cc_path.is_file() {
        return Err("certification CC must be an absolute compiler path".to_owned());
    }
    let version = command_output(&cc, &["-dumpfullversion"])?;
    if version != "14.2.0" {
        return Err(format!("certification requires GCC 14.2.0, got {version}"));
    }
    let machine = command_output(&cc, &["-dumpmachine"])?;
    if !machine_matches_arch(std::env::consts::ARCH, &machine) {
        return Err(format!(
            "certification GCC target {machine} does not match native architecture {}",
            std::env::consts::ARCH
        ));
    }
    Ok(())
}

fn machine_matches_arch(architecture: &str, machine: &str) -> bool {
    matches!(
        (architecture, machine),
        ("x86_64", value) if value.starts_with("x86_64-")
    ) || matches!(
        (architecture, machine),
        ("aarch64", value) if value.starts_with("aarch64-")
    )
}

fn command_output(program: &str, arguments: &[&str]) -> Result<String, String> {
    let output = std::process::Command::new(program)
        .args(arguments)
        .output()
        .map_err(|error| format!("run {program}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{program} failed during certification admission"));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_owned())
        .map_err(|_| format!("{program} output is not UTF-8"))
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

fn unsigned(name: &str) -> Result<u64, String> {
    env::var(name)
        .map_err(|_| format!("{name} is required"))?
        .parse::<u64>()
        .map_err(|_| format!("{name} must be an unsigned integer"))
}

fn optional_unsigned(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .map_err(|_| format!("{name} must be an unsigned integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(format!("{name} is invalid: {error}")),
    }
}

fn absolute_path(name: &str) -> Result<PathBuf, String> {
    let value = PathBuf::from(env::var_os(name).ok_or_else(|| format!("{name} is required"))?);
    if !value.is_absolute() {
        return Err(format!("{name} must be absolute"));
    }
    Ok(value)
}

fn bounded_identity(name: &str, exact_length: usize) -> Result<String, String> {
    let value = env::var(name).map_err(|_| format!("{name} is required"))?;
    if value.len() != exact_length || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!(
            "{name} must be {exact_length} hexadecimal characters"
        ));
    }
    Ok(value.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certification_cannot_be_shortened_or_smoke_upgraded() {
        assert!(SoakPlan::new(true, CERTIFICATION_SECONDS - 1, 1_000).is_err());
        let certified = SoakPlan::new(true, CERTIFICATION_SECONDS, 1_000).unwrap();
        assert!(certified.certify);
        let smoke = SoakPlan::new(false, MINIMUM_SMOKE_SECONDS, 250).unwrap();
        assert!(!smoke.certify);
    }

    #[test]
    fn timing_bounds_are_closed() {
        assert!(SoakPlan::new(false, MINIMUM_SMOKE_SECONDS - 1, 1_000).is_err());
        assert!(SoakPlan::new(false, MINIMUM_SMOKE_SECONDS, 249).is_err());
        assert!(SoakPlan::new(false, MINIMUM_SMOKE_SECONDS, 5_001).is_err());
        assert_eq!(
            SoakPlan::new(false, MINIMUM_SMOKE_SECONDS, 1_000)
                .unwrap()
                .maximum_sample_gap_millis,
            5_000
        );
    }

    #[test]
    fn native_compiler_machine_matching_is_closed() {
        assert!(machine_matches_arch("x86_64", "x86_64-linux-gnu"));
        assert!(machine_matches_arch("aarch64", "aarch64-linux-musl"));
        assert!(!machine_matches_arch("x86_64", "aarch64-linux-musl"));
        assert!(!machine_matches_arch("riscv64", "riscv64-linux-gnu"));
    }
}
