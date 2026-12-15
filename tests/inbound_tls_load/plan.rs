use std::{env, path::PathBuf, process::Command, time::Duration};

use serde::Serialize;

pub const CERTIFICATION_ACCEPTED_PER_STAGE: u64 = 10_000;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadPlan {
    pub certify: bool,
    pub accepted_per_stage: u64,
    pub maximum_attempts_per_stage: u64,
    pub maximum_connections: usize,
    pub maximum_connections_per_ip: usize,
    pub maximum_handshakes: usize,
    pub accepted_queue: usize,
    pub handshake_timeout_millis: u64,
    pub actor_concurrency: usize,
    pub stage_deadline_seconds: u64,
    pub total_deadline_seconds: u64,
    pub sample_interval_millis: u64,
}

impl LoadPlan {
    pub fn new(certify: bool, accepted_per_stage: u64) -> Result<Self, String> {
        if !(32..=CERTIFICATION_ACCEPTED_PER_STAGE).contains(&accepted_per_stage) {
            return Err(format!(
                "accepted connections per stage must be in 32..={CERTIFICATION_ACCEPTED_PER_STAGE}"
            ));
        }
        if certify && accepted_per_stage != CERTIFICATION_ACCEPTED_PER_STAGE {
            return Err(
                "certification requires exactly 10,000 accepted connections per stage".into(),
            );
        }
        Ok(Self {
            certify,
            accepted_per_stage,
            maximum_attempts_per_stage: accepted_per_stage
                .checked_mul(4)
                .ok_or_else(|| "attempt boundary overflows".to_owned())?,
            maximum_connections: 64,
            maximum_connections_per_ip: 32,
            maximum_handshakes: 16,
            accepted_queue: 16,
            handshake_timeout_millis: 100,
            actor_concurrency: 16,
            stage_deadline_seconds: 300,
            total_deadline_seconds: 20 * 60,
            sample_interval_millis: 10,
        })
    }
}

#[derive(Debug)]
pub struct RuntimePlan {
    pub plan: LoadPlan,
    pub root: PathBuf,
    pub report: PathBuf,
    pub daemon_binary: PathBuf,
    pub source_revision: String,
    pub source_tree: String,
    pub source_dirty: bool,
}

impl RuntimePlan {
    pub fn from_environment() -> Result<Self, String> {
        let certify = exact_bool("COGNIVIUM_TLS_LOAD_CERTIFY")?;
        let accepted = optional_unsigned(
            "COGNIVIUM_TLS_LOAD_ACCEPTED_PER_STAGE",
            CERTIFICATION_ACCEPTED_PER_STAGE,
        )?;
        let plan = LoadPlan::new(certify, accepted)?;
        let root = absolute_path("COGNIVIUM_TLS_LOAD_ROOT")?;
        let report = absolute_path("COGNIVIUM_TLS_LOAD_REPORT")?;
        let daemon_binary = absolute_path("COGNIVIUMD_BIN")?;
        if !daemon_binary.is_file() {
            return Err("COGNIVIUMD_BIN must be a regular file".into());
        }
        let source_revision = bounded_hex("COGNIVIUM_TLS_LOAD_SOURCE_REVISION", 40)?;
        let source_tree = bounded_hex("COGNIVIUM_TLS_LOAD_SOURCE_TREE", 40)?;
        let source_dirty = exact_bool("COGNIVIUM_TLS_LOAD_SOURCE_DIRTY")?;
        if !matches!(std::env::consts::ARCH, "x86_64" | "aarch64") {
            return Err("TLS load gate requires native x86-64 or ARM64 Linux".into());
        }
        if certify {
            if source_dirty {
                return Err("certification requires a clean source checkout".into());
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

pub fn stage_deadline(plan: &LoadPlan) -> Duration {
    Duration::from_secs(plan.stage_deadline_seconds)
}

fn verify_source(revision: &str, tree: &str) -> Result<(), String> {
    if command("git", &["rev-parse", "--verify", "HEAD"])? != revision
        || command("git", &["rev-parse", "--verify", "HEAD^{tree}"])? != tree
    {
        return Err("certification source binding differs from the checkout".into());
    }
    if !command(
        "git",
        &["status", "--porcelain=v1", "--untracked-files=all"],
    )?
    .is_empty()
    {
        return Err("certification source checkout is dirty".into());
    }
    Ok(())
}

fn verify_toolchain() -> Result<(), String> {
    let rustc = command("rustc", &["--version"])?;
    if !rustc.starts_with("rustc 1.98.1 ") {
        return Err(format!("certification requires Rust 1.98.1, got {rustc}"));
    }
    let compiler = env::var("CC").map_err(|_| "certification requires explicit CC".to_owned())?;
    let compiler_path = PathBuf::from(&compiler);
    if !compiler_path.is_absolute() || !compiler_path.is_file() {
        return Err("certification CC must name an absolute regular file".into());
    }
    if command(&compiler, &["-dumpfullversion"])? != "14.2.0" {
        return Err("certification requires GCC 14.2.0".into());
    }
    Ok(())
}

fn command(program: &str, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .map_err(|error| format!("run {program}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{program} failed during gate admission"));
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

fn optional_unsigned(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("{name} must be an unsigned integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(format!("{name} is invalid: {error}")),
    }
}

fn absolute_path(name: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(env::var_os(name).ok_or_else(|| format!("{name} is required"))?);
    if !path.is_absolute() {
        return Err(format!("{name} must be absolute"));
    }
    Ok(path)
}

fn bounded_hex(name: &str, length: usize) -> Result<String, String> {
    let value = env::var(name).map_err(|_| format!("{name} is required"))?;
    if value.len() != length || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!(
            "{name} must contain {length} hexadecimal characters"
        ));
    }
    Ok(value.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certification_shape_cannot_be_reduced() {
        assert!(LoadPlan::new(true, 9_999).is_err());
        assert_eq!(
            LoadPlan::new(true, CERTIFICATION_ACCEPTED_PER_STAGE)
                .unwrap()
                .maximum_attempts_per_stage,
            40_000
        );
        assert!(LoadPlan::new(false, 32).is_ok());
        assert!(LoadPlan::new(false, 31).is_err());
    }
}
