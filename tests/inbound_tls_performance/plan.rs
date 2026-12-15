use std::{env, path::PathBuf};

use cognivium_testkit::benchmark::command;
use serde::Serialize;

pub const FORMAL_PAIRS: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scenario {
    HandshakeOneRequest,
    ReusedAuthorizedRequest,
    ReuseVsReconnect,
}

impl Scenario {
    pub const ALL: [Self; 3] = [
        Self::HandshakeOneRequest,
        Self::ReusedAuthorizedRequest,
        Self::ReuseVsReconnect,
    ];

    pub const fn label(self) -> &'static str {
        match self {
            Self::HandshakeOneRequest => "handshake_one_request",
            Self::ReusedAuthorizedRequest => "reused_authorized_request",
            Self::ReuseVsReconnect => "reuse_vs_reconnect",
        }
    }

    pub const fn fresh_crl(self, candidate: bool) -> bool {
        matches!(self, Self::ReuseVsReconnect) || candidate
    }

    pub const fn reuse(self, candidate: bool) -> bool {
        matches!(self, Self::ReusedAuthorizedRequest)
            || (matches!(self, Self::ReuseVsReconnect) && candidate)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PerformancePlan {
    pub certify: bool,
    pub pairs: usize,
    pub handshake_requests: usize,
    pub reused_requests: usize,
    pub reconnect_requests: usize,
    pub warmup_requests: usize,
    pub arm_deadline_seconds: u64,
    pub total_deadline_seconds: u64,
    pub sample_interval_millis: u64,
    pub maximum_pressure_percent: f64,
}

impl PerformancePlan {
    pub fn new(certify: bool, pairs: usize, smoke_requests: usize) -> Result<Self, String> {
        if !(1..=FORMAL_PAIRS).contains(&pairs) || !(4..=512).contains(&smoke_requests) {
            return Err("performance shape exceeds its bounds".into());
        }
        if certify && (pairs != FORMAL_PAIRS || smoke_requests != 128) {
            return Err("certification requires the frozen 30-pair shape".into());
        }
        Ok(Self {
            certify,
            pairs,
            handshake_requests: if certify { 128 } else { smoke_requests },
            reused_requests: if certify { 512 } else { smoke_requests },
            reconnect_requests: if certify { 128 } else { smoke_requests },
            warmup_requests: 16,
            arm_deadline_seconds: 120,
            total_deadline_seconds: 30 * 60,
            sample_interval_millis: 10,
            maximum_pressure_percent: 5.0,
        })
    }

    pub const fn operations(&self, scenario: Scenario) -> usize {
        match scenario {
            Scenario::HandshakeOneRequest => self.handshake_requests,
            Scenario::ReusedAuthorizedRequest => self.reused_requests,
            Scenario::ReuseVsReconnect => self.reconnect_requests,
        }
    }

    pub const fn order(pair: usize) -> [bool; 2] {
        if pair.is_multiple_of(2) {
            [false, true]
        } else {
            [true, false]
        }
    }
}

#[derive(Debug)]
pub struct RuntimePlan {
    pub plan: PerformancePlan,
    pub root: PathBuf,
    pub daemon_binary: PathBuf,
    pub source_commit: String,
    pub source_tree: String,
    pub source_dirty: bool,
}

impl RuntimePlan {
    pub fn from_environment() -> Result<Self, String> {
        let certify = match env::var("COGNIVIUM_TLS_PERF_CERTIFY").as_deref() {
            Ok("1") => true,
            Ok("0") => false,
            _ => return Err("COGNIVIUM_TLS_PERF_CERTIFY must be 0 or 1".into()),
        };
        let plan = PerformancePlan::new(
            certify,
            unsigned("COGNIVIUM_TLS_PERF_PAIRS", FORMAL_PAIRS)?,
            unsigned("COGNIVIUM_TLS_PERF_REQUESTS", 128)?,
        )?;
        let root = absolute_path("COGNIVIUM_TLS_PERF_ROOT")?;
        let daemon_binary = absolute_path("COGNIVIUMD_BIN")?;
        if !daemon_binary.is_file() {
            return Err("daemon program is not a regular file".into());
        }
        let source_commit =
            command("git", &["rev-parse", "HEAD"]).map_err(|_| "read source commit")?;
        let source_tree =
            command("git", &["rev-parse", "HEAD^{tree}"]).map_err(|_| "read source tree")?;
        let source_dirty = !command(
            "git",
            &["status", "--porcelain=v1", "--untracked-files=all"],
        )
        .map_err(|_| "read source status")?
        .is_empty();
        if let Ok(expected) = env::var("COGNIVIUM_TLS_PERF_SOURCE_COMMIT") {
            if expected != source_commit
                || env::var("COGNIVIUM_TLS_PERF_SOURCE_TREE").ok().as_ref() != Some(&source_tree)
            {
                return Err("source changed between production build and runtime admission".into());
            }
        } else if certify {
            return Err("certification requires pre-build source identity".into());
        }
        if certify {
            if source_dirty {
                return Err("certification source checkout must be clean".into());
            }
            if !command("rustc", &["--version"])
                .map_err(|_| "read Rust version")?
                .starts_with("rustc 1.98.1 ")
            {
                return Err("certification requires Rust 1.98.1".into());
            }
            let compiler = env::var("CC").map_err(|_| "explicit native CC is required")?;
            if !std::path::Path::new(&compiler).is_absolute()
                || command(&compiler, &["-dumpfullversion"]).map_err(|_| "read GCC version")?
                    != "14.2.0"
            {
                return Err("certification requires native GCC 14.2.0".into());
            }
            if std::env::consts::ARCH != "x86_64" && std::env::consts::ARCH != "aarch64" {
                return Err("certification requires native x86-64 or ARM64".into());
            }
            if cfg!(debug_assertions) {
                return Err("certification requires production profile".into());
            }
        }
        Ok(Self {
            plan,
            root,
            daemon_binary,
            source_commit,
            source_tree,
            source_dirty,
        })
    }

    pub fn verify_frozen_source(&self) -> Result<(), String> {
        if command("git", &["rev-parse", "HEAD"]).map_err(|_| "recheck source commit")?
            != self.source_commit
            || command("git", &["rev-parse", "HEAD^{tree}"]).map_err(|_| "recheck source tree")?
                != self.source_tree
            || (self.plan.certify
                && !command(
                    "git",
                    &["status", "--porcelain=v1", "--untracked-files=all"],
                )
                .map_err(|_| "recheck source status")?
                .is_empty())
        {
            return Err("source identity changed during performance run".into());
        }
        Ok(())
    }
}

fn absolute_path(name: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(env::var_os(name).ok_or_else(|| format!("{name} is required"))?);
    if !path.is_absolute() {
        return Err(format!("{name} must be absolute"));
    }
    Ok(path)
}

fn unsigned(name: &str, default: usize) -> Result<usize, String> {
    match env::var(name) {
        Ok(value) if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) => {
            value.parse().map_err(|_| format!("{name} overflows"))
        }
        Ok(_) => Err(format!("{name} must be an unsigned integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(format!("{name} is invalid")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formal_shape_and_security_comparison_cannot_be_reduced() {
        assert!(PerformancePlan::new(true, 29, 128).is_err());
        assert!(PerformancePlan::new(true, 30, 4).is_err());
        let plan = PerformancePlan::new(true, 30, 128).unwrap();
        assert_eq!(
            (
                plan.handshake_requests,
                plan.reused_requests,
                plan.reconnect_requests
            ),
            (128, 512, 128)
        );
        assert!(Scenario::ReuseVsReconnect.fresh_crl(false));
        assert!(Scenario::ReuseVsReconnect.fresh_crl(true));
        assert!(!Scenario::HandshakeOneRequest.reuse(true));
        assert!(Scenario::ReusedAuthorizedRequest.reuse(false));
        assert!(PerformancePlan::new(false, 1, 4).is_ok());
    }

    #[test]
    fn pair_order_is_balanced_and_keeps_each_arm_once() {
        for pair in 0..30 {
            let order = PerformancePlan::order(pair);
            assert_ne!(order[0], order[1]);
            assert_eq!(order[0], !pair.is_multiple_of(2));
        }
    }
}
