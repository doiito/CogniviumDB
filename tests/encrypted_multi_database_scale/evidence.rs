use std::{
    fs::{self, File, OpenOptions},
    io::Write as _,
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;

use super::{plan::RuntimePlan, workload::RunOutcome};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HostEvidence {
    pub filesystem: String,
    pub filesystem_device: String,
    pub kernel: String,
    pub architecture: &'static str,
    pub logical_cpus: usize,
    pub os_cache_controlled: bool,
    pub physical_media_certified: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct FinalReport<'a> {
    format: &'static str,
    passed: bool,
    certified: bool,
    smoke_only: bool,
    failure: Option<FailureEvidence>,
    created_unix_millis: u64,
    source_revision: &'a str,
    source_tree: &'a str,
    source_dirty: bool,
    daemon_binary_sha256: String,
    test_binary_sha256: String,
    evidence_payload_blake3: String,
    host: &'a HostEvidence,
    plan: &'a super::plan::ScalePlan,
    outcome: Option<&'a RunOutcome>,
    limitations: [&'static str; 4],
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct FailureEvidence {
    message: &'static str,
    diagnostic_blake3: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Distribution {
    pub samples: usize,
    pub p50_micros: u64,
    pub p95_micros: u64,
    pub p99_micros: u64,
    pub maximum_micros: u64,
}

pub fn distribution(samples: &[u64]) -> Result<Distribution, String> {
    if samples.is_empty() {
        return Err("latency distribution requires at least one sample".into());
    }
    let mut ordered = samples.to_vec();
    ordered.sort_unstable();
    Ok(Distribution {
        samples: ordered.len(),
        p50_micros: nearest_rank(&ordered, 50),
        p95_micros: nearest_rank(&ordered, 95),
        p99_micros: nearest_rank(&ordered, 99),
        maximum_micros: *ordered.last().expect("nonempty distribution"),
    })
}

fn nearest_rank(ordered: &[u64], percentile: usize) -> u64 {
    debug_assert!(!ordered.is_empty());
    debug_assert!((1..=100).contains(&percentile));
    let numerator = ordered
        .len()
        .checked_mul(percentile)
        .expect("bounded sample count");
    let rank = numerator.div_ceil(100).max(1);
    ordered[rank - 1]
}

pub fn admit(runtime: &RuntimePlan) -> Result<HostEvidence, String> {
    let root = &runtime.root;
    if !root.is_absolute() || !runtime.report.is_absolute() {
        return Err("multi-database root and report must be absolute".into());
    }
    if root.starts_with("/tmp") || root.starts_with("/dev/shm") {
        return Err("multi-database root must not use a temporary path".into());
    }
    let metadata = fs::symlink_metadata(root)
        .map_err(|error| format!("inspect multi-database root: {error}"))?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err("multi-database root must be a real directory".into());
    }
    let canonical = root
        .canonicalize()
        .map_err(|error| format!("canonicalize multi-database root: {error}"))?;
    if canonical != *root {
        return Err("multi-database root must already be canonical".into());
    }
    if runtime.report != root.join("report/FINAL.json") {
        return Err("multi-database report must be ROOT/report/FINAL.json".into());
    }
    if fs::read_dir(root)
        .map_err(|error| format!("read multi-database root: {error}"))?
        .next()
        .is_some()
    {
        return Err("multi-database root must be empty".into());
    }
    let filesystem = command("stat", &["-f", "--format=%T", path_text(root)?])?;
    if matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err("multi-database evidence requires persistent storage".into());
    }
    let filesystem_device = command("stat", &["--format=%d", path_text(root)?])?;
    for directory in [root.join("report"), root.join("runtime")] {
        fs::create_dir(&directory)
            .map_err(|error| format!("create evidence directory: {error}"))?;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("protect evidence directory: {error}"))?;
    }
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect multi-database root: {error}"))?;
    Ok(HostEvidence {
        filesystem,
        filesystem_device,
        kernel: command("uname", &["-r"])?,
        architecture: std::env::consts::ARCH,
        logical_cpus: std::thread::available_parallelism()
            .map(usize::from)
            .map_err(|error| format!("inspect logical CPU count: {error}"))?,
        os_cache_controlled: false,
        physical_media_certified: false,
    })
}

pub fn publish(
    runtime: &RuntimePlan,
    host: &HostEvidence,
    result: Result<&RunOutcome, &str>,
) -> Result<(), String> {
    let (passed, failure, outcome) = match result {
        Ok(outcome) => (true, None, Some(outcome)),
        Err(error) => (
            false,
            Some(FailureEvidence {
                message: "multi-database scale gate failed; inspect retained private logs",
                diagnostic_blake3: evidence_digest("failure", error.as_bytes()),
            }),
            None,
        ),
    };
    let payload = serde_json::to_vec(&(host, &runtime.plan, outcome))
        .map_err(|error| format!("serialize evidence payload digest: {error}"))?;
    let report = FinalReport {
        format: "cognivium.encrypted-multi-database-scale-report.v1",
        passed,
        certified: passed && runtime.plan.certify,
        smoke_only: runtime.plan.smoke_only,
        failure,
        created_unix_millis: unix_millis()?,
        source_revision: &runtime.source_revision,
        source_tree: &runtime.source_tree,
        source_dirty: runtime.source_dirty,
        daemon_binary_sha256: file_sha256(&runtime.daemon_binary)?,
        test_binary_sha256: file_sha256(
            &std::env::current_exe().map_err(|error| format!("locate test binary: {error}"))?,
        )?,
        evidence_payload_blake3: evidence_digest("report-payload", &payload),
        host,
        plan: &runtime.plan,
        outcome,
        limitations: [
            "loopback AWS SDK/SigV4 KMS is not production AWS IAM/KMS evidence",
            "OS page cache was not controlled; fresh-root is not a cold-cache claim",
            "persistent filesystem evidence is not physical HDD or spindle evidence",
            "external TLS/SNI/load-balancer and cgroup OOM behavior are not covered",
        ],
    };
    let mut bytes = serde_json::to_vec_pretty(&report)
        .map_err(|error| format!("serialize multi-database evidence: {error}"))?;
    bytes.push(b'\n');
    publish_new(&runtime.report, &bytes)
}

fn file_sha256(path: &Path) -> Result<String, String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("inspect evidence artifact: {error}"))?;
    if !metadata.is_file()
        || metadata.file_type().is_symlink()
        || metadata.len() > 1024 * 1024 * 1024
    {
        return Err("evidence artifact type or size is invalid".into());
    }
    let output = command("sha256sum", &[path_text(path)?])?;
    let digest = output
        .split_whitespace()
        .next()
        .ok_or_else(|| "sha256sum output is empty".to_owned())?;
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("sha256sum output digest is invalid".into());
    }
    Ok(digest.to_ascii_lowercase())
}

pub fn evidence_digest(domain: &str, bytes: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.encrypted-multi-scale.evidence.v1\0");
    hasher.update(domain.as_bytes());
    hasher.update(b"\0");
    hasher.update(bytes);
    hasher.finalize().to_hex().to_string()
}

fn publish_new(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "report has no parent".to_owned())?;
    let staging = parent.join(".FINAL.json.pending");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&staging)
        .map_err(|error| format!("create report staging file: {error}"))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("persist report staging file: {error}"))?;
    fs::hard_link(&staging, path).map_err(|error| format!("publish report: {error}"))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| format!("sync report directory: {error}"))?;
    fs::remove_file(staging).map_err(|error| format!("remove report staging file: {error}"))
}

fn command(program: &str, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .map_err(|error| format!("run {program}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{program} failed during evidence operation"));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_owned())
        .map_err(|_| format!("{program} output is not UTF-8"))
}

fn path_text(path: &Path) -> Result<&str, String> {
    path.to_str().ok_or_else(|| "path is not UTF-8".into())
}

fn unix_millis() -> Result<u64, String> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "wall clock precedes Unix epoch".to_owned())?
            .as_millis(),
    )
    .map_err(|_| "wall-clock timestamp overflows".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_preserves_raw_small_sample_semantics() {
        let distribution = distribution(&[30, 10, 20]).unwrap();
        assert_eq!(distribution.p50_micros, 20);
        assert_eq!(distribution.p95_micros, 30);
        assert_eq!(distribution.p99_micros, 30);
        assert_eq!(distribution.maximum_micros, 30);
        assert!(super::distribution(&[]).is_err());
    }

    #[test]
    fn thirty_sample_p99_is_the_observed_maximum() {
        let values = (1_u64..=30).collect::<Vec<_>>();
        let distribution = distribution(&values).unwrap();
        assert_eq!(distribution.p50_micros, 15);
        assert_eq!(distribution.p95_micros, 29);
        assert_eq!(distribution.p99_micros, 30);
        assert_eq!(distribution.maximum_micros, 30);
    }

    #[test]
    fn evidence_digests_are_domain_separated() {
        assert_ne!(
            evidence_digest("marker", b"same"),
            evidence_digest("context", b"same")
        );
        assert_eq!(evidence_digest("marker", b"same").len(), 64);
    }
}
