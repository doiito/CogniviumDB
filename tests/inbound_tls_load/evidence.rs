use std::{
    fs::{self, File, OpenOptions},
    io::{Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;

use super::{plan::RuntimePlan, workload::RunOutcome};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct FinalReport<'a> {
    format: &'static str,
    passed: bool,
    certified: bool,
    failure: Option<&'a str>,
    created_unix_millis: u64,
    source_revision: &'a str,
    source_tree: &'a str,
    source_dirty: bool,
    architecture: &'static str,
    filesystem: &'a str,
    daemon_binary_blake3: String,
    test_binary_blake3: String,
    plan: &'a super::plan::LoadPlan,
    outcome: Option<&'a RunOutcome>,
}

pub fn admit(runtime: &RuntimePlan) -> Result<String, String> {
    let root = &runtime.root;
    if !root.is_absolute() || !runtime.report.is_absolute() {
        return Err("TLS load root and report must be absolute".into());
    }
    if root.starts_with("/tmp") || root.starts_with("/dev/shm") {
        return Err("TLS load root must not use a temporary path".into());
    }
    let metadata =
        fs::symlink_metadata(root).map_err(|error| format!("inspect TLS load root: {error}"))?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err("TLS load root must be a real directory".into());
    }
    let canonical = root
        .canonicalize()
        .map_err(|error| format!("canonicalize TLS load root: {error}"))?;
    if canonical != *root {
        return Err("TLS load root must already be canonical".into());
    }
    if runtime.report != root.join("report/FINAL.json") {
        return Err("TLS load report must be ROOT/report/FINAL.json".into());
    }
    if fs::read_dir(root)
        .map_err(|error| format!("read TLS load root: {error}"))?
        .next()
        .is_some()
    {
        return Err("TLS load root must be empty".into());
    }
    let filesystem = command("stat", &["-f", "--format=%T", path_text(root)?])?;
    if matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err("TLS load root must use persistent storage".into());
    }
    for directory in [root.join("report"), root.join("runtime")] {
        fs::create_dir(&directory)
            .map_err(|error| format!("create evidence directory: {error}"))?;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("protect evidence directory: {error}"))?;
    }
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect TLS load root: {error}"))?;
    Ok(filesystem)
}

pub fn publish(
    runtime: &RuntimePlan,
    filesystem: &str,
    result: Result<&RunOutcome, &str>,
) -> Result<(), String> {
    let (passed, failure, outcome) = match result {
        Ok(outcome) => (true, None, Some(outcome)),
        Err(error) => (false, Some(error), None),
    };
    let report = FinalReport {
        format: "cognivium.inbound-tls-load-report.v1",
        passed,
        certified: passed && runtime.plan.certify,
        failure,
        created_unix_millis: unix_millis()?,
        source_revision: &runtime.source_revision,
        source_tree: &runtime.source_tree,
        source_dirty: runtime.source_dirty,
        architecture: std::env::consts::ARCH,
        filesystem,
        daemon_binary_blake3: file_digest(&runtime.daemon_binary)?,
        test_binary_blake3: file_digest(
            &std::env::current_exe().map_err(|error| format!("locate test binary: {error}"))?,
        )?,
        plan: &runtime.plan,
        outcome,
    };
    let mut bytes = serde_json::to_vec_pretty(&report)
        .map_err(|error| format!("serialize TLS load evidence: {error}"))?;
    bytes.push(b'\n');
    publish_new(&runtime.report, &bytes)
}

fn file_digest(path: &Path) -> Result<String, String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("inspect evidence artifact: {error}"))?;
    if !metadata.is_file()
        || metadata.file_type().is_symlink()
        || metadata.len() > 1024 * 1024 * 1024
    {
        return Err("evidence artifact type or size is invalid".into());
    }
    let mut file = File::open(path).map_err(|error| format!("open evidence artifact: {error}"))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|error| format!("read evidence artifact: {error}"))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(hasher.finalize().to_hex().to_string())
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
        return Err(format!("{program} failed during evidence admission"));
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
