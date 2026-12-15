use std::{
    fs::{self, File, OpenOptions},
    io::{Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
};

use cognivium_testkit::benchmark::command;
use serde::Serialize;

use super::{
    plan::RuntimePlan,
    workload::{RunOutcome, TOKEN},
};

pub fn admit(runtime: &RuntimePlan) -> Result<String, String> {
    let root = &runtime.root;
    let expected_parent = std::env::current_dir()
        .map_err(|_| "read source directory")?
        .canonicalize()
        .map_err(|_| "canonicalize source directory")?
        .join("target/inbound-tls-performance");
    if !root.is_absolute()
        || !root.starts_with(&expected_parent)
        || root.canonicalize().map_err(|_| "canonicalize run root")? != *root
        || fs::symlink_metadata(root)
            .map_err(|_| "inspect run root")?
            .file_type()
            .is_symlink()
        || fs::read_dir(root)
            .map_err(|_| "inspect run root entries")?
            .next()
            .is_some()
    {
        return Err("performance root must be a new canonical source-tree directory".into());
    }
    let filesystem = command(
        "stat",
        &[
            "-f",
            "--format=%T",
            root.to_str().ok_or("run root is not UTF-8")?,
        ],
    )
    .map_err(|_| "observe evidence filesystem")?;
    if matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err("performance evidence requires persistent storage".into());
    }
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).map_err(|_| "protect run root")?;
    for name in ["runtime", "report"] {
        let directory = root.join(name);
        fs::create_dir(&directory).map_err(|_| "create private evidence directory")?;
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .map_err(|_| "protect evidence directory")?;
    }
    Ok(filesystem)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    format: &'static str,
    passed: bool,
    certified: bool,
    admissible: bool,
    failure: Option<&'a str>,
    source_commit: &'a str,
    source_tree: &'a str,
    source_dirty: bool,
    architecture: &'static str,
    filesystem: &'a str,
    daemon_binary_blake3: String,
    test_binary_blake3: String,
    compiler: String,
    kernel: String,
    cpu_affinity: String,
    session_resumption: bool,
    tcp_nodelay: bool,
    client_executor: &'static str,
    plan: &'a super::plan::PerformancePlan,
    outcome: &'a RunOutcome,
}

pub fn publish(
    runtime: &RuntimePlan,
    filesystem: &str,
    outcome: &RunOutcome,
    failure: Option<&str>,
) -> Result<(), String> {
    let admissible = outcome
        .pressure_before
        .is_some_and(|p| p.admissible(runtime.plan.maximum_pressure_percent))
        && outcome
            .pressure_after
            .is_some_and(|p| p.admissible(runtime.plan.maximum_pressure_percent))
        && outcome.arms.iter().all(|s| {
            s.pressure_before
                .admissible(runtime.plan.maximum_pressure_percent)
                && s.pressure_after
                    .admissible(runtime.plan.maximum_pressure_percent)
        });
    let passed = failure.is_none();
    let report = Report {
        format: "cognivium.inbound-tls-performance-report.v1",
        passed,
        certified: passed && admissible && runtime.plan.certify,
        admissible,
        failure,
        source_commit: &runtime.source_commit,
        source_tree: &runtime.source_tree,
        source_dirty: runtime.source_dirty,
        architecture: std::env::consts::ARCH,
        filesystem,
        daemon_binary_blake3: file_digest(&runtime.daemon_binary)?,
        test_binary_blake3: file_digest(
            &std::env::current_exe().map_err(|_| "locate test executable")?,
        )?,
        compiler: command("rustc", &["-Vv"]).map_err(|_| "read compiler identity")?,
        kernel: command("uname", &["-sr"]).map_err(|_| "read kernel identity")?,
        cpu_affinity: cpu_affinity(std::process::id())?,
        session_resumption: false,
        tcp_nodelay: true,
        client_executor: "current_thread",
        plan: &runtime.plan,
        outcome,
    };
    let mut bytes =
        serde_json::to_vec_pretty(&report).map_err(|_| "serialize performance evidence")?;
    bytes.push(b'\n');
    if bytes.len() > 16 * 1024 * 1024 {
        return Err("performance report exceeded its bound".into());
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| "serialized evidence is not UTF-8")?;
    if [
        TOKEN,
        "spiffe://",
        "-----BEGIN",
        runtime.root.to_str().ok_or("run root is not UTF-8")?,
    ]
    .into_iter()
    .any(|value| text.contains(value))
    {
        return Err("performance report violated its redaction contract".into());
    }
    publish_new(&runtime.root.join("report/FINAL.json"), &bytes)
}

pub fn cpu_affinity(pid: u32) -> Result<String, String> {
    let mut text = String::new();
    File::open(format!("/proc/{pid}/status"))
        .and_then(|file| file.take(128 * 1024).read_to_string(&mut text))
        .map_err(|_| "read process CPU affinity")?;
    text.lines()
        .find_map(|line| {
            line.strip_prefix("Cpus_allowed_list:")
                .map(|v| v.trim().to_owned())
        })
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "process CPU affinity is absent".into())
}

pub fn verify_process_program(pid: u32, expected: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt as _;
    let expected = fs::metadata(expected).map_err(|_| "inspect expected daemon executable")?;
    let actual = fs::metadata(format!("/proc/{pid}/exe"))
        .map_err(|_| "inspect running daemon executable")?;
    if (expected.dev(), expected.ino(), expected.len())
        != (actual.dev(), actual.ino(), actual.len())
    {
        return Err("running daemon differs from the bound production executable".into());
    }
    Ok(())
}

fn file_digest(path: &Path) -> Result<String, String> {
    let metadata = fs::symlink_metadata(path).map_err(|_| "inspect evidence program")?;
    if !metadata.is_file()
        || metadata.file_type().is_symlink()
        || metadata.len() > 1024 * 1024 * 1024
    {
        return Err("evidence program is not a bounded regular file".into());
    }
    let mut file = File::open(path).map_err(|_| "open evidence program")?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|_| "hash evidence program")?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn publish_new(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path.parent().ok_or("report parent is absent")?;
    let pending = parent.join(".FINAL.json.pending");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&pending)
        .map_err(|_| "create report staging file")?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| "persist report staging file")?;
    fs::hard_link(&pending, path).map_err(|_| "publish report without replacement")?;
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| "sync report directory")?;
    fs::remove_file(pending).map_err(|_| "remove completed report staging file")?;
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| "sync report cleanup".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_publication_does_not_replace_existing_final_report() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("FINAL.json");
        publish_new(&path, b"first").unwrap();
        assert!(publish_new(&path, b"second").is_err());
        assert_eq!(fs::read(path).unwrap(), b"first");
    }
}
