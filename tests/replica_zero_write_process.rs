#![cfg(target_os = "linux")]

use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
};

use cognivium_common::Digest;
use cognivium_testkit::syscall_audit::{
    SyscallAuditLimits, audit_strace_zero_writes, forbidden_durable_mutation,
};
use cogniviumdb::{
    engine::{Database, DatabaseConfig},
    model::{EvidenceInput, ObservationInput, TypedValue},
};

const GENERATION_OPTIONS: [&str; 6] = [
    "--generation-format",
    "merkle-v1",
    "--generation-merkle-minimum-payload-bytes",
    "1",
    "--generation-merkle-leaf-bytes",
    "65536",
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum TreeMember {
    Directory {
        mode: u32,
    },
    File {
        mode: u32,
        bytes: u64,
        digest: Digest,
    },
    SymbolicLink {
        target: std::path::PathBuf,
    },
}

fn snapshot(root: &Path) -> BTreeMap<String, TreeMember> {
    fn visit(root: &Path, directory: &Path, members: &mut BTreeMap<String, TreeMember>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let mode = metadata.permissions().mode();
            let member = if metadata.file_type().is_symlink() {
                TreeMember::SymbolicLink {
                    target: fs::read_link(&path).unwrap(),
                }
            } else if metadata.is_dir() {
                visit(root, &path, members);
                TreeMember::Directory { mode }
            } else {
                assert!(metadata.is_file(), "unexpected member: {relative}");
                let payload = fs::read(&path).unwrap();
                TreeMember::File {
                    mode,
                    bytes: metadata.len(),
                    digest: Digest::blake3(&payload),
                }
            };
            assert!(members.insert(relative, member).is_none());
        }
    }

    let mut members = BTreeMap::new();
    visit(root, root, &mut members);
    members
}

fn descriptor() -> ObservationInput {
    ObservationInput {
        subject: "entity:zero-write".into(),
        predicate: "status".into(),
        object: TypedValue::String("verified".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:zero-write:proof".into(),
            content_hash: Digest::blake3(b"zero-write-proof").value,
            locator: "record:1".into(),
            trust: 1.0,
        },
        text: "persistent zero-write proof".into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn assert_trace_is_read_only(parent: &Path, prefix: &str, candidate: &Path) {
    let report = audit_strace_zero_writes(
        parent,
        prefix.trim_end_matches('.'),
        candidate,
        SyscallAuditLimits::default(),
    )
    .unwrap();
    assert!(report.trace_files > 0);
    assert!(report.file_open_syscalls > 0);
}

fn trace_admin(
    binary: &Path,
    operation: &str,
    replica: &Path,
    trace: &Path,
) -> std::process::Output {
    Command::new("strace")
        .args(["-ff", "-qq", "-yy", "-s", "256", "-e", "trace=all", "-o"])
        .arg(trace)
        .arg(binary)
        .arg(operation)
        .arg("--replica-root")
        .arg(replica)
        .args(GENERATION_OPTIONS)
        .output()
        .unwrap()
}

fn admin_binary() -> PathBuf {
    let compiled = PathBuf::from(env!("CARGO_BIN_EXE_cognivium-replica-admin"));
    if compiled.is_file() {
        return compiled;
    }
    let executable = std::env::current_exe().unwrap();
    let profile = executable.parent().unwrap().parent().unwrap();
    let candidate = profile.join(format!(
        "cognivium-replica-admin{}",
        std::env::consts::EXE_SUFFIX
    ));
    assert!(
        candidate.is_file(),
        "admin binary is absent: {}",
        candidate.display()
    );
    candidate
}

fn persistent_test_root() -> PathBuf {
    std::env::var_os("COGNIVIUM_ZERO_WRITE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data"))
}

#[test]
fn syscall_classifier_rejects_mutation_and_allows_read_only_io() {
    let root = "/persistent/replica";
    for line in [
        "openat(AT_FDCWD, \"/persistent/replica/CURRENT\", O_RDWR|O_CLOEXEC) = 3",
        "openat2(AT_FDCWD, \"/persistent/replica/CURRENT\", {flags=O_CREAT|O_RDONLY}) = 3",
        "write(3</persistent/replica/CURRENT>, \"x\", 1) = 1",
        "pwrite64(3</persistent/replica/CURRENT>, \"x\", 1, 0) = 1",
        "renameat2(AT_FDCWD, \"a\", AT_FDCWD, \"b\", RENAME_NOREPLACE) = 0",
        "mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_SHARED, 3</persistent/replica/CURRENT>, 0) = 0",
        "io_uring_setup(8, {}) = 3",
        "ioctl(3</persistent/replica/CURRENT>, FICLONE, 4) = 0",
    ] {
        assert!(forbidden_durable_mutation(line, root).is_some(), "{line}");
    }
    for line in [
        "openat(AT_FDCWD, \"/persistent/replica/CURRENT\", O_RDONLY|O_CLOEXEC) = 3",
        "write(1<pipe:[1]>, \"ok\", 2) = 2",
        "writev(2<pipe:[2]>, [{iov_base=\"ok\", iov_len=2}], 1) = 2",
        "mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_PRIVATE, 3</persistent/replica/CURRENT>, 0) = 0",
    ] {
        assert!(forbidden_durable_mutation(line, root).is_none(), "{line}");
    }
}

#[test]
#[ignore = "requires local Linux ptrace permission and persistent-disk strace"]
fn managed_replica_verify_and_repair_semantics_make_no_write_syscalls() {
    let parent = persistent_test_root();
    fs::create_dir_all(&parent).unwrap();
    let temporary = tempfile::Builder::new()
        .prefix("replica-zero-write-")
        .tempdir_in(parent)
        .unwrap();
    let source = temporary.path().join("source");
    let backup = temporary.path().join("backup");
    let replica = temporary.path().join("replica");
    let database = Database::open(DatabaseConfig::new(&source)).unwrap();
    database
        .ingest("tenant", "zero-write-seed", descriptor())
        .unwrap();
    database.backup(&backup).unwrap();
    drop(database);

    let binary = admin_binary();
    let seed = Command::new(&binary)
        .arg("seed")
        .arg("--replica-root")
        .arg(&replica)
        .arg("--backup")
        .arg(&backup)
        .args([
            "--lineage",
            "zero-write-lineage",
            "--source",
            "zero-write-source",
        ])
        .args(["--term", "1"])
        .args(GENERATION_OPTIONS)
        .output()
        .unwrap();
    assert!(
        seed.status.success(),
        "{}",
        String::from_utf8_lossy(&seed.stderr)
    );

    let before = snapshot(&replica);
    let trace = temporary.path().join("verify.trace");
    let verified = trace_admin(&binary, "verify", &replica, &trace);
    assert!(
        verified.status.success(),
        "traced verify failed: {}",
        String::from_utf8_lossy(&verified.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(report["operation"], "verify");
    assert_eq!(report["receipt"]["verified_head"], 1);
    assert_trace_is_read_only(temporary.path(), "verify.trace.", &replica);
    assert_eq!(before, snapshot(&replica));

    let semantic_before = snapshot(&replica);
    let trace = temporary.path().join("repair-semantic.trace");
    let certified = trace_admin(&binary, "certify-repair-semantics", &replica, &trace);
    assert!(
        certified.status.success(),
        "traced repair semantic certification failed: {}",
        String::from_utf8_lossy(&certified.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&certified.stdout).unwrap();
    assert_eq!(report["operation"], "certify_repair_semantics");
    assert_eq!(
        report["receipt"]["semantic_receipt"]["generation_digest"]["algorithm"],
        "blake3"
    );
    assert_eq!(
        report["receipt"]["resources"]["generation_io"]["completed_write_bytes"],
        0
    );
    assert_eq!(
        report["receipt"]["resources"]["generation_io"]["completed_unclassified_bytes"],
        0
    );
    assert!(
        report["receipt"]["resources"]["generation_io"]["completed_read_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        report["receipt"]["resources"]["operation_memory_peak_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_trace_is_read_only(temporary.path(), "repair-semantic.trace.", &replica);
    assert_eq!(semantic_before, snapshot(&replica));

    let current = fs::read_to_string(replica.join("REPLICA-CURRENT")).unwrap();
    let generation_name = current
        .strip_prefix("format-version=1\ngeneration=")
        .and_then(|value| value.strip_suffix('\n'))
        .unwrap();
    let format = replica
        .join("generations")
        .join(generation_name)
        .join("database/FORMAT");
    let original_format = fs::read(&format).unwrap();
    fs::write(&format, b"corrupt-repair-semantic-format").unwrap();
    let corrupt = snapshot(&replica);
    let trace = temporary.path().join("corrupt-semantic.trace");
    let failed = trace_admin(&binary, "certify-repair-semantics", &replica, &trace);
    assert!(!failed.status.success(), "corrupt generation was accepted");
    assert_trace_is_read_only(temporary.path(), "corrupt-semantic.trace.", &replica);
    assert_eq!(corrupt, snapshot(&replica));
    fs::write(&format, original_format).unwrap();

    fs::remove_file(replica.join("REPLICA-LOCK")).unwrap();
    let missing_lock = snapshot(&replica);
    let trace = temporary.path().join("missing-lock.trace");
    let failed = trace_admin(&binary, "certify-repair-semantics", &replica, &trace);
    assert!(!failed.status.success(), "missing root lock was accepted");
    assert_trace_is_read_only(temporary.path(), "missing-lock.trace.", &replica);
    assert_eq!(missing_lock, snapshot(&replica));

    std::os::unix::fs::symlink("REPLICA-SERVICE-LOCK", replica.join("REPLICA-LOCK")).unwrap();
    let symbolic_lock = snapshot(&replica);
    let trace = temporary.path().join("symbolic-lock.trace");
    let failed = trace_admin(&binary, "certify-repair-semantics", &replica, &trace);
    assert!(!failed.status.success(), "symbolic root lock was accepted");
    assert_trace_is_read_only(temporary.path(), "symbolic-lock.trace.", &replica);
    assert_eq!(symbolic_lock, snapshot(&replica));
}
