#![cfg(target_os = "linux")]

use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

use cognivium_common::Digest;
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

fn stdio_fd(line: &str) -> bool {
    let Some(arguments) = line.split_once('(').map(|(_, arguments)| arguments) else {
        return false;
    };
    matches!(arguments.as_bytes().first(), Some(b'1' | b'2'))
        && matches!(arguments.as_bytes().get(1), Some(b',' | b'<'))
}

/// Returns a reason for any syscall that may mutate durable state. This is
/// deliberately stricter than checking only paths below the candidate root.
fn forbidden_syscall(line: &str, candidate: &str) -> Option<&'static str> {
    let name = line.split_once('(')?.0;
    if matches!(name, "open" | "openat" | "openat2") {
        if [
            "O_WRONLY",
            "O_RDWR",
            "O_CREAT",
            "O_TRUNC",
            "O_APPEND",
            "O_TMPFILE",
            "O_EXCL",
        ]
        .iter()
        .any(|flag| line.contains(flag))
        {
            return Some("writable file open");
        }
        return None;
    }
    if matches!(name, "write" | "writev") {
        return (!stdio_fd(line)).then_some("non-stdio write");
    }
    if matches!(
        name,
        "pwrite64"
            | "pwritev"
            | "pwritev2"
            | "copy_file_range"
            | "sendfile"
            | "sendfile64"
            | "splice"
            | "tee"
            | "vmsplice"
    ) {
        return Some("file transfer or positioned write");
    }
    if matches!(name, "mmap" | "mmap2")
        && line.contains("PROT_WRITE")
        && line.contains("MAP_SHARED")
    {
        return Some("writable shared mapping");
    }
    if name == "ioctl" && line.contains(candidate) {
        return Some("candidate ioctl");
    }
    if matches!(
        name,
        "creat"
            | "truncate"
            | "ftruncate"
            | "fallocate"
            | "fsync"
            | "fdatasync"
            | "sync"
            | "syncfs"
            | "sync_file_range"
            | "rename"
            | "renameat"
            | "renameat2"
            | "unlink"
            | "unlinkat"
            | "rmdir"
            | "mkdir"
            | "mkdirat"
            | "link"
            | "linkat"
            | "symlink"
            | "symlinkat"
            | "mknod"
            | "mknodat"
            | "chmod"
            | "fchmod"
            | "fchmodat"
            | "fchmodat2"
            | "chown"
            | "lchown"
            | "fchown"
            | "fchownat"
            | "utime"
            | "utimes"
            | "utimensat"
            | "futimesat"
            | "setxattr"
            | "lsetxattr"
            | "fsetxattr"
            | "removexattr"
            | "lremovexattr"
            | "fremovexattr"
            | "mount"
            | "umount"
            | "umount2"
            | "pivot_root"
            | "move_mount"
            | "memfd_create"
            | "io_uring_setup"
            | "io_uring_enter"
            | "io_uring_register"
    ) {
        return Some("durable mutation or synchronization syscall");
    }
    None
}

fn assert_trace_is_read_only(parent: &Path, prefix: &str, candidate: &Path) {
    let mut trace_files = 0_u64;
    let mut opens = 0_u64;
    let candidate = candidate.to_str().unwrap();
    for entry in fs::read_dir(parent).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if !name.starts_with(prefix) || !path.is_file() {
            continue;
        }
        trace_files += 1;
        for line in fs::read_to_string(&path).unwrap().lines() {
            if line.starts_with("openat(") || line.starts_with("open(") {
                opens += 1;
            }
            if let Some(reason) = forbidden_syscall(line, candidate) {
                panic!("{reason} in {}: {line}", path.display());
            }
        }
    }
    assert!(trace_files > 0, "strace did not produce thread logs");
    assert!(opens > 0, "strace did not record any file opens");
}

fn trace_verify(binary: &str, replica: &Path, trace: &Path) -> std::process::Output {
    Command::new("strace")
        .args(["-ff", "-qq", "-yy", "-s", "256", "-e", "trace=all", "-o"])
        .arg(trace)
        .arg(binary)
        .arg("verify")
        .arg("--replica-root")
        .arg(replica)
        .args(GENERATION_OPTIONS)
        .output()
        .unwrap()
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
        assert!(forbidden_syscall(line, root).is_some(), "{line}");
    }
    for line in [
        "openat(AT_FDCWD, \"/persistent/replica/CURRENT\", O_RDONLY|O_CLOEXEC) = 3",
        "write(1<pipe:[1]>, \"ok\", 2) = 2",
        "writev(2<pipe:[2]>, [{iov_base=\"ok\", iov_len=2}], 1) = 2",
        "mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_PRIVATE, 3</persistent/replica/CURRENT>, 0) = 0",
    ] {
        assert!(forbidden_syscall(line, root).is_none(), "{line}");
    }
}

#[test]
#[ignore = "requires local Linux ptrace permission and persistent-disk strace"]
fn managed_replica_verify_makes_no_write_syscalls() {
    let parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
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

    let binary = env!("CARGO_BIN_EXE_cognivium-replica-admin");
    let seed = Command::new(binary)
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
    let verified = trace_verify(binary, &replica, &trace);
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

    fs::remove_file(replica.join("REPLICA-LOCK")).unwrap();
    let missing_lock = snapshot(&replica);
    let trace = temporary.path().join("missing-lock.trace");
    let failed = trace_verify(binary, &replica, &trace);
    assert!(!failed.status.success(), "missing root lock was accepted");
    assert_trace_is_read_only(temporary.path(), "missing-lock.trace.", &replica);
    assert_eq!(missing_lock, snapshot(&replica));

    std::os::unix::fs::symlink("REPLICA-SERVICE-LOCK", replica.join("REPLICA-LOCK")).unwrap();
    let symbolic_lock = snapshot(&replica);
    let trace = temporary.path().join("symbolic-lock.trace");
    let failed = trace_verify(binary, &replica, &trace);
    assert!(!failed.status.success(), "symbolic root lock was accepted");
    assert_trace_is_read_only(temporary.path(), "symbolic-lock.trace.", &replica);
    assert_eq!(symbolic_lock, snapshot(&replica));
}
