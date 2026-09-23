//! Bounded Linux `strace` audit helpers for proving read-only process paths.

use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyscallAuditLimits {
    pub maximum_directory_entries: usize,
    pub maximum_trace_files: usize,
    pub maximum_trace_file_bytes: u64,
    pub maximum_total_lines: u64,
    pub maximum_line_bytes: usize,
}

impl Default for SyscallAuditLimits {
    fn default() -> Self {
        Self {
            maximum_directory_entries: 4_096,
            maximum_trace_files: 1_024,
            maximum_trace_file_bytes: 64 * 1024 * 1024,
            maximum_total_lines: 10_000_000,
            maximum_line_bytes: 16 * 1024,
        }
    }
}

impl SyscallAuditLimits {
    fn validate(self) -> io::Result<Self> {
        if self.maximum_directory_entries == 0
            || self.maximum_trace_files == 0
            || self.maximum_trace_file_bytes == 0
            || self.maximum_total_lines == 0
            || self.maximum_line_bytes == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "syscall audit limits must all be nonzero",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZeroWriteAuditReport {
    pub trace_files: u64,
    pub trace_lines: u64,
    pub file_open_syscalls: u64,
}

pub fn audit_strace_zero_writes(
    directory: &Path,
    prefix: &str,
    protected_root: &Path,
    limits: SyscallAuditLimits,
) -> io::Result<ZeroWriteAuditReport> {
    let limits = limits.validate()?;
    validate_prefix(prefix)?;
    let protected_root = protected_root.to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "protected root must be valid UTF-8",
        )
    })?;
    let expected_prefix = format!("{prefix}.");
    let mut paths = Vec::new();
    let mut directory_entries = 0_usize;
    for entry in fs::read_dir(directory)? {
        directory_entries = directory_entries.checked_add(1).ok_or_else(limit_error)?;
        if directory_entries > limits.maximum_directory_entries {
            return Err(limit_error());
        }
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "syscall audit directory contains a non-UTF-8 name",
            )
        })?;
        if !name.starts_with(&expected_prefix) {
            continue;
        }
        let tid = &name[expected_prefix.len()..];
        if tid.is_empty() || !tid.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "syscall trace name does not end in a decimal thread id",
            ));
        }
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "syscall trace is not a regular non-symlink file",
            ));
        }
        if metadata.len() > limits.maximum_trace_file_bytes {
            return Err(limit_error());
        }
        paths.push(entry.path());
        if paths.len() > limits.maximum_trace_files {
            return Err(limit_error());
        }
    }
    if paths.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "strace did not produce thread logs",
        ));
    }
    paths.sort();
    audit_files(&paths, protected_root, limits)
}

fn audit_files(
    paths: &[PathBuf],
    protected_root: &str,
    limits: SyscallAuditLimits,
) -> io::Result<ZeroWriteAuditReport> {
    let mut report = ZeroWriteAuditReport {
        trace_files: u64::try_from(paths.len()).map_err(|_| limit_error())?,
        trace_lines: 0,
        file_open_syscalls: 0,
    };
    for path in paths {
        let mut reader = BufReader::new(File::open(path)?);
        let mut line = Vec::new();
        let mut file_bytes = 0_u64;
        loop {
            let count = read_bounded_line(&mut reader, &mut line, limits.maximum_line_bytes)?;
            if count == 0 {
                break;
            }
            file_bytes = file_bytes
                .checked_add(u64::try_from(count).map_err(|_| limit_error())?)
                .ok_or_else(limit_error)?;
            if file_bytes > limits.maximum_trace_file_bytes || line.last() != Some(&b'\n') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "syscall trace contains an oversized file or truncated line",
                ));
            }
            report.trace_lines = report.trace_lines.checked_add(1).ok_or_else(limit_error)?;
            if report.trace_lines > limits.maximum_total_lines {
                return Err(limit_error());
            }
            let line = std::str::from_utf8(&line).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "syscall trace is not UTF-8")
            })?;
            if syscall_name(line).is_some_and(is_file_open) {
                report.file_open_syscalls = report
                    .file_open_syscalls
                    .checked_add(1)
                    .ok_or_else(limit_error)?;
            }
            if let Some(reason) = forbidden_durable_mutation(line, protected_root) {
                let excerpt: String = line.chars().take(512).collect();
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("{reason} in {}: {excerpt}", path.display()),
                ));
            }
        }
    }
    if report.trace_lines == 0 || report.file_open_syscalls == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "syscall trace contains no lines or file opens",
        ));
    }
    Ok(report)
}

fn read_bounded_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    maximum: usize,
) -> io::Result<usize> {
    line.clear();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(line.len());
        }
        let count = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |offset| offset + 1);
        let next = line.len().checked_add(count).ok_or_else(limit_error)?;
        if next > maximum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "syscall trace line exceeds its byte limit",
            ));
        }
        line.try_reserve(count).map_err(|_| limit_error())?;
        line.extend_from_slice(&available[..count]);
        reader.consume(count);
        if line.last() == Some(&b'\n') {
            return Ok(line.len());
        }
    }
}

/// Returns a stable reason when a decoded `strace` line can mutate durable state.
pub fn forbidden_durable_mutation(line: &str, protected_root: &str) -> Option<&'static str> {
    let name = syscall_name(line)?;
    if is_file_open(name) {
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
    if name == "ioctl" && line.contains(protected_root) {
        return Some("protected-root ioctl");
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
            | "msync"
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
            | "io_setup"
            | "io_submit"
            | "io_cancel"
            | "io_destroy"
            | "io_uring_setup"
            | "io_uring_enter"
            | "io_uring_register"
    ) {
        return Some("durable mutation or asynchronous I/O syscall");
    }
    None
}

fn syscall_name(line: &str) -> Option<&str> {
    let line = line.trim_start();
    if let Some(resumed) = line.strip_prefix("<... ") {
        return resumed.split_once(" resumed>").map(|(name, _)| name);
    }
    let (before, _) = line.split_once('(')?;
    before.split_whitespace().next_back()
}

fn is_file_open(name: &str) -> bool {
    matches!(name, "open" | "openat" | "openat2" | "open_by_handle_at")
}

fn stdio_fd(line: &str) -> bool {
    let Some(arguments) = line.split_once('(').map(|(_, arguments)| arguments) else {
        return false;
    };
    matches!(arguments.as_bytes().first(), Some(b'1' | b'2'))
        && matches!(arguments.as_bytes().get(1), Some(b',' | b'<'))
}

fn validate_prefix(prefix: &str) -> io::Result<()> {
    if prefix.is_empty()
        || prefix.len() > 128
        || prefix == "."
        || prefix == ".."
        || !prefix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "syscall trace prefix is invalid",
        ));
    }
    Ok(())
}

fn limit_error() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "syscall audit limit exceeded")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifier_rejects_sync_async_namespace_and_write_paths() {
        let root = "/persistent/replica";
        for line in [
            "openat(AT_FDCWD, \"/persistent/replica/CURRENT\", O_RDWR|O_CLOEXEC) = 3\n",
            "openat2(AT_FDCWD, \"/persistent/replica/CURRENT\", {flags=O_CREAT|O_RDONLY}) = 3\n",
            "open_by_handle_at(4, {handle_bytes=8}, O_WRONLY) = 5\n",
            "write(3</persistent/replica/CURRENT>, \"x\", 1) = 1\n",
            "pwrite64(3</persistent/replica/CURRENT>, \"x\", 1, 0) = 1\n",
            "renameat2(AT_FDCWD, \"a\", AT_FDCWD, \"b\", RENAME_NOREPLACE) = 0\n",
            "mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_SHARED, 3</persistent/replica/CURRENT>, 0) = 0\n",
            "io_submit(7, 1, [{aio_lio_opcode=IOCB_CMD_PWRITE}]) = 1\n",
            "<... io_uring_enter resumed>) = 1\n",
            "ioctl(3</persistent/replica/CURRENT>, FICLONE, 4) = 0\n",
        ] {
            assert!(forbidden_durable_mutation(line, root).is_some(), "{line}");
        }
    }

    #[test]
    fn classifier_allows_readonly_io_and_stdio() {
        let root = "/persistent/replica";
        for line in [
            "openat(AT_FDCWD, \"/persistent/replica/CURRENT\", O_RDONLY|O_CLOEXEC) = 3\n",
            "write(1<pipe:[1]>, \"ok\", 2) = 2\n",
            "writev(2<pipe:[2]>, [{iov_base=\"ok\", iov_len=2}], 1) = 2\n",
            "mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_PRIVATE, 3</persistent/replica/CURRENT>, 0) = 0\n",
            "pread64(3</persistent/replica/CURRENT>, \"x\", 1, 0) = 1\n",
        ] {
            assert!(forbidden_durable_mutation(line, root).is_none(), "{line}");
        }
    }

    #[test]
    fn bounded_trace_discovery_rejects_bad_names_and_accepts_valid_files() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        fs::write(
            directory.path().join("semantic.trace.123"),
            b"openat(AT_FDCWD, \"/db/CURRENT\", O_RDONLY) = 3\n",
        )
        .unwrap();
        let report = audit_strace_zero_writes(
            directory.path(),
            "semantic.trace",
            Path::new("/db"),
            SyscallAuditLimits::default(),
        )
        .unwrap();
        assert_eq!(report.trace_files, 1);
        assert_eq!(report.trace_lines, 1);
        assert_eq!(report.file_open_syscalls, 1);

        fs::write(
            directory.path().join("semantic.trace.invalid"),
            b"exit(0)\n",
        )
        .unwrap();
        assert!(
            audit_strace_zero_writes(
                directory.path(),
                "semantic.trace",
                Path::new("/db"),
                SyscallAuditLimits::default(),
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn bounded_trace_discovery_rejects_symbolic_trace_files() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let target = directory.path().join("outside.trace");
        fs::write(
            &target,
            b"openat(AT_FDCWD, \"/db/CURRENT\", O_RDONLY) = 3\n",
        )
        .unwrap();
        symlink(&target, directory.path().join("semantic.trace.123")).unwrap();

        let error = audit_strace_zero_writes(
            directory.path(),
            "semantic.trace",
            Path::new("/db"),
            SyscallAuditLimits::default(),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn bounded_trace_reader_rejects_truncation_and_line_limit_before_growth() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let trace = directory.path().join("semantic.trace.7");
        fs::write(&trace, b"openat(AT_FDCWD, \"/db\", O_RDONLY) = 3").unwrap();
        assert!(
            audit_strace_zero_writes(
                directory.path(),
                "semantic.trace",
                Path::new("/db"),
                SyscallAuditLimits::default(),
            )
            .is_err()
        );

        fs::write(&trace, b"openat(AT_FDCWD, \"/db\", O_RDONLY) = 3\n").unwrap();
        let limits = SyscallAuditLimits {
            maximum_line_bytes: 8,
            ..SyscallAuditLimits::default()
        };
        assert!(
            audit_strace_zero_writes(directory.path(), "semantic.trace", Path::new("/db"), limits,)
                .is_err()
        );
    }
}
