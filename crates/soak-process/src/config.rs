use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use cognivium_common::Result;

use crate::error::{invalid, io, limit};

const MAX_FIXED_ARGUMENTS: usize = 64;
const MAX_ARGUMENT_BYTES: usize = 4 * 1_024;
const MAX_TOTAL_ARGUMENT_BYTES: usize = 64 * 1_024;
const MAX_ENVIRONMENT_NAMES: usize = 32;
const MAX_ENVIRONMENT_NAME_BYTES: usize = 64;
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(1);
const MAX_TERMINATE_GRACE: Duration = Duration::from_secs(60);
const MAX_PIPE_DRAIN_GRACE: Duration = Duration::from_secs(10);
const MAX_STDERR_BYTES: u64 = 64 * 1_024 * 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessLimits {
    pub poll_interval: Duration,
    pub terminate_grace: Duration,
    pub pipe_drain_grace: Duration,
    pub max_stderr_bytes: u64,
}

impl ProcessLimits {
    fn validate(self) -> Result<Self> {
        if self.poll_interval.is_zero() || self.poll_interval > MAX_POLL_INTERVAL {
            return Err(limit("soak process poll interval must be in 1 ns..=1 s"));
        }
        if self.terminate_grace.is_zero() || self.terminate_grace > MAX_TERMINATE_GRACE {
            return Err(limit("soak process terminate grace must be in 1 ns..=60 s"));
        }
        if self.pipe_drain_grace.is_zero() || self.pipe_drain_grace > MAX_PIPE_DRAIN_GRACE {
            return Err(limit(
                "soak process pipe drain grace must be in 1 ns..=10 s",
            ));
        }
        if self.max_stderr_bytes == 0 || self.max_stderr_bytes > MAX_STDERR_BYTES {
            return Err(limit("soak process stderr bound must be in 1 B..=64 MiB"));
        }
        Ok(self)
    }
}

#[derive(Clone)]
pub struct ProcessExecutorConfig {
    program: PathBuf,
    fixed_arguments: Vec<OsString>,
    inherited_environment: Vec<String>,
    limits: ProcessLimits,
}

impl ProcessExecutorConfig {
    pub fn new(
        program: impl Into<PathBuf>,
        fixed_arguments: Vec<OsString>,
        inherited_environment: Vec<String>,
        limits: ProcessLimits,
    ) -> Result<Self> {
        let program = validate_program(program.into())?;
        validate_arguments(&fixed_arguments)?;
        validate_environment(&inherited_environment)?;
        let limits = limits.validate()?;
        Ok(Self {
            program,
            fixed_arguments,
            inherited_environment,
            limits,
        })
    }

    pub fn program(&self) -> &Path {
        &self.program
    }

    pub fn fixed_arguments(&self) -> &[OsString] {
        &self.fixed_arguments
    }

    pub fn inherited_environment(&self) -> &[String] {
        &self.inherited_environment
    }

    pub const fn limits(&self) -> ProcessLimits {
        self.limits
    }
}

impl fmt::Debug for ProcessExecutorConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProcessExecutorConfig")
            .field("program", &self.program)
            .field("fixed_argument_count", &self.fixed_arguments.len())
            .field("inherited_environment", &self.inherited_environment)
            .field("limits", &self.limits)
            .finish()
    }
}

fn validate_program(program: PathBuf) -> Result<PathBuf> {
    if !program.is_absolute() {
        return Err(invalid("soak worker program path must be absolute"));
    }
    let canonical = fs::canonicalize(&program).map_err(|error| io("resolve soak worker", error))?;
    if canonical != program {
        return Err(invalid(
            "soak worker program path must be canonical and contain no symlink",
        ));
    }
    let metadata =
        fs::symlink_metadata(&program).map_err(|error| io("inspect soak worker program", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.mode() & 0o111 == 0 {
        return Err(invalid(
            "soak worker program must be a real executable regular file",
        ));
    }
    Ok(program)
}

fn validate_arguments(arguments: &[OsString]) -> Result<()> {
    if arguments.len() > MAX_FIXED_ARGUMENTS {
        return Err(limit("soak worker has too many fixed arguments"));
    }
    let mut total = 0_usize;
    for argument in arguments {
        let bytes = argument.as_os_str().as_bytes();
        if bytes.is_empty() || bytes.len() > MAX_ARGUMENT_BYTES {
            return Err(limit(
                "soak worker fixed argument length is outside its bound",
            ));
        }
        total = total
            .checked_add(bytes.len())
            .ok_or_else(|| limit("soak worker fixed argument bytes overflow"))?;
    }
    if total > MAX_TOTAL_ARGUMENT_BYTES {
        return Err(limit("soak worker fixed arguments exceed 64 KiB"));
    }
    Ok(())
}

fn validate_environment(names: &[String]) -> Result<()> {
    if names.len() > MAX_ENVIRONMENT_NAMES {
        return Err(limit("soak worker environment allowlist is too large"));
    }
    for (index, name) in names.iter().enumerate() {
        if name.is_empty()
            || name.len() > MAX_ENVIRONMENT_NAME_BYTES
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
            || name.as_bytes()[0].is_ascii_digit()
            || names[..index].iter().any(|previous| previous == name)
        {
            return Err(invalid(
                "soak worker environment allowlist name is noncanonical or repeated",
            ));
        }
    }
    Ok(())
}
