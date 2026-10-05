use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cognivium_common::Result;
use cognivium_soak_certification::{AttemptProcessFacts, StderrEvidence, WindowRequest};
use rustix::io::Errno;
use rustix::process::{Pid, Signal, kill_process_group};

use crate::capture::{StderrCapture, StdoutCapture, set_nonblocking};
use crate::config::ProcessExecutorConfig;
use crate::error::{invalid, io, limit};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunFailureKind {
    Clock,
    Spawn,
    Wait,
    Timeout,
}

#[derive(Debug)]
pub(crate) enum WorkerRun {
    Failed {
        kind: RunFailureKind,
        facts: AttemptProcessFacts,
    },
    Exited(Box<ExitObservation>),
}

#[derive(Debug)]
pub(crate) struct ExitObservation {
    pub(crate) facts: AttemptProcessFacts,
    pub(crate) stdout: StdoutCapture,
    pub(crate) stderr_limit_exceeded: bool,
    pub(crate) pipe_read_failed: bool,
    pub(crate) drain_timed_out: bool,
}

#[derive(Debug, Clone, Copy)]
struct TimeAnchor {
    wall_unix_ms: u64,
    started: Instant,
    deadline: Instant,
}

impl TimeAnchor {
    fn new(request: &WindowRequest) -> Result<Option<Self>> {
        let wall_unix_ms = unix_time_ms()?;
        if wall_unix_ms < request.issued_unix_ms {
            return Err(invalid(
                "soak supervisor clock precedes the durable request issue time",
            ));
        }
        if wall_unix_ms >= request.deadline_unix_ms {
            return Ok(None);
        }
        let remaining_ms = request
            .deadline_unix_ms
            .checked_sub(wall_unix_ms)
            .ok_or_else(|| invalid("soak request deadline precedes current time"))?;
        let started = Instant::now();
        let deadline = started
            .checked_add(Duration::from_millis(remaining_ms))
            .ok_or_else(|| limit("soak monotonic deadline overflows"))?;
        Ok(Some(Self {
            wall_unix_ms,
            started,
            deadline,
        }))
    }

    fn unix_ms_at(self, instant: Instant) -> Result<u64> {
        let elapsed = instant.saturating_duration_since(self.started).as_millis();
        let elapsed = u64::try_from(elapsed)
            .map_err(|_| limit("soak process elapsed milliseconds exceed u64"))?;
        self.wall_unix_ms
            .checked_add(elapsed)
            .ok_or_else(|| limit("soak process finish time overflows"))
    }
}

pub(crate) fn run_worker(
    config: &ProcessExecutorConfig,
    request_path: &Path,
    request: &WindowRequest,
) -> Result<WorkerRun> {
    let anchor = match TimeAnchor::new(request) {
        Ok(Some(anchor)) => anchor,
        Ok(None) => {
            return Ok(WorkerRun::Failed {
                kind: RunFailureKind::Timeout,
                facts: AttemptProcessFacts::deadline_elapsed(request),
            });
        }
        Err(_) => {
            return Ok(WorkerRun::Failed {
                kind: RunFailureKind::Clock,
                facts: AttemptProcessFacts::not_started(request),
            });
        }
    };

    let mut command = Command::new(config.program());
    command
        .args(config.fixed_arguments())
        .arg("--soak-request")
        .arg(request_path)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    for name in config.inherited_environment() {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => {
            return Ok(WorkerRun::Failed {
                kind: RunFailureKind::Spawn,
                facts: pre_spawn_facts(request, anchor)?,
            });
        }
    };
    let Some(mut stdout) = child.stdout.take() else {
        return abort_after_setup_failure(child, request, anchor);
    };
    let Some(mut stderr) = child.stderr.take() else {
        return abort_after_setup_failure(child, request, anchor);
    };
    if set_nonblocking(&stdout).is_err() || set_nonblocking(&stderr).is_err() {
        return abort_after_setup_failure(child, request, anchor);
    }

    let limits = config.limits();
    let mut stdout_capture = StdoutCapture::new();
    let mut stderr_capture = StderrCapture::new(limits.max_stderr_bytes);
    let mut status = None;
    let mut wait_failed = false;
    let mut timed_out = false;
    let mut termination_started = None;
    let mut kill_sent = false;
    let mut exited_at = None;
    let mut drain_timed_out = false;

    loop {
        stdout_capture.drain(&mut stdout);
        stderr_capture.drain(&mut stderr);
        let output_exceeded = stdout_capture.limit_exceeded() || stderr_capture.limit_exceeded();

        if status.is_none() {
            match child.try_wait() {
                Ok(Some(value)) => {
                    status = Some(value);
                    exited_at = Some(Instant::now());
                }
                Ok(None) => {}
                Err(_) => {
                    wait_failed = true;
                }
            }
        }

        let now = Instant::now();
        if now >= anchor.deadline {
            timed_out = true;
        }
        if (timed_out || wait_failed || output_exceeded)
            && status.is_none()
            && termination_started.is_none()
        {
            if signal_group(&child, Signal::TERM).is_err() {
                wait_failed = true;
            }
            termination_started = Some(now);
        }
        if let Some(started) = termination_started
            && status.is_none()
            && !kill_sent
            && now.saturating_duration_since(started) >= limits.terminate_grace
        {
            if signal_group(&child, Signal::KILL).is_err() {
                wait_failed = true;
                let _ = child.kill();
            }
            kill_sent = true;
        }

        if status.is_some() && stdout_capture.eof() && stderr_capture.eof() {
            break;
        }
        if let Some(exited) = exited_at
            && now.saturating_duration_since(exited) >= limits.pipe_drain_grace
        {
            let _ = signal_group(&child, Signal::KILL);
            drain_timed_out = true;
            break;
        }
        thread::sleep(limits.poll_interval);
    }

    let status = match child.wait() {
        Ok(value) => status.unwrap_or(value),
        Err(_) => {
            wait_failed = true;
            status
                .ok_or_else(|| io("wait for soak worker", std::io::Error::other("wait failed")))?
        }
    };
    let finished = Instant::now();
    timed_out |= finished >= anchor.deadline;
    let stderr = stderr_capture.evidence()?;
    let facts = process_facts(anchor, finished, status, timed_out, stderr)?;
    if timed_out {
        return Ok(WorkerRun::Failed {
            kind: RunFailureKind::Timeout,
            facts,
        });
    }
    if wait_failed {
        return Ok(WorkerRun::Failed {
            kind: RunFailureKind::Wait,
            facts,
        });
    }
    Ok(WorkerRun::Exited(Box::new(ExitObservation {
        facts,
        stderr_limit_exceeded: stderr_capture.limit_exceeded(),
        pipe_read_failed: stdout_capture.read_failed() || stderr_capture.read_failed(),
        drain_timed_out,
        stdout: stdout_capture,
    })))
}

fn abort_after_setup_failure(
    mut child: Child,
    request: &WindowRequest,
    anchor: TimeAnchor,
) -> Result<WorkerRun> {
    let _ = signal_group(&child, Signal::KILL);
    let _ = child.kill();
    let status = child
        .wait()
        .map_err(|error| io("reap soak worker", error))?;
    let finished = Instant::now();
    let timed_out = finished >= anchor.deadline;
    let facts = process_facts(anchor, finished, status, timed_out, StderrEvidence::empty())?;
    Ok(WorkerRun::Failed {
        kind: if timed_out {
            RunFailureKind::Timeout
        } else {
            RunFailureKind::Wait
        },
        facts: if timed_out {
            facts
        } else if facts.started_unix_ms() < request.issued_unix_ms {
            AttemptProcessFacts::not_started(request)
        } else {
            facts
        },
    })
}

fn pre_spawn_facts(request: &WindowRequest, anchor: TimeAnchor) -> Result<AttemptProcessFacts> {
    let observed = anchor
        .unix_ms_at(Instant::now())?
        .min(request.deadline_unix_ms);
    AttemptProcessFacts::new(
        anchor.wall_unix_ms,
        observed.max(anchor.wall_unix_ms),
        None,
        None,
        false,
        StderrEvidence::empty(),
    )
}

fn process_facts(
    anchor: TimeAnchor,
    finished: Instant,
    status: ExitStatus,
    timed_out: bool,
    stderr: StderrEvidence,
) -> Result<AttemptProcessFacts> {
    AttemptProcessFacts::new(
        anchor.wall_unix_ms,
        anchor.unix_ms_at(finished)?,
        status.code(),
        status.signal(),
        timed_out,
        stderr,
    )
}

fn signal_group(child: &Child, signal: Signal) -> std::io::Result<()> {
    match kill_process_group(Pid::from_child(child), signal) {
        Ok(()) | Err(Errno::SRCH) => Ok(()),
        Err(error) => Err(std::io::Error::from_raw_os_error(error.raw_os_error())),
    }
}

fn unix_time_ms() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("soak supervisor clock precedes the Unix epoch"))?;
    u64::try_from(elapsed.as_millis())
        .map_err(|_| limit("soak supervisor Unix milliseconds exceed u64"))
}
