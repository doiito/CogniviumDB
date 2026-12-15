use std::process::{Command, ExitStatus};
use std::thread;
use std::time::{Duration, Instant};

#[path = "external_consumer/output.rs"]
mod output;
#[path = "external_consumer/process.rs"]
mod process;
use output::Capture;
use process::ProcessGroup;

#[cfg(test)]
#[path = "external_consumer/tests.rs"]
mod tests;

pub struct BoundedOutput {
    pub status: ExitStatus,
    pub stdout: String,
    pub stderr: String,
}

pub fn run_bounded(
    command: &mut Command,
    label: &str,
    deadline: Duration,
    maximum_output_bytes: usize,
) -> BoundedOutput {
    assert!(
        maximum_output_bytes.checked_add(1).is_some(),
        "invalid output cap"
    );
    let started = Instant::now();
    let expires = started
        .checked_add(deadline)
        .expect("valid consumer deadline");
    let mut child = ProcessGroup::spawn(command).unwrap_or_else(|error| {
        panic!("start {label}: {error}");
    });
    let mut stdout = Capture::new(
        child.inner().stdout.take().expect("owned stdout"),
        maximum_output_bytes,
    )
    .unwrap_or_else(|_| panic!("{label} stdout setup unavailable"));
    let mut stderr = Capture::new(
        child.inner().stderr.take().expect("owned stderr"),
        maximum_output_bytes,
    )
    .unwrap_or_else(|_| panic!("{label} stderr setup unavailable"));
    let result = (|| {
        loop {
            if Instant::now() >= expires {
                return Err("exceeded its bounded deadline");
            }
            // Observe exit before draining: otherwise a parent can close its last
            // pipe between the reads and waitid and look like a leaked descendant.
            let exited = child.exited().map_err(|_| "child state unavailable")?;
            stdout.drain()?;
            stderr.drain()?;
            if Instant::now() >= expires {
                return Err("exceeded its bounded deadline");
            }
            if exited {
                if stdout.eof() && stderr.eof() {
                    return Ok(());
                }
                return Err("descendant retained an output pipe after parent exit");
            }
            thread::sleep(
                Duration::from_millis(10).min(expires.saturating_duration_since(Instant::now())),
            );
        }
    })();
    // The leader remains waitable until the last group signal. Even successful
    // parents cannot leave disconnected build workers running in the background.
    let status = child.retire();
    if let Err(reason) = result {
        panic!(
            "{label} {reason}; elapsed_ms={} stdout_bytes={} stderr_bytes={} cleanup_ok={}",
            started.elapsed().as_millis(),
            stdout.len(),
            stderr.len(),
            status.is_ok()
        );
    }
    let status = status.unwrap_or_else(|_| panic!("{label} process group cleanup unavailable"));
    BoundedOutput {
        status,
        stdout: stdout.into_text(),
        stderr: stderr.into_text(),
    }
}
