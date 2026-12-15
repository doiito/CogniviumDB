use super::*;
use rustix::fd::OwnedFd;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::process::Stdio;

fn command(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(script)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

struct Descendant(Option<OwnedFd>);
impl Drop for Descendant {
    fn drop(&mut self) {
        if let Some(pidfd) = &self.0 {
            let _ = pidfd_send_signal(pidfd, Signal::KILL);
        }
    }
}
fn start_time(stat: &str) -> &str {
    stat.rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .nth(19)
        .unwrap()
}
fn descendant(path: &Path) -> (Descendant, u32, String) {
    let stat = fs::read_to_string(path).expect("fixture descendant must have started");
    let pid: u32 = stat.split_whitespace().next().unwrap().parse().unwrap();
    let start = start_time(&stat).to_owned();
    let pidfd = match pidfd_open(
        Pid::from_raw(i32::try_from(pid).unwrap()).unwrap(),
        PidfdFlags::empty(),
    ) {
        Ok(fd) => Some(fd),
        Err(rustix::io::Errno::SRCH) => None,
        Err(error) => panic!("open descendant pidfd: {error}"),
    };
    // Bind cleanup to the original task; never signal a recycled numeric PID.
    let same_task = fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|stat| start_time(&stat) == start);
    (Descendant(pidfd.filter(|_| same_task)), pid, start)
}
fn stopped(pid: u32, start: &str) -> bool {
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        let running = match fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(stat) => {
                start_time(&stat) == start
                    && !matches!(stat.rsplit_once(") ").unwrap().1.as_bytes()[0], b'Z' | b'X')
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => panic!("read descendant state: {error}"),
        };
        if !running {
            return true;
        }
        if Instant::now() >= until {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn bounded_external_consumer_preserves_nonzero_status_and_both_outputs() {
    let output = run_bounded(
        &mut command("printf done; printf warning >&2; exit 7"),
        "nonzero fixture",
        Duration::from_secs(2),
        64,
    );
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(output.stdout, "done");
    assert_eq!(output.stderr, "warning");
}

#[test]
fn bounded_external_consumer_output_exact_and_one_short_are_enforced_without_secret_echo() {
    let secret = "do-not-echo-this-untrusted-child-output".repeat(8);
    let script = format!("printf '%s' '{secret}'");
    let exact = run_bounded(
        &mut command(&script),
        "exact fixture",
        Duration::from_secs(2),
        secret.len(),
    );
    assert!(exact.status.success());
    assert_eq!(exact.stdout, secret);
    let error = catch_unwind(AssertUnwindSafe(|| {
        run_bounded(
            &mut command(&script),
            "short fixture",
            Duration::from_secs(2),
            secret.len() - 1,
        )
    }))
    .err()
    .unwrap();
    let message = error
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| error.downcast_ref::<&str>().copied())
        .unwrap();
    assert!(!message.contains(&secret));
}

#[test]
fn bounded_external_consumer_timeout_retires_actual_descendant() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("descendant.pid");
    let mut cmd = command(
        "sleep 60 </dev/null >/dev/null 2>&1 & IFS= read -r stat < /proc/\"$!\"/stat; printf '%s\\n' \"$stat\" > \"$1\"; wait",
    );
    cmd.arg("fixture").arg(&path);
    assert!(
        catch_unwind(AssertUnwindSafe(|| run_bounded(
            &mut cmd,
            "timeout fixture",
            Duration::from_secs(2),
            64
        )))
        .is_err()
    );
    let (_cleanup, pid, start) = descendant(&path);
    assert!(
        stopped(pid, &start),
        "timeout left its actual descendant running"
    );
}

#[test]
fn bounded_external_consumer_parent_exit_also_retires_disconnected_descendant() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("descendant.pid");
    let mut cmd = command(
        "sleep 60 </dev/null >/dev/null 2>&1 & IFS= read -r stat < /proc/\"$!\"/stat; printf '%s\\n' \"$stat\" > \"$1\"; exit 0",
    );
    cmd.arg("fixture").arg(&path);
    assert!(
        run_bounded(&mut cmd, "exit fixture", Duration::from_secs(2), 64)
            .status
            .success()
    );
    let (_cleanup, pid, start) = descendant(&path);
    assert!(
        stopped(pid, &start),
        "normal parent exit left a disconnected descendant running"
    );
}

#[test]
fn bounded_external_consumer_parent_exit_with_inherited_pipe_fails_without_waiting_for_eof() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("descendant.pid");
    let mut cmd = command(
        "sleep 60 & IFS= read -r stat < /proc/\"$!\"/stat; printf '%s\\n' \"$stat\" > \"$1\"; exit 0",
    );
    cmd.arg("fixture").arg(&path);
    let error = catch_unwind(AssertUnwindSafe(|| {
        run_bounded(
            &mut cmd,
            "inherited-pipe fixture",
            Duration::from_secs(2),
            64,
        )
    }))
    .err()
    .unwrap();
    let (_cleanup, pid, start) = descendant(&path);
    assert!(stopped(pid, &start));
    let message = error.downcast_ref::<String>().unwrap();
    assert!(
        message.contains("descendant retained an output pipe"),
        "{message}"
    );
    assert!(message.contains("cleanup_ok=true"), "{message}");
}

#[test]
fn bounded_external_consumer_output_error_also_retires_actual_descendant() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("descendant.pid");
    let mut cmd = command(
        "sleep 60 </dev/null >/dev/null 2>&1 & IFS= read -r stat < /proc/\"$!\"/stat; printf '%s\\n' \"$stat\" > \"$1\"; printf 'untrusted-secret'; wait",
    );
    cmd.arg("fixture").arg(&path);
    let error = catch_unwind(AssertUnwindSafe(|| {
        run_bounded(&mut cmd, "output-error fixture", Duration::from_secs(2), 4)
    }))
    .err()
    .unwrap();
    let (_cleanup, pid, start) = descendant(&path);
    assert!(stopped(pid, &start));
    let message = error.downcast_ref::<String>().unwrap();
    assert!(message.contains("output byte boundary exceeded"));
    assert!(!message.contains("untrusted-secret"));
    assert!(message.contains("stdout_bytes=5"));
}

#[test]
fn bounded_external_consumer_unwind_retires_owned_group_without_reaping_it_early() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("descendant.pid");
    let mut cmd = command(
        "sleep 60 </dev/null >/dev/null 2>&1 & IFS= read -r stat < /proc/\"$!\"/stat; printf '%s\\n' \"$stat\" > \"$1\"; wait",
    );
    cmd.arg("fixture").arg(&path);
    let error = catch_unwind(AssertUnwindSafe(|| {
        let guard = ProcessGroup::spawn(&mut cmd).unwrap();
        let until = Instant::now() + Duration::from_secs(2);
        while !path.exists() {
            assert!(Instant::now() < until, "fixture child startup deadline");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!guard.exited().unwrap());
        panic!("forced consumer unwind");
    }))
    .err()
    .unwrap();
    assert_eq!(
        error.downcast_ref::<&str>(),
        Some(&"forced consumer unwind")
    );
    let (_cleanup, pid, start) = descendant(&path);
    assert!(stopped(pid, &start));
}
