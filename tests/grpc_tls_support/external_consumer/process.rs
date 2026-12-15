use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid};
use std::io;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};

pub(super) struct ProcessGroup {
    child: Option<Child>,
    group: Pid,
}

impl ProcessGroup {
    pub(super) fn spawn(command: &mut Command) -> io::Result<Self> {
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let group = Pid::from_raw(i32::try_from(child.id()).expect("child PID fits pid_t"))
            .expect("child PID is nonzero");
        Ok(Self {
            child: Some(child),
            group,
        })
    }

    pub(super) fn inner(&mut self) -> &mut Child {
        self.child.as_mut().expect("process group remains owned")
    }

    pub(super) fn exited(&self) -> io::Result<bool> {
        // Keep the leader unreaped, even after exit, until group cleanup. Its
        // numeric PID/PGID cannot then be recycled into another process group.
        waitid(
            WaitId::Pid(self.group),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        )
        .map(|status| status.is_some())
        .map_err(io::Error::from)
    }

    pub(super) fn retire(&mut self) -> io::Result<ExitStatus> {
        let signal = kill_process_group(self.group, Signal::KILL);
        let status = self.inner().wait()?;
        self.child.take();
        match signal {
            Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(status),
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = kill_process_group(self.group, Signal::KILL);
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
