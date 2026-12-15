//! Read-only native waits for this test process's own blocked writer thread.

pub(super) mod sampler;

pub(super) fn native_task_wait(task: &std::path::Path) -> String {
    // No ptrace or product instrumentation. Missing /proc diagnostics never
    // waive the original assertion or extend its observation window.
    let base = std::path::Path::new("/proc").join(task);
    let syscall = std::fs::read_to_string(base.join("syscall"));
    let wchan = std::fs::read_to_string(base.join("wchan"));
    let fd_target = syscall.as_ref().ok().and_then(|text| {
        let mut words = text.split_whitespace();
        let number = words.next()?;
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) || !matches!(number, "74" | "75")
        {
            return None;
        }
        let fd = usize::from_str_radix(words.next()?.trim_start_matches("0x"), 16).ok()?;
        Some(std::fs::read_link(base.join("fd").join(fd.to_string())))
    });
    format!("task={task:?} syscall={syscall:?} wchan={wchan:?} sync_fd={fd_target:?}")
}
