use std::{
    fmt::Debug,
    io::{self, Write},
    thread::{self, JoinHandle},
};

/// Releases this test's pause/cancellation before joining a worker on early exit.
pub(super) struct ScopedWorker<T: Debug, F: FnOnce()> {
    worker: Option<JoinHandle<T>>,
    cleanup: Option<F>,
    label: &'static str,
}

impl<T: Debug, F: FnOnce()> ScopedWorker<T, F> {
    pub(super) fn new(worker: JoinHandle<T>, cleanup: F, label: &'static str) -> Self {
        Self {
            worker: Some(worker),
            cleanup: Some(cleanup),
            label,
        }
    }

    pub(super) fn join(mut self) -> thread::Result<T> {
        self.worker.take().expect("worker joined once").join()
    }
}

impl<T: Debug, F: FnOnce()> Drop for ScopedWorker<T, F> {
    fn drop(&mut self) {
        let Some(worker) = self.worker.take() else {
            return;
        };
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
        let outcome = worker.join();
        let _ = writeln!(
            io::stderr().lock(),
            "checkpoint_worker_cleanup label={} result={outcome:?}",
            self.label,
        );
    }
}
