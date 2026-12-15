//! Preserve uncaught regression inputs while retaining normal fixture cleanup.
use std::path::Path;

pub(super) struct RetainedRoot(Option<tempfile::TempDir>);

impl RetainedRoot {
    pub(super) fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    pub(super) fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for RetainedRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_plain_storage_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}
