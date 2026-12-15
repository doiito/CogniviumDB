//! Keep real inputs when a previously ordinary fixture unexpectedly panics.
pub(crate) struct FailureRoot(Option<tempfile::TempDir>);

impl FailureRoot {
    pub(crate) fn new(root: tempfile::TempDir) -> Self {
        Self(Some(root))
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        self.0.as_ref().expect("live test root").path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        if let Some(root) = self.0.take() {
            eprintln!("FAILED_ENCRYPTED_LOCAL_ROOT={}", root.keep().display());
        }
    }
}
