//! Opt-in test-only correlation; not part of product telemetry or budget receipts.
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use cognivium_common::Deadline;

#[derive(Debug)]
pub(crate) struct TestStageTrace {
    enabled: bool,
    case: &'static str,
    variant: &'static str,
    root: PathBuf,
    started: Instant,
}

impl TestStageTrace {
    pub(crate) fn new(case: &'static str, variant: &'static str, root: &Path) -> Self {
        Self {
            enabled: std::env::var_os("COGNIVIUM_RETENTION_STAGE_TRACE")
                .is_some_and(|value| value == "1"),
            case,
            variant,
            root: root.to_path_buf(),
            started: Instant::now(),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn event(
        &self,
        stage: &'static str,
        deadline: Option<Deadline>,
        source_calls: usize,
        error: Option<&str>,
    ) {
        if !self.enabled {
            return;
        }
        let thread = std::thread::current();
        let event = serde_json::json!({
            "case": self.case,
            "variant": self.variant,
            "root": self.root,
            "pid": std::process::id(),
            "thread": thread.name(),
            "stage": stage,
            "unix_ns": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos().to_string(),
            "elapsed_us": self.started.elapsed().as_micros(),
            "remaining_us": deadline.map(|value| value.remaining().as_micros()),
            "source_calls": source_calls,
            "error": error,
        });
        eprintln!("RETENTION_TEST_STAGE {event}");
    }
}
