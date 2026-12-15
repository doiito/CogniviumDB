use cognivium_testkit::phase::PhaseTimeline;
use std::io::Write;

/// Test-only fixed tags and scalar clocks; no paths, payloads or policy data.
pub(super) struct RestoreTrace {
    role: &'static str,
    checkpoint: bool,
    phases: PhaseTimeline<&'static str, 32>,
}
impl RestoreTrace {
    pub fn new(role: &'static str, checkpoint: bool) -> Self {
        Self {
            role,
            checkpoint,
            phases: PhaseTimeline::new(),
        }
    }
    pub fn mark(&mut self, phase: &'static str) {
        self.outcome(phase, "observed");
    }
    pub fn outcome(&mut self, phase: &'static str, outcome: &'static str) {
        self.phases.capture(phase, || outcome).unwrap();
        let mark = self.phases.marks().last().unwrap();
        let line = format!(
            "security_restore_stage role={} checkpoint={} pid={} phase={} outcome={} elapsed_us={} capture_us={}\n",
            self.role,
            self.checkpoint,
            std::process::id(),
            mark.label,
            mark.snapshot,
            mark.elapsed.as_micros(),
            mark.capture_elapsed.as_micros(),
        );
        assert!(line.len() <= 256);
        std::io::stderr().lock().write_all(line.as_bytes()).unwrap();
    }
}
