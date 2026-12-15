//! Single-owner bounded root traversal and cumulative physical purge progress.
use cognivium_common::{ResourceBudget, Result};

use crate::ArtifactSweepReport;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtifactSweepProgress {
    /// Observed directory EOF, not an atomic snapshot of concurrent additions.
    pub scan_complete: bool,
    /// All selected candidates finished; not proof that the whole namespace is empty.
    pub complete: bool,
    /// Cumulative busy observations deferred to a later background cycle.
    /// Not a unique live pending gauge; strict oldest sweeps always report zero.
    pub deferred_busy: u32,
    /// Cumulative since this owner began. Consumers must not count it per window.
    pub report: ArtifactSweepReport,
}

/// Retains charged traversal and cleanup state, never namespace locks between
/// calls. The caller supplies each original window budget without per-tree refill.
/// Captured operation accounts cannot be replaced after expiry or sealing.
pub trait ArtifactQuarantineSweep: std::fmt::Debug + Send {
    fn reserved_memory_bytes(&self) -> usize;
    /// Pure observation, including after errors/unwind. Reports only completed
    /// durability barriers; it does not authorize further I/O or clear a fence.
    fn progress(&self) -> ArtifactSweepProgress;
    fn advance(&mut self, budget: &mut ResourceBudget) -> Result<ArtifactSweepProgress>;
}
