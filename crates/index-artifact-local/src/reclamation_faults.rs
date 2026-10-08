//! Per-store test hooks compiled out of ordinary artifact library builds.
use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReclamationFaultPoint {
    ClaimBound,
    BeforeRename,
    Renamed,
    BeforeGenerationsSync,
    GenerationsSynced,
    BeforeQuarantineSync,
    QuarantineSynced,
}

pub type ReclamationFaultController =
    cognivium_testkit::fault::FaultController<ReclamationFaultPoint>;

impl crate::LocalArtifactStore {
    /// Available only in test/fault-injection builds, never driven by an env var.
    pub fn reclamation_faults(&self) -> ReclamationFaultController {
        self.reclamation_faults.clone()
    }

    pub(crate) fn hit_reclamation_fault(&self, point: ReclamationFaultPoint) -> Result<()> {
        self.reclamation_faults.hit(point).map_err(crate::io_error)
    }
}
