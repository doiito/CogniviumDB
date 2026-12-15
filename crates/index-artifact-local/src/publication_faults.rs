//! Per-store publication hooks compiled out of ordinary artifact builds.

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishFailurePoint {
    ScratchWrite,
    ScratchOpen,
    ScratchRemove,
    FileSync,
    TemporaryDirectorySync,
    Rename,
    ParentDirectorySync,
    StagingDirectorySync,
}

pub type PublicationFaultController =
    cognivium_testkit::fault::FaultController<PublishFailurePoint>;

impl crate::LocalArtifactStore {
    /// Available only in test/fault-injection builds, never driven by an env var.
    pub fn publication_faults(&self) -> PublicationFaultController {
        self.publication_faults.clone()
    }
}
