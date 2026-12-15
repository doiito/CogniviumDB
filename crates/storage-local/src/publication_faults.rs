//! Per-instance hooks. Default builds contain no mutable fault controller.
use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    ManifestCreated,
    ManifestWritten,
    BeforeFileSync,
    FileSynced,
    BeforeReplace,
    ManifestReplaced,
    DirectorySynced,
    BeforeInstall,
    Installed,
    OpenFileSync,
    OpenDirectorySync,
    EncryptedRunPrepared,
    EncryptedReencryptionPrepared,
    EncryptedHistoryPrepared,
    EncryptedHistoryHeadFileSynced,
    EncryptedHistoryHeadReplaced,
    EncryptedRunDiscarded,
    EncryptedCompactionSlotFileSynced,
    EncryptedCompactionSlotReplaced,
    EncryptedCompactionSlotDirectorySynced,
    EncryptedCompactionHeadFileSynced,
    EncryptedCompactionHeadReplaced,
    EncryptedCompactionHeadDirectorySynced,
    EncryptedReclaimSlotFileSynced,
    EncryptedReclaimSlotReplaced,
    EncryptedReclaimSlotDirectorySynced,
    EncryptedReclaimHeadFileSynced,
    EncryptedReclaimHeadReplaced,
    EncryptedReclaimHeadDirectorySynced,
    EncryptedReclaimIntentPublished,
    EncryptedReclaimMoved,
    EncryptedReclaimMoveDirectorySynced,
    EncryptedReclaimQuarantined,
    EncryptedReclaimPurged,
    EncryptedReclaimDeleteDirectorySynced,
    EncryptedReclaimAcknowledged,
}

#[derive(Debug, Default)]
pub(crate) struct PublicationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}

impl PublicationHooks {
    #[inline]
    pub fn hit(&self, _point: FaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(_point).map_err(|error| {
            cognivium_common::StableError::new("INJECTED_IO_ERROR", error.to_string())
        })?;
        Ok(())
    }
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publication_fault_control_is_per_instance_counted_and_one_shot() {
        let first = PublicationHooks::default();
        let second = PublicationHooks::default();
        assert!(
            first
                .controller
                .arm(FaultPoint::BeforeReplace, 0, FaultAction::Error)
                .is_err()
        );
        first
            .controller
            .arm(FaultPoint::BeforeReplace, 2, FaultAction::Error)
            .unwrap();
        assert!(
            first
                .controller
                .arm(FaultPoint::Installed, 1, FaultAction::Error)
                .is_err()
        );
        second.hit(FaultPoint::BeforeReplace).unwrap();
        first.hit(FaultPoint::Installed).unwrap();
        first.hit(FaultPoint::BeforeReplace).unwrap();
        assert!(!first.controller.was_triggered());
        assert!(first.hit(FaultPoint::BeforeReplace).is_err());
        assert!(first.controller.was_triggered());
        assert!(!second.controller.was_triggered());
        first.hit(FaultPoint::BeforeReplace).unwrap();
        first
            .controller
            .arm(FaultPoint::Installed, 1, FaultAction::Error)
            .unwrap();
        assert!(!first.controller.was_triggered());
        assert!(first.hit(FaultPoint::Installed).is_err());
    }
}
