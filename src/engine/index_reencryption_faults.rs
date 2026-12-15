//! Explicit per-database hooks for process recovery tests.
//!
//! This module exists only with `fault-injection`; production builds have no
//! controller field, CLI, environment parser, or data-driven activation path.

use cognivium_index_artifact_local::{PublicationFaultController, ReclamationFaultController};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexReencryptionCommitFaultPoint {
    AfterArtifactHandoff,
    AfterWalAppend,
    AfterStateApply,
    AfterActiveHandleInstall,
}

pub type IndexReencryptionCommitFaultController =
    cognivium_testkit::fault::FaultController<IndexReencryptionCommitFaultPoint>;

#[derive(Clone, Default)]
pub struct EncryptedIndexReencryptionFaults {
    publication: PublicationFaultController,
    commit: IndexReencryptionCommitFaultController,
    reclamation: ReclamationFaultController,
}

impl EncryptedIndexReencryptionFaults {
    pub fn publication(&self) -> PublicationFaultController {
        self.publication.clone()
    }

    pub fn commit(&self) -> IndexReencryptionCommitFaultController {
        self.commit.clone()
    }

    pub fn reclamation(&self) -> ReclamationFaultController {
        self.reclamation.clone()
    }
}

impl std::fmt::Debug for EncryptedIndexReencryptionFaults {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedIndexReencryptionFaults")
            .field("controllers", &"[REDACTED]")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_bundle_debug_redacts_controller_state() {
        assert_eq!(
            format!("{:?}", EncryptedIndexReencryptionFaults::default()),
            "EncryptedIndexReencryptionFaults { controllers: \"[REDACTED]\" }"
        );
    }
}
