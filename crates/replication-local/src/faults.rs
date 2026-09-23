use cognivium_common::Result;
#[cfg(any(test, feature = "fault-injection"))]
use cognivium_common::StableError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    GenerationIntegrityDirectoryCreated,
    GenerationIntegritySidecarCreated,
    GenerationIntegrityScratchLevelWritten,
    GenerationIntegritySidecarWritten,
    GenerationIntegrityPayloadVerified,
    GenerationIntegritySidecarSynced,
    GenerationIntegritySidecarReadback,
    GenerationIntegrityReceiptFrozen,
    GenerationManifestCreated,
    GenerationManifestWritten,
    GenerationManifestSynced,
    GenerationMemberSynced,
    GenerationIntegrityMemberSynced,
    GenerationDirectorySynced,
    GenerationRenamed,
    GenerationsDirectorySynced,
    CurrentNextCreated,
    CurrentNextWritten,
    CurrentNextSynced,
    BeforeCurrentReplace,
    CurrentReplaced,
    RootDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl FaultPoint {
    pub const GENERATION_V2_BUILD: [Self; 8] = [
        Self::GenerationIntegrityDirectoryCreated,
        Self::GenerationIntegritySidecarCreated,
        Self::GenerationIntegrityScratchLevelWritten,
        Self::GenerationIntegritySidecarWritten,
        Self::GenerationIntegrityPayloadVerified,
        Self::GenerationIntegritySidecarSynced,
        Self::GenerationIntegritySidecarReadback,
        Self::GenerationIntegrityReceiptFrozen,
    ];

    pub const GENERATION_PUBLICATION: [Self; 13] = [
        Self::GenerationManifestCreated,
        Self::GenerationManifestWritten,
        Self::GenerationManifestSynced,
        Self::GenerationMemberSynced,
        Self::GenerationDirectorySynced,
        Self::GenerationRenamed,
        Self::GenerationsDirectorySynced,
        Self::CurrentNextCreated,
        Self::CurrentNextWritten,
        Self::CurrentNextSynced,
        Self::BeforeCurrentReplace,
        Self::CurrentReplaced,
        Self::RootDirectorySynced,
    ];

    pub const GENERATION_V2_PUBLICATION: [Self; 14] = [
        Self::GenerationManifestCreated,
        Self::GenerationManifestWritten,
        Self::GenerationManifestSynced,
        Self::GenerationMemberSynced,
        Self::GenerationIntegrityMemberSynced,
        Self::GenerationDirectorySynced,
        Self::GenerationRenamed,
        Self::GenerationsDirectorySynced,
        Self::CurrentNextCreated,
        Self::CurrentNextWritten,
        Self::CurrentNextSynced,
        Self::BeforeCurrentReplace,
        Self::CurrentReplaced,
        Self::RootDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceFaultPoint {
    InitialCreated,
    InitialWritten,
    InitialSynced,
    InitialRenamed,
    InitialRootSynced,
    NextCreated,
    NextWritten,
    NextSynced,
    BeforeReplace,
    Replaced,
    ReplaceRootSynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl SourceFaultPoint {
    pub const INITIAL_PUBLICATION: [Self; 5] = [
        Self::InitialCreated,
        Self::InitialWritten,
        Self::InitialSynced,
        Self::InitialRenamed,
        Self::InitialRootSynced,
    ];

    pub const REPLACE_PUBLICATION: [Self; 6] = [
        Self::NextCreated,
        Self::NextWritten,
        Self::NextSynced,
        Self::BeforeReplace,
        Self::Replaced,
        Self::ReplaceRootSynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type SourceFaultController = cognivium_testkit::fault::FaultController<SourceFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetentionFaultPoint {
    InitialCreated,
    InitialWritten,
    InitialSynced,
    InitialRenamed,
    InitialRootSynced,
    NextCreated,
    NextWritten,
    NextSynced,
    BeforeReplace,
    Replaced,
    ReplaceRootSynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl RetentionFaultPoint {
    pub const INITIAL_PUBLICATION: [Self; 5] = [
        Self::InitialCreated,
        Self::InitialWritten,
        Self::InitialSynced,
        Self::InitialRenamed,
        Self::InitialRootSynced,
    ];

    pub const REPLACE_PUBLICATION: [Self; 6] = [
        Self::NextCreated,
        Self::NextWritten,
        Self::NextSynced,
        Self::BeforeReplace,
        Self::Replaced,
        Self::ReplaceRootSynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type RetentionFaultController = cognivium_testkit::fault::FaultController<RetentionFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReclamationFaultPoint {
    Renamed,
    RenameDirectorySynced,
    Removed,
    RemoveDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl ReclamationFaultPoint {
    pub const PUBLICATION: [Self; 4] = [
        Self::Renamed,
        Self::RenameDirectorySynced,
        Self::Removed,
        Self::RemoveDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type ReclamationFaultController =
    cognivium_testkit::fault::FaultController<ReclamationFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationReclamationFaultPoint {
    Renamed,
    GenerationsDirectorySynced,
    StagingDirectorySynced,
    Removed,
    RemovalDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl GenerationReclamationFaultPoint {
    pub const PUBLICATION: [Self; 5] = [
        Self::Renamed,
        Self::GenerationsDirectorySynced,
        Self::StagingDirectorySynced,
        Self::Removed,
        Self::RemovalDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type GenerationReclamationFaultController =
    cognivium_testkit::fault::FaultController<GenerationReclamationFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScrubFaultPoint {
    CursorNextCreated,
    CursorNextWritten,
    CursorNextSynced,
    BeforeCursorReplace,
    CursorReplaced,
    CursorDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl ScrubFaultPoint {
    pub const CURSOR_PUBLICATION: [Self; 6] = [
        Self::CursorNextCreated,
        Self::CursorNextWritten,
        Self::CursorNextSynced,
        Self::BeforeCursorReplace,
        Self::CursorReplaced,
        Self::CursorDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type ScrubFaultController = cognivium_testkit::fault::FaultController<ScrubFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairWorkspaceFaultPoint {
    InitialDirectoryCreated,
    ControlDirectoryCreated,
    ContractCreated,
    ContractWritten,
    ContractSynced,
    PlanCreated,
    PlanWritten,
    PlanSynced,
    SourceCreated,
    SourceWritten,
    SourceSynced,
    LedgerCreated,
    LedgerWritten,
    LedgerSynced,
    ControlDirectorySynced,
    InitialDirectorySynced,
    WorkspaceRenamed,
    StagingDirectorySynced,
    ObsoleteSlotRemoved,
    SlotRemovalDirectorySynced,
    CandidateLedgerCreated,
    CandidateLedgerWritten,
    CandidateLedgerSynced,
    CandidateDirectorySynced,
    MerkleBasisPayloadDurable,
    MerkleSourceSidecarDurable,
    MerkleRangeBodyWritten,
    MerkleRangePayloadSynced,
    MerkleRangeVerified,
    MerkleFileVerified,
    ManifestNextCreated,
    ManifestNextWritten,
    ManifestNextSynced,
    ManifestInstalled,
    ManifestDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl RepairWorkspaceFaultPoint {
    pub const INITIAL_PUBLICATION: [Self; 18] = [
        Self::InitialDirectoryCreated,
        Self::ControlDirectoryCreated,
        Self::ContractCreated,
        Self::ContractWritten,
        Self::ContractSynced,
        Self::PlanCreated,
        Self::PlanWritten,
        Self::PlanSynced,
        Self::SourceCreated,
        Self::SourceWritten,
        Self::SourceSynced,
        Self::LedgerCreated,
        Self::LedgerWritten,
        Self::LedgerSynced,
        Self::ControlDirectorySynced,
        Self::InitialDirectorySynced,
        Self::WorkspaceRenamed,
        Self::StagingDirectorySynced,
    ];

    pub const PREPARE_PUBLICATION: [Self; 4] = [
        Self::CandidateLedgerCreated,
        Self::CandidateLedgerWritten,
        Self::CandidateLedgerSynced,
        Self::CandidateDirectorySynced,
    ];

    pub const MERKLE_RANGE_EXECUTION: [Self; 6] = [
        Self::MerkleBasisPayloadDurable,
        Self::MerkleSourceSidecarDurable,
        Self::MerkleRangeBodyWritten,
        Self::MerkleRangePayloadSynced,
        Self::MerkleRangeVerified,
        Self::MerkleFileVerified,
    ];

    pub const REPAIR_MANIFEST_PUBLICATION: [Self; 5] = [
        Self::ManifestNextCreated,
        Self::ManifestNextWritten,
        Self::ManifestNextSynced,
        Self::ManifestInstalled,
        Self::ManifestDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type RepairWorkspaceFaultController =
    cognivium_testkit::fault::FaultController<RepairWorkspaceFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairPublicationFaultPoint {
    InitialDirectoryCreated,
    BootstrapCreated,
    BootstrapWritten,
    BootstrapSynced,
    InitialSlotCreated,
    InitialSlotWritten,
    InitialSlotSynced,
    InitialDirectorySynced,
    JournalRenamed,
    StagingDirectorySynced,
    ObsoleteSlotRemoved,
    SlotRemovalDirectorySynced,
    CandidateSlotCreated,
    CandidateSlotWritten,
    CandidateSlotSynced,
    JournalDirectorySynced,
    ControlDirectoryRemoved,
    CandidateDirectorySynced,
    GenerationRenamed,
    GenerationsDirectorySynced,
    CollisionCandidateRemoved,
    CollisionStagingDirectorySynced,
    BeforeCurrentPublish,
    CurrentPublished,
    AuditNextCreated,
    AuditNextWritten,
    AuditNextSynced,
    BeforeAuditReplace,
    AuditReplaced,
    AuditRootSynced,
    AuditReadBack,
    JournalRetired,
    RetirementStagingSynced,
    RetiredMemberRemoved,
    RetirementDirectoryRemoved,
    RetirementDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl RepairPublicationFaultPoint {
    pub const INITIAL_JOURNAL: [Self; 10] = [
        Self::InitialDirectoryCreated,
        Self::BootstrapCreated,
        Self::BootstrapWritten,
        Self::BootstrapSynced,
        Self::InitialSlotCreated,
        Self::InitialSlotWritten,
        Self::InitialSlotSynced,
        Self::InitialDirectorySynced,
        Self::JournalRenamed,
        Self::StagingDirectorySynced,
    ];

    pub const SLOT_PUBLICATION: [Self; 6] = [
        Self::ObsoleteSlotRemoved,
        Self::SlotRemovalDirectorySynced,
        Self::CandidateSlotCreated,
        Self::CandidateSlotWritten,
        Self::CandidateSlotSynced,
        Self::JournalDirectorySynced,
    ];

    pub const FINAL_PUBLICATION: [Self; 8] = [
        Self::ControlDirectoryRemoved,
        Self::CandidateDirectorySynced,
        Self::GenerationRenamed,
        Self::GenerationsDirectorySynced,
        Self::CollisionCandidateRemoved,
        Self::CollisionStagingDirectorySynced,
        Self::BeforeCurrentPublish,
        Self::CurrentPublished,
    ];

    pub const AUDIT_AND_RECLAMATION: [Self; 12] = [
        Self::AuditNextCreated,
        Self::AuditNextWritten,
        Self::AuditNextSynced,
        Self::BeforeAuditReplace,
        Self::AuditReplaced,
        Self::AuditRootSynced,
        Self::AuditReadBack,
        Self::JournalRetired,
        Self::RetirementStagingSynced,
        Self::RetiredMemberRemoved,
        Self::RetirementDirectoryRemoved,
        Self::RetirementDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type RepairPublicationFaultController =
    cognivium_testkit::fault::FaultController<RepairPublicationFaultPoint>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadFaultPoint {
    InitialDirectoryCreated,
    InitialManifestCreated,
    InitialManifestWritten,
    InitialManifestSynced,
    InitialPayloadCreated,
    InitialPayloadSynced,
    InitialLedgerCreated,
    InitialLedgerWritten,
    InitialLedgerSynced,
    InitialLedgerDirectorySynced,
    InitialRenamed,
    InitialDownloadsSynced,
    PagePayloadWritten,
    PagePayloadSynced,
    PageLedgerCreated,
    PageLedgerWritten,
    PageLedgerSynced,
    PageLedgerReplaced,
    PageDirectorySynced,
    FinalPayloadSynced,
    FinalLedgerRemoved,
    FinalStageSynced,
    FinalRenamed,
    FinalPackagesSynced,
    FinalDownloadsSynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl DownloadFaultPoint {
    pub const INITIAL: [Self; 12] = [
        Self::InitialDirectoryCreated,
        Self::InitialManifestCreated,
        Self::InitialManifestWritten,
        Self::InitialManifestSynced,
        Self::InitialPayloadCreated,
        Self::InitialPayloadSynced,
        Self::InitialLedgerCreated,
        Self::InitialLedgerWritten,
        Self::InitialLedgerSynced,
        Self::InitialLedgerDirectorySynced,
        Self::InitialRenamed,
        Self::InitialDownloadsSynced,
    ];
    pub const PAGE: [Self; 7] = [
        Self::PagePayloadWritten,
        Self::PagePayloadSynced,
        Self::PageLedgerCreated,
        Self::PageLedgerWritten,
        Self::PageLedgerSynced,
        Self::PageLedgerReplaced,
        Self::PageDirectorySynced,
    ];
    pub const FINAL: [Self; 6] = [
        Self::FinalPayloadSynced,
        Self::FinalLedgerRemoved,
        Self::FinalStageSynced,
        Self::FinalRenamed,
        Self::FinalPackagesSynced,
        Self::FinalDownloadsSynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type DownloadFaultController = cognivium_testkit::fault::FaultController<DownloadFaultPoint>;

#[derive(Debug, Default)]
pub(crate) struct Hooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: FaultController,
}

impl Hooks {
    pub(crate) fn hit(&self, _point: FaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct SourceHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: SourceFaultController,
}

impl SourceHooks {
    pub(crate) fn hit(&self, _point: SourceFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RetentionHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: RetentionFaultController,
}

impl RetentionHooks {
    pub(crate) fn hit(&self, _point: RetentionFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ReclamationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: ReclamationFaultController,
}

impl ReclamationHooks {
    pub(crate) fn hit(&self, _point: ReclamationFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct GenerationReclamationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: GenerationReclamationFaultController,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ScrubHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: ScrubFaultController,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RepairWorkspaceHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: RepairWorkspaceFaultController,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RepairPublicationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: RepairPublicationFaultController,
}

impl RepairPublicationHooks {
    pub(crate) fn hit(&self, _point: RepairPublicationFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

impl RepairWorkspaceHooks {
    pub(crate) fn hit(&self, _point: RepairWorkspaceFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

impl ScrubHooks {
    pub(crate) fn hit(&self, _point: ScrubFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

impl GenerationReclamationHooks {
    pub(crate) fn hit(&self, _point: GenerationReclamationFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DownloadHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: DownloadFaultController,
}

impl DownloadHooks {
    pub(crate) fn hit(&self, _point: DownloadFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}
