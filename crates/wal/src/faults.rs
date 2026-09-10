use cognivium_common::Result;
#[cfg(any(test, feature = "fault-injection"))]
use cognivium_common::StableError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    AppendBegin,
    HeaderPartial,
    HeaderWritten,
    PayloadPartial,
    PayloadWritten,
    FrameWritten,
    BeforeDataSync,
    DataSynced,
    BeforeInstall,
    Installed,
    RotationRead,
    RotationFileSynced,
    NextFileCreated,
    NextFileSynced,
    NextDirectorySynced,
    ManifestCreated,
    ManifestWritten,
    ManifestFileSynced,
    BeforeReplace,
    ManifestReplaced,
    ManifestDirectorySynced,
    RotationBeforeInstall,
    RotationInstalled,
    InitialFileCreated,
    InitialFileSynced,
    InitialDirectorySynced,
    OpenCurrentSync,
    OpenManifestSync,
    OpenDirectorySync,
    OpenParentSync,
    BeforeTruncate,
    Truncated,
    TruncateSynced,
    RetentionBegin,
    RetentionCurrentSynced,
    RetentionNextFileCreated,
    RetentionNextFileSynced,
    RetentionDirectorySynced,
    RetentionBeforeInstall,
    RetentionInstalled,
}

#[cfg(any(test, feature = "fault-injection"))]
impl FaultPoint {
    pub const RETENTION: [Self; 14] = [
        Self::RetentionBegin,
        Self::RetentionCurrentSynced,
        Self::RetentionNextFileCreated,
        Self::RetentionNextFileSynced,
        Self::RetentionDirectorySynced,
        Self::ManifestCreated,
        Self::ManifestWritten,
        Self::ManifestFileSynced,
        Self::BeforeReplace,
        Self::ManifestReplaced,
        Self::ManifestDirectorySynced,
        Self::RetentionBeforeInstall,
        Self::RetentionInstalled,
        Self::BeforeDataSync,
    ];
    pub const APPEND: [Self; 10] = [
        Self::AppendBegin,
        Self::HeaderPartial,
        Self::HeaderWritten,
        Self::PayloadPartial,
        Self::PayloadWritten,
        Self::FrameWritten,
        Self::BeforeDataSync,
        Self::DataSynced,
        Self::BeforeInstall,
        Self::Installed,
    ];
    pub const ROTATION: [Self; 13] = [
        Self::RotationRead,
        Self::RotationFileSynced,
        Self::NextFileCreated,
        Self::NextFileSynced,
        Self::NextDirectorySynced,
        Self::ManifestCreated,
        Self::ManifestWritten,
        Self::ManifestFileSynced,
        Self::BeforeReplace,
        Self::ManifestReplaced,
        Self::ManifestDirectorySynced,
        Self::RotationBeforeInstall,
        Self::RotationInstalled,
    ];
    pub const INITIALIZATION: [Self; 9] = [
        Self::InitialFileCreated,
        Self::InitialFileSynced,
        Self::InitialDirectorySynced,
        Self::ManifestCreated,
        Self::ManifestWritten,
        Self::ManifestFileSynced,
        Self::BeforeReplace,
        Self::ManifestReplaced,
        Self::ManifestDirectorySynced,
    ];
    pub const RECOVERY: [Self; 7] = [
        Self::OpenCurrentSync,
        Self::OpenManifestSync,
        Self::OpenDirectorySync,
        Self::OpenParentSync,
        Self::BeforeTruncate,
        Self::Truncated,
        Self::TruncateSynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;

#[derive(Debug, Default)]
pub(crate) struct Hooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}

impl Hooks {
    #[inline]
    pub(crate) fn hit(&self, _point: FaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| StableError::new("INJECTED_IO_ERROR", error.to_string()))?;
        Ok(())
    }
}
