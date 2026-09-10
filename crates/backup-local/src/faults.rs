use cognivium_common::Result;
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    RootCreated,
    DirectoryCreated,
    FileCreated,
    FileCopied,
    FileSynced,
    FileVerified,
    Validated,
    DirectorySynced,
    RootPrepared,
    ParentPrepared,
    ManifestCreated,
    ManifestWritten,
    ManifestSynced,
    ManifestRenamed,
    RootSynced,
    ParentSynced,
}
#[cfg(any(test, feature = "fault-injection"))]
impl FaultPoint {
    pub const REPEATABLE: [Self; 6] = [
        Self::DirectoryCreated,
        Self::FileCreated,
        Self::FileCopied,
        Self::FileSynced,
        Self::FileVerified,
        Self::DirectorySynced,
    ];
    pub const ALL: [Self; 16] = [
        Self::RootCreated,
        Self::DirectoryCreated,
        Self::FileCreated,
        Self::FileCopied,
        Self::FileSynced,
        Self::FileVerified,
        Self::Validated,
        Self::DirectorySynced,
        Self::RootPrepared,
        Self::ParentPrepared,
        Self::ManifestCreated,
        Self::ManifestWritten,
        Self::ManifestSynced,
        Self::ManifestRenamed,
        Self::RootSynced,
        Self::ParentSynced,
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
    pub fn hit(&self, _point: FaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(_point).map_err(crate::io_error)?;
        Ok(())
    }
}
