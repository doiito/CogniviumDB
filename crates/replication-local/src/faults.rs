use cognivium_common::Result;
#[cfg(any(test, feature = "fault-injection"))]
use cognivium_common::StableError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    GenerationManifestCreated,
    GenerationManifestWritten,
    GenerationManifestSynced,
    GenerationMemberSynced,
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
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;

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
