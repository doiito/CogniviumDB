//! Production builds contain no mutable controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    TemporaryCreated,
    Written,
    FileSynced,
    BeforeRename,
    Renamed,
    DirectorySynced,
    BeforeCacheInstall,
    CacheInstalled,
    TemporaryTruncated,
    RootLockCreated,
    RootLockFileSynced,
    RootLockDirectorySynced,
    AuthorityTemporaryCreated,
    AuthorityTemporaryTruncated,
    AuthorityWritten,
    AuthorityFileSynced,
    AuthorityBeforeRename,
    AuthorityRenamed,
    AuthorityDirectorySynced,
    TenantDirectoryCreated,
    TenantDirectorySynced,
    TenantLockCreated,
    TenantLockFileSynced,
    TenantLockDirectorySynced,
    SeedTemporaryCreated,
    SeedTemporaryTruncated,
    SeedWritten,
    SeedFileSynced,
    SeedBeforeRename,
    SeedRenamed,
    SeedDirectorySynced,
    ReadyCreated,
    ReadyFileSynced,
    ReadyDirectorySynced,
    RegistrationRootSynced,
}
impl FaultPoint {
    pub const ROOT_INITIALIZATION: [Self; 10] = [
        Self::RootLockCreated,
        Self::RootLockFileSynced,
        Self::RootLockDirectorySynced,
        Self::AuthorityTemporaryCreated,
        Self::AuthorityTemporaryTruncated,
        Self::AuthorityWritten,
        Self::AuthorityFileSynced,
        Self::AuthorityBeforeRename,
        Self::AuthorityRenamed,
        Self::AuthorityDirectorySynced,
    ];
    pub const TENANT_INITIALIZATION: [Self; 25] = [
        Self::TenantDirectoryCreated,
        Self::TenantDirectorySynced,
        Self::TenantLockCreated,
        Self::TenantLockFileSynced,
        Self::TenantLockDirectorySynced,
        Self::SeedTemporaryCreated,
        Self::SeedTemporaryTruncated,
        Self::SeedWritten,
        Self::SeedFileSynced,
        Self::SeedBeforeRename,
        Self::SeedRenamed,
        Self::SeedDirectorySynced,
        Self::TemporaryCreated,
        Self::TemporaryTruncated,
        Self::Written,
        Self::FileSynced,
        Self::BeforeRename,
        Self::Renamed,
        Self::DirectorySynced,
        Self::ReadyCreated,
        Self::ReadyFileSynced,
        Self::ReadyDirectorySynced,
        Self::RegistrationRootSynced,
        Self::BeforeCacheInstall,
        Self::CacheInstalled,
    ];
    pub const PUBLICATION: [Self; 8] = [
        Self::TemporaryCreated,
        Self::Written,
        Self::FileSynced,
        Self::BeforeRename,
        Self::Renamed,
        Self::DirectorySynced,
        Self::BeforeCacheInstall,
        Self::CacheInstalled,
    ];
}
#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type FaultController = cognivium_testkit::fault::FaultController<FaultPoint>;
#[derive(Debug, Default)]
pub(super) struct Hooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}
impl Hooks {
    pub fn from_config(_config: &super::DirectoryAnchorConfig) -> Self {
        #[cfg(any(test, feature = "fault-injection"))]
        {
            Self {
                controller: _config.faults.clone().unwrap_or_default(),
            }
        }
        #[cfg(not(any(test, feature = "fault-injection")))]
        {
            Self::default()
        }
    }
    pub fn hit(&self, _point: FaultPoint) -> super::Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|_| super::AnchorError::SourceUnavailable)?;
        Ok(())
    }
}
