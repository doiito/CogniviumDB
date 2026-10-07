//! Per-scratch hooks. Default builds contain no mutable fault controller.
use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    WorkspaceCreated,
    WorkspaceRootSynced,
    OwnerTemporaryCreated,
    OwnerWritten,
    OwnerFileSynced,
    OwnerInstalled,
    OwnerDirectorySynced,
    RunCreated,
    RunWritten,
    RunFileSynced,
    RunVerified,
    BeforeRunRemove,
    RunRemoved,
    BeforeReconcileWorkspaceRemove,
    BeforeReconcileMemberRemove,
    ReconcileMemberRemoved,
    ReconcileMembersSynced,
    BeforeReconcileOwnerRemove,
    ReconcileOwnerRemoved,
    ReconcileEmptyDirectorySynced,
    ReconcileWorkspaceRemoved,
    ReconcileParentSynced,
    ReconcileRootSynced,
}

impl FaultPoint {
    pub const SORT_MUTATIONS: [Self; 13] = [
        Self::WorkspaceCreated,
        Self::WorkspaceRootSynced,
        Self::OwnerTemporaryCreated,
        Self::OwnerWritten,
        Self::OwnerFileSynced,
        Self::OwnerInstalled,
        Self::OwnerDirectorySynced,
        Self::RunCreated,
        Self::RunWritten,
        Self::RunFileSynced,
        Self::RunVerified,
        Self::BeforeRunRemove,
        Self::RunRemoved,
    ];

    pub const RECONCILE_MUTATIONS: [Self; 10] = [
        Self::BeforeReconcileWorkspaceRemove,
        Self::BeforeReconcileMemberRemove,
        Self::ReconcileMemberRemoved,
        Self::ReconcileMembersSynced,
        Self::BeforeReconcileOwnerRemove,
        Self::ReconcileOwnerRemoved,
        Self::ReconcileEmptyDirectorySynced,
        Self::ReconcileWorkspaceRemoved,
        Self::ReconcileParentSynced,
        Self::ReconcileRootSynced,
    ];
}

#[derive(Debug, Default)]
pub(crate) struct Hooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}

impl Hooks {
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
    fn control_is_per_scratch_counted_and_one_shot() {
        let first = Hooks::default();
        let second = Hooks::default();
        first
            .controller
            .arm(FaultPoint::RunCreated, 2, FaultAction::Error)
            .unwrap();
        first.hit(FaultPoint::RunCreated).unwrap();
        second.hit(FaultPoint::RunCreated).unwrap();
        assert!(!first.controller.was_triggered());
        assert!(first.hit(FaultPoint::RunCreated).is_err());
        assert!(first.controller.was_triggered());
        assert!(!second.controller.was_triggered());
        first.hit(FaultPoint::RunCreated).unwrap();
    }
}
