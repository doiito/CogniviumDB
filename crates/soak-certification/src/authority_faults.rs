use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityStateFaultPoint {
    ResetSlotZeroRemoved,
    ResetSlotOneRemoved,
    ResetDirectorySynced,
    TargetRemoved,
    RemovalDirectorySynced,
    SlotCreated,
    SlotWritten,
    SlotSynced,
    SlotReadbackVerified,
    StateDirectorySynced,
}

#[cfg(any(test, feature = "fault-injection"))]
impl AuthorityStateFaultPoint {
    pub const RESET: [Self; 3] = [
        Self::ResetSlotZeroRemoved,
        Self::ResetSlotOneRemoved,
        Self::ResetDirectorySynced,
    ];

    pub const SUCCESSOR: [Self; 7] = [
        Self::TargetRemoved,
        Self::RemovalDirectorySynced,
        Self::SlotCreated,
        Self::SlotWritten,
        Self::SlotSynced,
        Self::SlotReadbackVerified,
        Self::StateDirectorySynced,
    ];

    pub const ALL: [Self; 10] = [
        Self::ResetSlotZeroRemoved,
        Self::ResetSlotOneRemoved,
        Self::ResetDirectorySynced,
        Self::TargetRemoved,
        Self::RemovalDirectorySynced,
        Self::SlotCreated,
        Self::SlotWritten,
        Self::SlotSynced,
        Self::SlotReadbackVerified,
        Self::StateDirectorySynced,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub use cognivium_testkit::fault::FaultAction as AuthorityStateFaultAction;
#[cfg(any(test, feature = "fault-injection"))]
pub type AuthorityStateFaultController =
    cognivium_testkit::fault::FaultController<AuthorityStateFaultPoint>;

#[derive(Debug, Default)]
pub(crate) struct AuthorityStateHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) controller: AuthorityStateFaultController,
}

impl AuthorityStateHooks {
    pub(crate) fn hit(&self, _point: AuthorityStateFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller
            .hit(_point)
            .map_err(|error| crate::error::io("inject soak authority state fault", error))?;
        Ok(())
    }
}
