//! Fixed operation context, allocated only when publication already failed.

use cognivium_common::StableError;

#[derive(Clone, Copy)]
pub(crate) enum PublicationStage {
    CurrentSync,
    CurrentWitnessSync,
    CurrentVerify,
    SealedVerify,
    ReplacementAdmission,
    SegmentCreate,
    SegmentWrite,
    SegmentSync,
    SegmentDirectorySync,
    WitnessCreate,
    WitnessWrite,
    WitnessSync,
    WitnessDirectorySync,
    ControlAdmission,
    ControlEncode,
    SlotCreate,
    SlotWrite,
    SlotSync,
    SlotReplace,
    SlotDirectorySync,
    HeadCreate,
    HeadWrite,
    HeadSync,
    HeadReplace,
    HeadDirectorySync,
    ControlInstall,
    ReplacementActivate,
}

impl PublicationStage {
    const fn label(self) -> &'static str {
        match self {
            Self::CurrentSync => "current.sync",
            Self::CurrentWitnessSync => "current.witness_sync",
            Self::CurrentVerify => "current.verify",
            Self::SealedVerify => "sealed.verify",
            Self::ReplacementAdmission => "replacement.admission",
            Self::SegmentCreate => "segment.create",
            Self::SegmentWrite => "segment.write",
            Self::SegmentSync => "segment.sync",
            Self::SegmentDirectorySync => "segment.directory_sync",
            Self::WitnessCreate => "witness.create",
            Self::WitnessWrite => "witness.write",
            Self::WitnessSync => "witness.sync",
            Self::WitnessDirectorySync => "witness.directory_sync",
            Self::ControlAdmission => "control.admission",
            Self::ControlEncode => "control.encode",
            Self::SlotCreate => "control.slot.create",
            Self::SlotWrite => "control.slot.write",
            Self::SlotSync => "control.slot.sync",
            Self::SlotReplace => "control.slot.replace",
            Self::SlotDirectorySync => "control.slot.directory_sync",
            Self::HeadCreate => "control.head.create",
            Self::HeadWrite => "control.head.write",
            Self::HeadSync => "control.head.sync",
            Self::HeadReplace => "control.head.replace",
            Self::HeadDirectorySync => "control.head.directory_sync",
            Self::ControlInstall => "control.install",
            Self::ReplacementActivate => "replacement.activate",
        }
    }
}

/// Preserve the original routing/retry decision and cause. No clock, I/O,
/// retained observer or successful-path allocation is introduced here.
pub(crate) fn at(stage: PublicationStage) -> impl FnOnce(StableError) -> StableError {
    move |mut error| {
        error.message = format!("stage={}: {}", stage.label(), error.message);
        error
    }
}
