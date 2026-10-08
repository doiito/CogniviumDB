//! Structural openability, not current catalog membership or artifact verification.
use cognivium_common::Result;
use cognivium_types::CommitSeq;

use super::{RetentionGenerationRecord, RetentionLifecycleState, invalid};

/// The only lifecycle roles eligible for artifact opening. This is not wire state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionOpenState {
    Ready,
    Active,
    Retired,
}

impl RetentionOpenState {
    fn lifecycle(self) -> RetentionLifecycleState {
        match self {
            Self::Ready => RetentionLifecycleState::Ready,
            Self::Active => RetentionLifecycleState::Active,
            Self::Retired => RetentionLifecycleState::Retired,
        }
    }
}

impl RetentionGenerationRecord {
    /// Validates this borrowed record without changing lifecycle or allocating
    /// a config clone. The owner must separately revalidate catalog membership
    /// and revision, hold an artifact lease, and verify the actual artifact.
    pub fn validate_for_open(
        &self,
        expected: RetentionOpenState,
        durable_head: CommitSeq,
    ) -> Result<()> {
        if self.state != expected.lifecycle() {
            return Err(invalid(
                "retention candidate lifecycle differs from requested role",
            ));
        }
        super::validate_record(self)?;
        super::validate_bound_artifact(self)?;
        if self.watermark.delta_seq > durable_head
            || self.reclaimed_at.is_some()
            || self.failure_code.is_some()
        {
            return Err(invalid(
                "retention candidate prefix or lifecycle is not openable",
            ));
        }
        match expected {
            RetentionOpenState::Ready => super::validate_ready(self),
            RetentionOpenState::Active | RetentionOpenState::Retired => {
                let activated = self.activated_at.ok_or_else(|| {
                    invalid("retention live candidate has no activation certification")
                })?;
                if activated != self.watermark.delta_seq || activated < self.watermark.base_seq {
                    return Err(invalid(
                        "retention candidate activation and watermark disagree",
                    ));
                }
                let valid_retirement = match expected {
                    RetentionOpenState::Active => self.retired_at.is_none(),
                    RetentionOpenState::Retired => self
                        .retired_at
                        .is_some_and(|retired| retired > activated && retired <= durable_head),
                    RetentionOpenState::Ready => unreachable!(),
                };
                if !valid_retirement {
                    return Err(invalid(
                        "retention candidate retirement certification is invalid",
                    ));
                }
                Ok(())
            }
        }
    }
}
