//! Sticky recovery fencing for externally serialized durable pointer publication.
//! This is not an I/O transaction or a substitute for the caller's publication lock.
use crate::{Result, StableError};
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum PublicationPhase {
    PointerReplace = 1,
    DirectorySync = 2,
    MemoryInstall = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RecoveryStatus {
    pub recovery_required: bool,
    pub first_failed_phase: Option<PublicationPhase>,
}

#[derive(Debug, Default)]
pub struct RecoveryFence {
    first_failure: AtomicU8,
}

impl RecoveryFence {
    pub fn is_healthy(&self) -> bool {
        self.first_failure.load(Ordering::Acquire) == 0
    }

    pub fn status(&self) -> RecoveryStatus {
        let phase = match self.first_failure.load(Ordering::Acquire) {
            0 => None,
            1 => Some(PublicationPhase::PointerReplace),
            2 => Some(PublicationPhase::DirectorySync),
            3 => Some(PublicationPhase::MemoryInstall),
            _ => unreachable!("only typed publication phases can be stored"),
        };
        RecoveryStatus {
            recovery_required: phase.is_some(),
            first_failed_phase: phase,
        }
    }

    /// Must be held across pointer replacement, directory sync AND memory install.
    pub fn begin(&self) -> Result<PublicationAttempt<'_>> {
        if !self.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "publication outcome requires recovery before further mutation",
            ));
        }
        Ok(PublicationAttempt {
            fence: self,
            phase: PublicationPhase::PointerReplace,
            complete: false,
        })
    }
}

#[derive(Debug)]
#[must_use = "dropping an unfinished publication fences future mutations"]
pub struct PublicationAttempt<'a> {
    fence: &'a RecoveryFence,
    phase: PublicationPhase,
    complete: bool,
}

impl PublicationAttempt<'_> {
    pub fn directory_sync(&mut self) {
        assert_eq!(
            self.phase,
            PublicationPhase::PointerReplace,
            "publication phase order"
        );
        self.phase = PublicationPhase::DirectorySync;
    }
    pub fn memory_install(&mut self) {
        assert_eq!(
            self.phase,
            PublicationPhase::DirectorySync,
            "publication phase order"
        );
        self.phase = PublicationPhase::MemoryInstall;
    }
    /// Only a fully installed publication can complete. Never clears an old fence.
    pub fn complete(mut self) {
        assert_eq!(
            self.phase,
            PublicationPhase::MemoryInstall,
            "publication must install before completing"
        );
        self.complete = true;
    }
}

impl Drop for PublicationAttempt<'_> {
    fn drop(&mut self) {
        if !self.complete {
            let _ = self.fence.first_failure.compare_exchange(
                0,
                self.phase as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incomplete_attempts_fence_at_every_phase_and_never_reset() {
        for phase in [
            PublicationPhase::PointerReplace,
            PublicationPhase::DirectorySync,
            PublicationPhase::MemoryInstall,
        ] {
            let fence = RecoveryFence::default();
            let mut attempt = fence.begin().unwrap();
            if phase != PublicationPhase::PointerReplace {
                attempt.directory_sync();
            }
            if phase == PublicationPhase::MemoryInstall {
                attempt.memory_install();
            }
            drop(attempt);
            assert_eq!(fence.status().first_failed_phase, Some(phase));
            assert_eq!(fence.begin().unwrap_err().code, "RECOVERY_REQUIRED");
        }
    }
    #[test]
    fn successful_install_and_pre_replace_failure_do_not_fence() {
        let fence = RecoveryFence::default();
        for _ in 0..10 {
            let mut attempt = fence.begin().unwrap();
            attempt.directory_sync();
            attempt.memory_install();
            attempt.complete();
            assert!(fence.is_healthy());
        }
        assert_eq!(fence.status().first_failed_phase, None);
    }
    #[test]
    fn unwind_and_invalid_phase_cannot_silently_drop_publication() {
        let fence = RecoveryFence::default();
        assert!(
            std::panic::catch_unwind(|| {
                let mut attempt = fence.begin().unwrap();
                attempt.directory_sync();
                panic!("simulated sync unwind");
            })
            .is_err()
        );
        assert_eq!(
            fence.status().first_failed_phase,
            Some(PublicationPhase::DirectorySync)
        );
        let second = RecoveryFence::default();
        assert!(std::panic::catch_unwind(|| second.begin().unwrap().complete()).is_err());
        assert_eq!(
            second.status().first_failed_phase,
            Some(PublicationPhase::PointerReplace)
        );
    }
    #[test]
    fn another_completed_attempt_cannot_clear_the_first_failure() {
        let fence = RecoveryFence::default();
        let failed = fence.begin().unwrap();
        let mut later = fence.begin().unwrap();
        drop(failed);
        later.directory_sync();
        later.memory_install();
        later.complete();
        assert_eq!(
            fence.status().first_failed_phase,
            Some(PublicationPhase::PointerReplace)
        );
    }
}
