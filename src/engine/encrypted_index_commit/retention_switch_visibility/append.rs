//! Actual producer outcomes alone may release a Writing responsibility.
use super::*;
use crate::engine::encrypted_index_commit::wal_append::{WalAppend, append_original};

impl RetentionSwitchVisibilityPermit {
    /// The typed caller must reserve/revalidate its original physical WAL task
    /// before invoking this boundary off Engine. This proves only the append,
    /// never Storage/State/provider installation or final visibility completion.
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        original_head: u64,
        payload: &[u8],
        ready: Option<Box<cognivium_wal::AuthenticatedEncryptedWalFreeze>>,
        deadline: Deadline,
    ) -> Result<u64> {
        self.require_phase(RESERVED)?;
        let expected = original_head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("encrypted WAL sequence exhausted".into()))?;
        if wal.is_fenced() || wal.head() != original_head {
            return Err(Error::Conflict(
                "Retention switch lost its original WAL head".into(),
            ));
        }
        // An already expired caller never enters Writing or touches the WAL.
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.mark_writing()?;
        let result = append_original(
            wal,
            payload,
            WalAppend::Local {
                ready,
                deadline: Some(deadline),
            },
        );
        match result {
            Ok(seq) if seq == expected && wal.head() == expected && !wal.is_fenced() => {
                self.mark_durable()?;
                Ok(seq)
            }
            Ok(_) => Err(fenced()),
            Err(error) => {
                // This closed list is narrower than "any non-recovery error".
                // append_original owns the original pre-sealer refusal proof;
                // callers cannot submit an error or a claimed no-write flag.
                let unwritten = match &error {
                    Error::DeadlineExceeded => true,
                    Error::Backpressure { code, .. } => matches!(
                        code.as_str(),
                        "WAL_ROTATION_REQUIRED" | "DEVICE_CAPACITY" | "IO_ADMISSION_TIMEOUT"
                    ),
                    _ => false,
                };
                if unwritten && !wal.is_fenced() && wal.head() == original_head {
                    self.require_phase(WRITING)?;
                    self.owner
                        .state
                        .compare_exchange(
                            word(self.epoch, WRITING),
                            word(self.epoch, IDLE),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .map_err(|_| fenced())?;
                    self.acknowledged = true;
                }
                // Unknown errors retain Writing; error/unwind Drop fences.
                Err(error)
            }
        }
    }
}
