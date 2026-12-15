//! Read the original epoch; only the actual append producer mints a receipt.
use super::*;

#[derive(Debug)]
pub(in crate::engine) struct RetentionSwitchEpoch {
    owner: Arc<RetentionSwitchVisibility>,
    epoch: u64,
}

#[must_use]
pub(in crate::engine) struct OriginalRetentionSwitchAppend {
    original: RetentionSwitchEpoch,
    seq: u64,
    digest: [u8; 32],
}

impl RetentionSwitchVisibilityPermit {
    pub(in crate::engine) fn capture_slot_epoch(
        &self,
        expected: &Arc<RetentionSwitchVisibility>,
    ) -> Result<RetentionSwitchEpoch> {
        self.require_phase(RESERVED)?;
        if !Arc::ptr_eq(expected, &self.owner) {
            return Err(fenced());
        }
        Ok(RetentionSwitchEpoch {
            owner: self.owner.clone(),
            epoch: self.epoch,
        })
    }

    /// The original physical append and its closed safe-cancellation logic are
    /// unchanged. A phase/report supplied by the caller cannot mint this type.
    pub(in crate::engine) fn persist_original_wal_receipt(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        original_head: u64,
        payload: &[u8],
        ready: Option<Box<cognivium_wal::AuthenticatedEncryptedWalFreeze>>,
        deadline: Deadline,
    ) -> Result<OriginalRetentionSwitchAppend> {
        use std::io::Write;
        let seq = self.persist_original_wal(wal, original_head, payload, ready, deadline)?;
        self.require_phase(DURABLE)?;
        let mut digest = cognivium_common::stream_io::DigestWriter::default();
        digest.write_all(payload).map_err(|_| fenced())?;
        Ok(OriginalRetentionSwitchAppend {
            original: RetentionSwitchEpoch {
                owner: self.owner.clone(),
                epoch: self.epoch,
            },
            seq,
            digest: digest.finish().0,
        })
    }
}

impl RetentionSwitchEpoch {
    pub(in crate::engine) fn require_unwritten(&self) -> Result<()> {
        if self.owner.is_fenced() {
            return Err(fenced());
        }
        let actual = self.owner.state.load(Ordering::Acquire);
        if actual == word(self.epoch, RESERVED) || actual == word(self.epoch, IDLE) {
            Ok(())
        } else {
            Err(fenced())
        }
    }
}

impl OriginalRetentionSwitchAppend {
    pub(in crate::engine) fn require_original(
        &self,
        expected: &Arc<RetentionSwitchVisibility>,
        epoch: &RetentionSwitchEpoch,
        seq: CommitSeq,
        digest: [u8; 32],
    ) -> Result<()> {
        if !Arc::ptr_eq(expected, &self.original.owner)
            || !Arc::ptr_eq(expected, &epoch.owner)
            || epoch.epoch != self.original.epoch
            || self.seq != seq.0
            || self.digest != digest
            || expected.is_fenced()
            || expected.state.load(Ordering::Acquire) != word(epoch.epoch, DURABLE)
        {
            return Err(fenced());
        }
        Ok(())
    }
}
