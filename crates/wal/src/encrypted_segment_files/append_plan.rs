//! Original append admission, shared by preflight and physical publication.

use cognivium_common::{Result, StableError};

use super::CurrentSegmentWriter;
use crate::{
    encrypted_record::RecordPlan,
    encrypted_witness,
    model::{corrupt, limit},
};

pub(crate) struct AppendPlan {
    pub(super) record: RecordPlan,
    pub(super) next_bytes: u64,
    pub(super) next_witness_bytes: u64,
    pub(super) next_frame_count: u64,
    pub(super) next_commit_seq: u64,
}

impl CurrentSegmentWriter {
    /// Pure admission: never consumes a nonce, provider call, budget or I/O.
    pub(crate) fn plan_append(&self, commit_seq: u64, payload_bytes: u64) -> Result<AppendPlan> {
        if !self.active || !self.fence.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "encrypted WAL segment is unpublished or requires recovery",
            ));
        }
        if commit_seq != self.next_commit_seq {
            return Err(corrupt("encrypted WAL commit sequence differs"));
        }
        if self.bytes >= self.config.segment_bytes {
            return Err(StableError::new(
                "WAL_ROTATION_REQUIRED",
                "encrypted WAL segment reached its rotation target",
            ));
        }
        let next_witness_bytes = self
            .witness_bytes
            .checked_add(encrypted_witness::FRAME_BYTES as u64)
            .ok_or_else(|| limit("encrypted WAL witness length overflow"))?;
        if next_witness_bytes > self.config.segment_bytes {
            return Err(StableError::new(
                "WAL_ROTATION_REQUIRED",
                "encrypted WAL witness reached its rotation target",
            ));
        }
        let sealer = self
            .sealer
            .as_ref()
            .ok_or_else(|| corrupt("encrypted WAL sealer was consumed"))?;
        let witness_sealer = self
            .witness_sealer
            .as_ref()
            .ok_or_else(|| corrupt("encrypted WAL witness sealer was consumed"))?;
        if witness_sealer.next_frame_index() > u64::from(u32::MAX) {
            return Err(StableError::new(
                "WAL_ROTATION_REQUIRED",
                "encrypted WAL witness nonce space is exhausted",
            ));
        }
        let record = RecordPlan::new(payload_bytes, sealer.next_frame_index())?;
        let next_bytes = self
            .bytes
            .checked_add(record.encoded_bytes)
            .ok_or_else(|| limit("encrypted WAL segment length overflow"))?;
        let next_frame_count = self
            .frame_count
            .checked_add(u64::from(record.frame_count()))
            .ok_or_else(|| limit("encrypted WAL segment frame count overflow"))?;
        let next_commit_seq = commit_seq
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        Ok(AppendPlan {
            record,
            next_bytes,
            next_witness_bytes,
            next_frame_count,
            next_commit_seq,
        })
    }
}
