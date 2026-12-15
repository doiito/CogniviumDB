//! Optional exact-record participant in the existing Integration commit path.
use std::sync::atomic::Ordering;

use super::{Database, Error, Result};
use crate::model::DurableRecord;

pub(super) trait IntegrationCommitParticipant {
    fn prepare(&mut self, db: &Database, record: &DurableRecord) -> Result<()>;
    fn synchronize(&mut self, db: &Database, record: &DurableRecord) -> Result<()>;
}

/// Also covers unwind after WAL starts. No fence for pre-WAL admission failure.
pub(super) struct ParticipantCommitGuard<'a> {
    db: &'a Database,
    armed: bool,
}

impl<'a> ParticipantCommitGuard<'a> {
    pub(super) fn new(db: &'a Database, enabled: bool) -> Self {
        Self { db, armed: enabled }
    }
    pub(super) fn complete(&mut self, commit_seq: u64) {
        if self.armed {
            self.db
                .retention_participant_completed_seq
                .fetch_max(commit_seq, Ordering::Release);
            self.armed = false;
        }
    }
}

impl Drop for ParticipantCommitGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.db.metrics.ready.store(false, Ordering::Release);
            let _ = self.db.retention_runtime.fence(&Error::RecoveryRequired {
                code: "RETENTION_SWITCH_UNCERTAIN".into(),
                message: "retention durable switch did not finish runtime installation".into(),
            });
        }
    }
}
