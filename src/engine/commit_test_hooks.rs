//! Test-only, one-shot boundary control. Absent from all product builds.
use std::sync::{
    Mutex,
    mpsc::{Receiver, SyncSender, sync_channel},
};
use std::time::Duration;

use super::Database;
use crate::{Error, Result};

#[derive(Debug)]
pub(super) struct StoragePreparedPause {
    entered: SyncSender<()>,
    release: Receiver<()>,
}

impl Database {
    pub(crate) fn arm_integration_storage_prepared_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.integration_storage_prepared_pause)
    }

    pub(crate) fn arm_semantic_payload_prepared_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.semantic_payload_prepared_pause)
    }

    pub(crate) fn arm_semantic_operation_prepared_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.semantic_operation_prepared_pause)
    }

    pub(crate) fn arm_reclamation_committed_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.reclamation_committed_pause)
    }

    pub(crate) fn arm_neutral_extension_staged_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.neutral_extension_staged_pause)
    }

    pub(crate) fn arm_neutral_extension_committed_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.neutral_extension_committed_pause)
    }

    pub(super) fn pause_integration_storage_prepared(&self) -> Result<()> {
        pause(&self.integration_storage_prepared_pause)
    }

    pub(super) fn pause_semantic_payload_prepared(&self) -> Result<()> {
        pause(&self.semantic_payload_prepared_pause)
    }

    pub(super) fn pause_semantic_operation_prepared(&self) -> Result<()> {
        pause(&self.semantic_operation_prepared_pause)
    }

    pub(super) fn pause_reclamation_committed(&self) -> Result<()> {
        pause(&self.reclamation_committed_pause)
    }

    pub(super) fn pause_neutral_extension_staged(&self) -> Result<()> {
        pause(&self.neutral_extension_staged_pause)
    }

    pub(super) fn pause_neutral_extension_committed(&self) -> Result<()> {
        pause(&self.neutral_extension_committed_pause)
    }
}

fn arm(boundary: &StoragePreparedPauseSlot) -> (Receiver<()>, SyncSender<()>) {
    let (entered, observed) = sync_channel(1);
    let (release, released) = sync_channel(1);
    let mut slot = boundary.lock().unwrap();
    assert!(slot.is_none(), "one prepared boundary pause owner required");
    *slot = Some(StoragePreparedPause {
        entered,
        release: released,
    });
    (observed, release)
}

fn pause(boundary: &StoragePreparedPauseSlot) -> Result<()> {
    let pause = boundary
        .lock()
        .map_err(|_| Error::Conflict("test prepared boundary slot poisoned".into()))?
        .take();
    if let Some(pause) = pause {
        pause
            .entered
            .send(())
            .map_err(|_| Error::Conflict("test boundary observer dropped".into()))?;
        pause
            .release
            .recv_timeout(Duration::from_secs(30))
            .map_err(|_| Error::Conflict("test boundary release failed".into()))?;
    }
    Ok(())
}

// Keep the slot type explicit at the composition root; it has no process-global
// registry or callbacks that could accidentally leak into another database.
pub(super) type StoragePreparedPauseSlot = Mutex<Option<StoragePreparedPause>>;
