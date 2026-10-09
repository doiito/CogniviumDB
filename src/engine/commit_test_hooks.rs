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
    pub(super) fn arm_integration_storage_prepared_pause(&self) -> (Receiver<()>, SyncSender<()>) {
        let (entered, observed) = sync_channel(1);
        let (release, released) = sync_channel(1);
        let mut slot = self.integration_storage_prepared_pause.lock().unwrap();
        assert!(slot.is_none(), "one prepared boundary pause owner required");
        *slot = Some(StoragePreparedPause {
            entered,
            release: released,
        });
        (observed, release)
    }

    pub(super) fn pause_integration_storage_prepared(&self) -> Result<()> {
        let pause = self
            .integration_storage_prepared_pause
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
}

// Keep the slot type explicit at the composition root; it has no process-global
// registry or callbacks that could accidentally leak into another database.
pub(super) type StoragePreparedPauseSlot = Mutex<Option<StoragePreparedPause>>;
