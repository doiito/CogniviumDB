//! Fixed slot; no candidate, database ownership or I/O under this mutex.
use super::{
    command::{Job, Operation, Prepare},
    *,
};
use cognivium_common::{Deadline, MemoryReservation};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, SyncSender},
};
use tokio::sync::{Notify, oneshot};

const CONTROL_BYTES: usize = 8192;
type Slot = Mutex<Option<Entry>>;

#[cfg(test)]
mod tests;

#[derive(Clone, Default)]
pub(in crate::api) struct SessionManager {
    slot: Arc<Slot>,
}
impl std::fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionSessions { capacity: 1, locator: redacted }")
    }
}

struct Entry {
    id: RetentionCatchUpSessionId,
    owner: [u8; 32],
    generation: u64,
    sender: SyncSender<Job>,
    control: Arc<Control>,
}
impl Drop for Entry {
    fn drop(&mut self) {
        self.control.cancelled.store(true, Ordering::Release);
    }
}

pub(super) struct Control {
    pub deadline: Deadline,
    pub cancelled: AtomicBool,
    pub busy: AtomicBool,
    done: AtomicBool,
    notify: Notify,
    _memory: MemoryReservation,
}
impl Control {
    pub async fn wait_done(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

/// Captured before queueing, so cancelled queued tasks also clean their slot.
pub(super) struct Completion {
    slot: Weak<Slot>,
    id: RetentionCatchUpSessionId,
    control: Arc<Control>,
}
impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.upgrade() {
            let removed = {
                let mut slot = slot.lock().unwrap_or_else(|error| error.into_inner());
                if slot.as_ref().is_some_and(|entry| entry.id == self.id) {
                    slot.take()
                } else {
                    None
                }
            };
            drop(removed);
        }
        self.control.done.store(true, Ordering::Release);
        self.control.notify.notify_waiters();
    }
}

impl SessionManager {
    pub(super) fn body_deadline(&self, owner: [u8; 32]) -> Option<Deadline> {
        self.slot
            .try_lock()
            .ok()?
            .as_ref()
            .filter(|entry| entry.owner == owner && entry.control.deadline.check().is_ok())
            .map(|entry| entry.control.deadline)
    }

    pub(super) fn prepare(
        &self,
        db: Arc<crate::Database>,
        initial: Prepare,
        deadline: Deadline,
    ) -> Result<(), ApiError> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let memory = db.reserve_retention_input(CONTROL_BYTES)?;
        let (sender, receiver) = mpsc::sync_channel(1);
        let control = Arc::new(Control {
            deadline,
            cancelled: AtomicBool::new(false),
            busy: AtomicBool::new(true),
            done: AtomicBool::new(false),
            notify: Notify::new(),
            _memory: memory,
        });
        let id = RetentionCatchUpSessionId::from_bytes(*uuid::Uuid::new_v4().as_bytes());
        {
            let mut slot = self.slot.try_lock().map_err(|_| busy())?;
            if slot.is_some() {
                return Err(busy().into());
            }
            *slot = Some(Entry {
                id,
                owner: initial.scope.fingerprint(),
                generation: initial.request.generation,
                sender,
                control: control.clone(),
            });
        }
        let completion = Completion {
            slot: Arc::downgrade(&self.slot),
            id,
            control: control.clone(),
        };
        tokio::task::spawn_blocking(move || {
            let executed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                super::worker::run(&db, initial, receiver, id, &control)
            }));
            drop(db);
            drop(control);
            drop(completion);
            // A terminal reply may wake a caller that immediately prepares the
            // next generation. Release this session before exposing its result.
            if let Ok(Some((reply, response))) = executed {
                let _ = reply.send(response);
            }
        });
        Ok(())
    }

    pub(super) fn submit(
        &self,
        id: RetentionCatchUpSessionId,
        scope: crate::RetentionManageScope,
        operation: Operation,
        input: MemoryReservation,
        dispatch: MemoryReservation,
    ) -> Result<oneshot::Receiver<Result<Response, ApiError>>, ApiError> {
        let (sender, control) = {
            let slot = self.slot.try_lock().map_err(|_| busy())?;
            let entry = slot
                .as_ref()
                .filter(|entry| entry.id == id && entry.owner == scope.fingerprint())
                .ok_or(Error::NotFound)?;
            if entry.control.cancelled.load(Ordering::Acquire)
                || entry.control.deadline.check().is_err()
            {
                return Err(Error::NotFound.into());
            }
            let invalid = match &operation {
                Operation::Activate { expected, .. } => {
                    *expected == Some(0) || *expected == Some(entry.generation)
                }
                Operation::Rollback { expected, .. } => {
                    *expected == 0 || *expected == entry.generation
                }
                _ => false,
            };
            if invalid {
                return Err(Error::InvalidInput("invalid retention switch CAS".into()).into());
            }
            entry
                .control
                .busy
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .map_err(|_| busy())?;
            (entry.sender.clone(), entry.control.clone())
        };
        let (reply, response) = oneshot::channel();
        if sender
            .try_send(Job {
                operation,
                scope,
                input,
                dispatch,
                reply,
            })
            .is_err()
        {
            control.busy.store(false, Ordering::Release);
            return Err(worker_error().into());
        }
        Ok(response)
    }

    pub(super) fn cancel(
        &self,
        id: RetentionCatchUpSessionId,
        owner: [u8; 32],
    ) -> Result<Arc<Control>, ApiError> {
        let entry = {
            let mut slot = self.slot.try_lock().map_err(|_| busy())?;
            let entry = slot
                .as_ref()
                .filter(|entry| entry.id == id && entry.owner == owner)
                .ok_or(Error::NotFound)?;
            if entry.control.deadline.check().is_err() {
                return Err(Error::NotFound.into());
            }
            slot.take().expect("validated exact session slot")
        };
        let control = entry.control.clone();
        drop(entry); // Close the sender and wake idle worker, outside the lock.
        Ok(control)
    }
}

fn busy() -> Error {
    Error::Backpressure {
        code: "RETENTION_CATCH_UP_BUSY".into(),
        message: "retention session is busy".into(),
    }
}
