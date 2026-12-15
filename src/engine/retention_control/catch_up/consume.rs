use super::*;
use crate::engine::retention_runtime::runtime_error;
use cognivium_common::MemoryReservation;
use cognivium_retention_control_api::RetentionLifecycleState;

/// Retains response ownership after the candidate has moved into Active runtime.
#[derive(Debug)]
pub struct RetentionCatchUpReceipt {
    response: RetentionCatchUpResponse,
    _memory: MemoryReservation,
}

impl RetentionCatchUpReceipt {
    pub(in crate::engine) fn new(
        response: RetentionCatchUpResponse,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            response,
            _memory: memory,
        }
    }

    pub fn view(&self) -> &RetentionCatchUpResponse {
        &self.response
    }
}

impl serde::Serialize for RetentionCatchUpReceipt {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.response.serialize(serializer)
    }
}

impl RetentionCaughtUpGeneration<'_> {
    /// Replaces only the volatile Active instance after observed-prefix
    /// certification; never commits a catalog event or clears a database fence.
    pub fn refresh_active(self) -> Result<RetentionCatchUpReceipt> {
        if self.session.record.state != RetentionLifecycleState::Active {
            return Err(conflict());
        }
        let Self {
            mut candidate,
            mut session,
            limits,
            ..
        } = self;
        let db = session.db;
        let io = session.io.clone();
        // Outer ownership ensures old delta/leases drop after commit guard.
        let mut retired = None;
        let mut prepared = None;
        let result = (|| {
            let _guard = db.try_lock_commit()?;
            let (certified, mut response) = run_engine(&io, || {
                let (head, revision) = session.snapshot_current()?;
                candidate.advance(
                    &db.storage,
                    db.retention_runtime.factory_registry().memory(),
                    head,
                    limits.maximum_tail_commits,
                    &mut session.work,
                )?;
                session.head = head;
                session.revision = revision;
                let response = response::observe_parts(&candidate, &session, limits)?;
                let certified = candidate.certify_refresh(
                    &db.storage,
                    db.retention_runtime.factory_registry().memory(),
                    &session.work,
                )?;
                Ok((certified, response))
            })?;
            let device = io.seal().map_err(runtime_error)?;
            session.work.check_deadline().map_err(runtime_error)?;
            response.device_read_bytes = device.completed_read_bytes;
            response.device_write_bytes = device.completed_write_bytes;
            response.device_metadata_operations = device.metadata_operations;
            prepared = Some(certified);
            retired = Some(db.retention_runtime.install_refreshed(&mut prepared)?);
            Ok(RetentionCatchUpReceipt {
                response,
                _memory: session
                    .response_memory
                    .take()
                    .expect("prepared catch-up response ownership"),
            })
        })();
        drop(retired);
        result
    }
}
