//! Fresh physical FullArtifact verification, never a cached runtime health check.
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_retention_control_api::{
    RetentionScrubRequest, RetentionScrubResponse, RetentionScrubScope,
};
use serde::Serialize;

use super::{Database, RetentionManageScope, build::run_engine, inspection::InspectionSession};
use crate::engine::retention_runtime::runtime_error;
use crate::{Error, Result};

#[derive(Debug)]
pub struct RetentionScrubReceipt {
    response: RetentionScrubResponse,
    _memory: MemoryReservation,
}

impl RetentionScrubReceipt {
    pub fn view(&self) -> &RetentionScrubResponse {
        &self.response
    }
}

impl Serialize for RetentionScrubReceipt {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.response.serialize(serializer)
    }
}

impl Database {
    /// Explicit read-only inspection of one immutable base artifact. Does not
    /// verify the current active overlay or install/repair/activate anything.
    pub fn scrub_retention_generation(
        &self,
        tenant: &str,
        generation: u64,
        request: &RetentionScrubRequest,
        _scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionScrubReceipt> {
        let mut session =
            InspectionSession::begin(self, tenant, generation, request.limits, caller_deadline)?;
        let io = session.io.clone();
        let opened = run_engine(&io, || session.open())?;
        // Keep the provider's real read pin through this final target check.
        session.revalidate()?;
        let verification = opened.verification;
        if !verification.is_publishable() {
            return Err(Error::Conflict(
                "retention scrub did not complete FullArtifact verification".into(),
            ));
        }
        let device = session.io.seal().map_err(runtime_error)?;
        let response = RetentionScrubResponse {
            generation,
            state: session.record.state,
            base_seq: session.record.watermark.base_seq.0,
            catalog_revision: session.revision,
            scope: RetentionScrubScope::BaseArtifact,
            full_artifact: verification.full_artifact,
            checked_artifacts: verification.checked_artifacts,
            checked_dependencies: verification.checked_dependencies,
            checked_pages: verification.checked_pages,
            checked_bytes: verification.checked_bytes,
            examined_candidates: session.limits.maximum_candidates
                - session.work.remaining_candidates() as u64,
            logical_io_bytes: session.limits.maximum_logical_io_bytes
                - session.work.remaining_io_bytes(),
            device_read_bytes: device.completed_read_bytes,
            device_write_bytes: device.completed_write_bytes,
            device_metadata_operations: device.metadata_operations,
        };
        session.work.check_deadline().map_err(runtime_error)?;
        Ok(RetentionScrubReceipt {
            response,
            _memory: session
                .response_memory
                .take()
                .expect("inspection owns prepaid response"),
        })
    }
}

#[cfg(test)]
mod tests;
