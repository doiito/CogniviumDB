use crate::{
    SegmentedWal, capacity::AppendCapacityPlan, faults::FaultPoint, frame, model::limit, recovery,
};
use cognivium_common::{Result, StableError, publication::PublicationPhase};
use cognivium_resource_governor::{
    IoContext, filesystem_available_bytes,
    stream_io::{metadata_operation, metadata_result_operation},
};

impl SegmentedWal {
    pub fn append(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        self.append_inner(commit_seq, payload, true)
    }

    /// Private-namespace bulk loading only. Frames become recoverable in memory
    /// immediately but are not durable until `sync` or a segment rotation.
    /// The caller must discard the entire namespace on any failure.
    #[doc(hidden)]
    pub fn append_offline_deferred(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        self.append_inner(commit_seq, payload, false)
    }

    fn append_inner(&mut self, commit_seq: u64, payload: &[u8], sync_frame: bool) -> Result<()> {
        self.require_writable()?;
        self.health.ensure_healthy()?;
        let expected = recovery::next_head(self.last_seq)?;
        if commit_seq != expected {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                format!("expected {expected}, got {commit_seq}"),
            ));
        }
        let header = frame::header(commit_seq, payload)?;
        let frame_bytes = u64::try_from(header.len())
            .ok()
            .and_then(|bytes| bytes.checked_add(u64::try_from(payload.len()).ok()?))
            .and_then(|bytes| bytes.checked_add(u64::try_from(frame::MARKER.len()).ok()?))
            .ok_or_else(|| limit("WAL frame byte count overflow"))?;
        let mut next_len = self
            .valid_len
            .checked_add(frame_bytes)
            .ok_or_else(|| limit("WAL byte count overflow"))?;
        let rotates =
            self.manifest.format_version == 1 || self.valid_len >= self.config.segment_bytes;
        let plan = AppendCapacityPlan::new(frame_bytes, rotates, self.config.max_manifest_bytes)?;
        self.capacity.begin(plan);
        let context = IoContext::commit_recovery();
        let available_bytes = match metadata_result_operation(&self.device_io, context, || {
            filesystem_available_bytes(&self.directory)
        }) {
            Ok(bytes) => bytes,
            Err(error) => {
                self.capacity.reject();
                return Err(error);
            }
        };
        let _capacity = match self.device_io.reserve_capacity(
            available_bytes,
            plan.requested_bytes,
            self.config.capacity_emergency_reserve_bytes,
        ) {
            Ok(permit) => {
                self.capacity.admit(plan.rotates);
                permit
            }
            Err(error) => {
                self.capacity.reject();
                return Err(error);
            }
        };
        // A prior successful frame never becomes a failed transaction due to rotation.
        if rotates {
            self.rotate()?;
            next_len = frame_bytes;
        }
        let result = (|| {
            let mut attempt = self.health.fence.begin_io(PublicationPhase::DataWrite)?;
            self.hooks.hit(FaultPoint::AppendBegin)?;
            frame::write(
                &mut self.file,
                &header,
                payload,
                &self.hooks,
                &self.device_io,
                context,
            )?;
            self.hooks.hit(FaultPoint::FrameWritten)?;
            if sync_frame {
                attempt.at(PublicationPhase::DataSync);
                self.hooks.hit(FaultPoint::BeforeDataSync)?;
                metadata_operation(&self.device_io, context, || self.file.sync_data())?;
                self.hooks.hit(FaultPoint::DataSynced)?;
            }
            attempt.at(PublicationPhase::MemoryInstall);
            self.hooks.hit(FaultPoint::BeforeInstall)?;
            self.valid_len = next_len;
            self.last_seq = commit_seq;
            self.hooks.hit(FaultPoint::Installed)?;
            attempt.complete();
            Ok(())
        })();
        result.map_err(|error| self.health.map_error(error))
    }

    pub fn sync(&self) -> Result<()> {
        self.health.ensure_healthy()?;
        if self.read_only {
            return Ok(());
        }
        let result = (|| {
            let attempt = self.health.fence.begin_io(PublicationPhase::DataSync)?;
            self.hooks.hit(FaultPoint::BeforeDataSync)?;
            metadata_operation(&self.device_io, IoContext::commit_recovery(), || {
                self.file.sync_data()
            })?;
            self.hooks.hit(FaultPoint::DataSynced)?;
            attempt.complete();
            Ok(())
        })();
        result.map_err(|error| self.health.map_error(error))
    }
}
