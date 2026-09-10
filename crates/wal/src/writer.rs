use crate::{SegmentedWal, faults::FaultPoint, frame, model::limit, recovery};
use cognivium_common::{Result, StableError, publication::PublicationPhase};
use cognivium_resource_governor::{IoContext, stream_io::metadata_operation};

impl SegmentedWal {
    pub fn append(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        self.health.ensure_healthy()?;
        let expected = recovery::next_head(self.last_seq)?;
        if commit_seq != expected {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                format!("expected {expected}, got {commit_seq}"),
            ));
        }
        let header = frame::header(commit_seq, payload)?;
        let frame_bytes = (header.len() + payload.len() + frame::MARKER.len()) as u64;
        let mut next_len = self
            .valid_len
            .checked_add(frame_bytes)
            .ok_or_else(|| limit("WAL byte count overflow"))?;
        // A prior successful frame never becomes a failed transaction due to rotation.
        if self.manifest.format_version == 1 || self.valid_len >= self.config.segment_bytes {
            self.rotate()?;
            next_len = frame_bytes;
        }
        let result = (|| {
            let mut attempt = self.health.fence.begin_io(PublicationPhase::DataWrite)?;
            self.hooks.hit(FaultPoint::AppendBegin)?;
            let context = IoContext::commit_recovery();
            frame::write(
                &mut self.file,
                &header,
                payload,
                &self.hooks,
                &self.device_io,
                context,
            )?;
            self.hooks.hit(FaultPoint::FrameWritten)?;
            attempt.at(PublicationPhase::DataSync);
            self.hooks.hit(FaultPoint::BeforeDataSync)?;
            metadata_operation(&self.device_io, context, || self.file.sync_data())?;
            self.hooks.hit(FaultPoint::DataSynced)?;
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
