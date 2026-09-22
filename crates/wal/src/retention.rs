use crate::{
    SegmentedWal, WalRetentionAnchor, WalRetentionPublication,
    faults::FaultPoint,
    files, manifest,
    model::{corrupt, limit},
    recovery,
};
use cognivium_common::{Result, publication::PublicationPhase};
use cognivium_resource_governor::{IoContext, stream_io::metadata_operation};

impl SegmentedWal {
    /// Atomically replace the retained WAL prefix with an already durable,
    /// caller-validated recovery artifact. Physical deletion is deliberately
    /// separate and only legal after the caller validates all anchor dependencies.
    pub fn advance_retention(
        &mut self,
        anchor: WalRetentionAnchor,
    ) -> Result<WalRetentionPublication> {
        self.require_writable()?;
        self.health.ensure_healthy()?;
        if self.manifest.retention_anchor.as_ref() == Some(&anchor)
            && anchor.commit_seq == self.last_seq
        {
            return Ok(WalRetentionPublication {
                anchor,
                retired_segments: Vec::new(),
            });
        }
        if anchor.commit_seq != self.last_seq {
            return Err(corrupt("retention anchor must equal the current WAL head"));
        }
        let inventory = crate::namespace::inventory(
            &self.directory,
            &self.config,
            crate::namespace::InventoryMode::Strict,
            &self.device_io,
            IoContext::commit_recovery(),
            &self.namespace,
        )?;
        inventory.admit_outputs(2, &self.config)?;
        let next_id = inventory.next_segment(self.manifest.current_segment_id)?;
        let generation = self
            .manifest
            .generation
            .checked_add(1)
            .ok_or_else(|| limit("WAL generation exhausted"))?;
        let next_first = recovery::next_head(self.last_seq)?;
        let candidate = crate::WalManifest {
            format_version: 3,
            generation,
            sealed: Vec::new(),
            current_segment_id: next_id,
            current_frame_version: 2,
            current_first_commit_seq: next_first,
            durable_head: self.last_seq,
            retention_anchor: Some(anchor.clone()),
        };
        let bytes = manifest::encode(&candidate, &self.config)?;
        let retired_segments = self
            .manifest
            .sealed
            .iter()
            .map(|segment| files::segment_path(&self.directory, segment.id))
            .chain(std::iter::once(self.current_path()))
            .collect::<Vec<_>>();
        let result = (|| {
            let context = IoContext::commit_recovery();
            let mut attempt = self.health.fence.begin_io(PublicationPhase::RotationRead)?;
            self.hooks.hit(FaultPoint::RetentionBegin)?;
            self.hooks.hit(FaultPoint::BeforeDataSync)?;
            metadata_operation(&self.device_io, context, || self.file.sync_all())?;
            self.hooks.hit(FaultPoint::RetentionCurrentSynced)?;
            attempt.at(PublicationPhase::FileCreate);
            let next_file = crate::namespace::create_new_file(
                &files::segment_path(&self.directory, next_id),
                true,
                true,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::RetentionNextFileCreated)?;
            attempt.at(PublicationPhase::FileSync);
            metadata_operation(&self.device_io, context, || next_file.sync_all())?;
            self.hooks.hit(FaultPoint::RetentionNextFileSynced)?;
            attempt.at(PublicationPhase::DirectorySync);
            crate::namespace::sync_directory(
                &self.directory,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::RetentionDirectorySynced)?;
            manifest::publish(
                &self.directory,
                &bytes,
                &mut attempt,
                &self.hooks,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::RetentionBeforeInstall)?;
            self.file = next_file;
            self.manifest = candidate;
            self.valid_len = 0;
            self.hooks.hit(FaultPoint::RetentionInstalled)?;
            attempt.complete();
            Ok(())
        })();
        result.map_err(|error| self.health.map_error(error))?;
        Ok(WalRetentionPublication {
            anchor,
            retired_segments,
        })
    }
}
