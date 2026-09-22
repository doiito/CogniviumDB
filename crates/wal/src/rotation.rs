use crate::{
    SegmentDescriptor, SegmentedWal,
    faults::FaultPoint,
    files, manifest,
    model::{io_error, limit},
    recovery,
};
use cognivium_common::{
    Digest, Result, publication::PublicationPhase, stream_io::blake3_read_exact,
};
use cognivium_resource_governor::{
    IoContext,
    stream_io::{GovernedReader, metadata_operation},
};
use std::io::{Seek, SeekFrom};

impl SegmentedWal {
    pub(crate) fn rotate(&mut self) -> Result<()> {
        self.require_writable()?;
        self.health.ensure_healthy()?;
        let seal_current = self.valid_len != 0;
        if !seal_current && self.manifest.format_version == 2 {
            return Ok(());
        }
        if seal_current && self.manifest.sealed.len() >= self.config.max_sealed_segments {
            return Err(limit("WAL sealed segment capacity exhausted"));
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
        let next_generation = self
            .manifest
            .generation
            .checked_add(1)
            .ok_or_else(|| limit("WAL generation exhausted"))?;
        let next_first = recovery::next_head(self.last_seq)?;
        let mut candidate = self.manifest.clone();
        if seal_current {
            candidate
                .sealed
                .try_reserve(1)
                .map_err(|_| limit("WAL descriptor allocation failed"))?;
            candidate.sealed.push(SegmentDescriptor {
                id: self.manifest.current_segment_id,
                frame_version: self.manifest.current_frame_version,
                first_commit_seq: self.manifest.current_first_commit_seq,
                last_commit_seq: self.last_seq,
                bytes: self.valid_len,
                digest: Digest::blake3(&[]), // Fixed-width placeholder for pre-I/O size admission.
                previous_digest: self
                    .manifest
                    .sealed
                    .last()
                    .map(|segment| segment.digest.clone()),
            });
        }
        candidate.format_version = if candidate.retention_anchor.is_some() {
            3
        } else {
            2
        };
        candidate.current_frame_version = 2;
        candidate.current_segment_id = next_id;
        candidate.current_first_commit_seq = next_first;
        candidate.durable_head = self.last_seq;
        candidate.generation = next_generation;
        let admitted_bytes = manifest::encode(&candidate, &self.config)?.len();
        let result = (|| {
            let context = IoContext::commit_recovery();
            let mut attempt = self.health.fence.begin_io(PublicationPhase::RotationRead)?;
            self.hooks.hit(FaultPoint::RotationRead)?;
            metadata_operation(&self.device_io, context, || self.file.sync_all())?;
            self.hooks.hit(FaultPoint::RotationFileSynced)?;
            self.file.seek(SeekFrom::Start(0)).map_err(io_error)?;
            let digest = {
                let mut reader =
                    GovernedReader::new(&mut self.file, self.device_io.clone(), context);
                blake3_read_exact(&mut reader, self.valid_len).map_err(io_error)?
            };
            if seal_current {
                candidate
                    .sealed
                    .last_mut()
                    .expect("prepared descriptor")
                    .digest = digest;
            }
            let bytes = manifest::encode(&candidate, &self.config)?;
            if bytes.len() != admitted_bytes {
                return Err(limit("WAL digest changed admitted Manifest length"));
            }
            attempt.at(PublicationPhase::FileCreate);
            let next_file = crate::namespace::create_new_file(
                &files::segment_path(&self.directory, next_id),
                true,
                true,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::NextFileCreated)?;
            attempt.at(PublicationPhase::FileSync);
            metadata_operation(&self.device_io, context, || next_file.sync_all())?;
            self.hooks.hit(FaultPoint::NextFileSynced)?;
            attempt.at(PublicationPhase::DirectorySync);
            crate::namespace::sync_directory(
                &self.directory,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::NextDirectorySynced)?;
            manifest::publish(
                &self.directory,
                &bytes,
                &mut attempt,
                &self.hooks,
                &self.device_io,
                context,
                &self.namespace,
            )?;
            self.hooks.hit(FaultPoint::RotationBeforeInstall)?;
            self.file = next_file;
            self.manifest = candidate;
            self.valid_len = 0;
            self.hooks.hit(FaultPoint::RotationInstalled)?;
            attempt.complete();
            Ok(())
        })();
        result.map_err(|error| self.health.map_error(error))
    }
}
