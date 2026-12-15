//! One authenticated Base generation for reconciled history at a fixed head.
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, MemoryReservation, Result};
use cognivium_storage_columnar::PhysicalRow;
use cognivium_types::CommitSeq;

use super::admission::EncryptedOutputInventory;
use super::{
    EncryptedManifest, EncryptedManifestFiles, FaultPoint, corrupt, limit, reserve_memory,
};
use crate::checkpoint_writer::BaseSegment;
use crate::encrypted_manifest::immutable_writer::{
    EncryptedStagedImmutable, PreparedDataOutput, PreparedDataOutputs,
};
use crate::manifest::{self, EncodedBaseMetadata, FileRole};
use crate::publication_faults::{FaultPoint as StorageFaultPoint, PublicationHooks};
use crate::read_view::FileReadView;

pub(crate) struct PreparedHistory {
    pub manifest: EncryptedManifest,
    pub rows: usize,
    pub encoded_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_bytes: usize,
    _metadata_memory: MemoryReservation,
    retirement: Option<super::RetirementAdmission>,
    data: Vec<PreparedDataOutput>,
}

pub(crate) struct AdmittedHistoryMetadata {
    memory: MemoryReservation,
    retirement: super::RetirementAdmission,
}

struct HistoryBase {
    segment: BaseSegment<EncryptedStagedImmutable>,
    bounds: EncodedBaseMetadata,
}

impl HistoryBase {
    fn push(&mut self, row: PhysicalRow, config: &crate::LocalStorageConfig) -> Result<()> {
        if self.bounds.min_resource_id.is_none() {
            self.bounds.min_resource_id = Some(row.resource_id.clone());
            self.bounds.min_commit = row.commit_seq;
            self.bounds.max_commit = row.commit_seq;
        } else {
            self.bounds.min_commit = self.bounds.min_commit.min(row.commit_seq);
            self.bounds.max_commit = self.bounds.max_commit.max(row.commit_seq);
        }
        self.bounds.max_resource_id = Some(row.resource_id.clone());
        self.segment.push(row, config)
    }
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn admit_history_metadata(
        &self,
        previous: &EncryptedManifest,
    ) -> Result<AdmittedHistoryMetadata> {
        self.current_head_for(previous)?;
        // The candidate, encoded bindings and installed view overlap. Include
        // bounded key strings, vector slots, file/key names and digest strings.
        // Each non-allocating prepared-data proof is bounded by 512 B and fits
        // the existing per-file 4096 B metadata envelope.
        let bytes = self
            .config
            .columnar
            .max_resource_id_bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(4096))
            .and_then(|bytes| bytes.checked_mul(4))
            .and_then(|bytes| bytes.checked_mul(self.config.max_base_segments))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(limit)?;
        let memory = reserve_memory(self.memory, bytes)?;
        let retirement = self.admit_retirement(
            previous,
            0..previous.physical.len(),
            self.config.max_base_segments,
        )?;
        Ok(AdmittedHistoryMetadata { memory, retirement })
    }

    pub(crate) fn prepare_history(
        &mut self,
        previous: &EncryptedManifest,
        head: CommitSeq,
        rows: impl Iterator<Item = Result<PhysicalRow>>,
        deadline: Deadline,
        metadata_memory: AdmittedHistoryMetadata,
    ) -> Result<PreparedHistory> {
        deadline.check()?;
        self.current_head_for(previous)?;
        if head < previous.logical.durable_delta_watermark {
            return Err(corrupt());
        }
        let generation = previous.generation.checked_add(1).ok_or_else(limit)?;
        let mut output = PreparedHistory {
            manifest: EncryptedManifest {
                format_version: previous.format_version,
                retired: previous.retired.clone(),
                generation,
                database_id: previous.database_id,
                security_domain: previous.security_domain,
                logical: manifest::Manifest {
                    format_version: manifest::CURRENT_FORMAT_VERSION,
                    generation,
                    base_watermark: head,
                    durable_delta_watermark: head,
                    bases: Vec::new(),
                    runs: Vec::new(),
                    range_watermarks: manifest::uniform_coverage(
                        manifest::CURRENT_FORMAT_VERSION,
                        head,
                    ),
                },
                physical: Vec::new(),
            },
            rows: 0,
            encoded_bytes: 0,
            maximum_buffered_rows: 0,
            maximum_buffered_bytes: 0,
            _metadata_memory: metadata_memory.memory,
            retirement: Some(metadata_memory.retirement),
            data: Vec::new(),
        };
        output
            .retirement
            .as_ref()
            .ok_or_else(corrupt)?
            .apply_catalog(&mut output.manifest);
        let mut inventory = self.output_inventory()?;
        let mut current: Option<HistoryBase> = None;
        for row in rows {
            deadline.check()?;
            let row = row?;
            let cut = current
                .as_ref()
                .map(|current| current.segment.should_flush_before(&row, self.config))
                .transpose()?
                .unwrap_or(false);
            if cut {
                self.finish_history_base(
                    current.take().expect("nonempty base"),
                    &mut output,
                    &mut inventory,
                )?;
            }
            if current.is_none() {
                let ordinal = output.manifest.logical.bases.len();
                if ordinal >= self.config.max_base_segments {
                    return Err(limit());
                }
                let control_pair = inventory.admit(self.config, FileRole::Base)?;
                self.require_stage_generation(generation)?;
                let staged = self
                    .create_staged_file(generation, ordinal, FileRole::Base)?
                    .with_control_pair(control_pair);
                current = Some(HistoryBase {
                    segment: BaseSegment::new(
                        staged,
                        self.config,
                        self.readers.cache,
                        self.readers.codecs,
                    )?,
                    bounds: EncodedBaseMetadata {
                        min_resource_id: None,
                        max_resource_id: None,
                        min_commit: CommitSeq(0),
                        max_commit: CommitSeq(0),
                    },
                });
            }
            current
                .as_mut()
                .expect("base is initialized")
                .push(row, self.config)?;
            output.rows = output.rows.checked_add(1).ok_or_else(limit)?;
            if output.rows > self.config.max_active_base_rows {
                return Err(limit());
            }
        }
        deadline.check()?;
        if let Some(current) = current {
            self.finish_history_base(current, &mut output, &mut inventory)?;
        }
        deadline.check()?;
        Ok(output)
    }

    fn finish_history_base(
        &mut self,
        current: HistoryBase,
        output: &mut PreparedHistory,
        inventory: &mut EncryptedOutputInventory,
    ) -> Result<()> {
        let HistoryBase { segment, bounds } = current;
        let (staged, stats) = segment.finish()?;
        let bytes = output
            .encoded_bytes
            .checked_add(stats.encoded_bytes)
            .ok_or_else(limit)?;
        if stats.encoded_bytes > self.config.max_base_segment_bytes
            || bytes > self.config.max_active_base_bytes
        {
            return Err(limit());
        }
        output
            .manifest
            .logical
            .bases
            .try_reserve_exact(1)
            .map_err(|_| limit())?;
        output
            .manifest
            .physical
            .try_reserve_exact(1)
            .map_err(|_| limit())?;
        let name = staged.name().to_owned();
        output.data.try_reserve_exact(1).map_err(|_| limit())?;
        let (_, physical, data) = staged.finish_for_control()?;
        if physical.logical_bytes != u64::try_from(stats.encoded_bytes).map_err(|_| limit())?
            || Digest::from_blake3_bytes(physical.logical_digest) != stats.digest
        {
            return Err(corrupt());
        }
        inventory.record(physical.physical_bytes)?;
        let binding = manifest::bind_encoded_base(
            physical.file_id.clone(),
            name,
            &stats,
            bounds,
            self.readers.codecs,
        )?;
        output.manifest.logical.bases.push(binding);
        output.manifest.physical.push(physical);
        output.data.push(data);
        output.encoded_bytes = bytes;
        output.maximum_buffered_rows = output
            .maximum_buffered_rows
            .max(stats.maximum_buffered_rows);
        output.maximum_buffered_bytes = output
            .maximum_buffered_bytes
            .max(stats.maximum_buffered_estimated_bytes);
        Ok(())
    }

    pub(crate) fn publish_prepared_history(
        &mut self,
        previous: &EncryptedManifest,
        prepared: &mut PreparedHistory,
        deadline: Deadline,
        hooks: &PublicationHooks,
    ) -> Result<(Arc<FileReadView>, Digest)> {
        deadline.check()?;
        self.current_head_for(previous)?;
        let retirement = prepared.retirement.take().ok_or_else(corrupt)?;
        let control = self.prepare_control_with_data_outputs(
            Some(previous),
            &prepared.manifest,
            Some(self.memory),
            retirement,
            PreparedDataOutputs::new(0, &prepared.data),
        )?;
        self.publish_prepared_control(control, &|point| {
            match point {
                FaultPoint::HeadFileSynced => {
                    hooks.hit(StorageFaultPoint::EncryptedHistoryHeadFileSynced)?;
                    deadline.check()?;
                }
                FaultPoint::HeadReplaced => {
                    hooks.hit(StorageFaultPoint::EncryptedHistoryHeadReplaced)?;
                }
                _ => {}
            }
            Ok(())
        })?;
        let digest =
            Digest::from_blake3_bytes(self.head.as_ref().ok_or_else(corrupt)?.payload_digest);
        Ok((
            self.current_view.as_ref().ok_or_else(corrupt)?.clone(),
            digest,
        ))
    }
}
