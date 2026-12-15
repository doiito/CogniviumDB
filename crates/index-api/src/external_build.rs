use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::CommitSeq;
use serde::{Deserialize, Serialize};

use crate::memory::IndexMemoryEstimate;
use crate::{
    ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactManifest,
    ArtifactSeekableFileEmitter, IndexDelta, IndexVerificationReport, IndexWatermark, ProviderId,
};

const MIN_FAN_IN: u16 = 2;
const MAX_FAN_IN: u16 = 256;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IndexBuildMode {
    #[default]
    Buffered,
    External,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ExternalBuildSourceShape {
    pub snapshot: CommitSeq,
    pub maximum_records: u64,
    pub maximum_input_bytes: u64,
    /// Upper bound for one source record, including owned buffers.
    pub maximum_record_bytes: u64,
    /// Upper bound for the UTF-8 text payload of one source record.
    pub maximum_text_bytes: u64,
}

/// Provider-produced, source-bound proof used to tighten an external build
/// plan without consuming the build source before capacity admission.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ExternalBuildProjection {
    pub provider: ProviderId,
    pub config_digest: Digest,
    pub source_snapshot: CommitSeq,
    pub source_records: u64,
    pub source_bytes: u64,
    /// Sum of tenant UTF-8 bytes across the authoritative source pass.
    pub source_tenant_bytes: u64,
    /// Sum of resource-ID UTF-8 bytes across the authoritative source pass.
    pub source_resource_id_bytes: u64,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
    pub maximum_primary_records: u64,
    pub maximum_primary_payload_bytes: u64,
    pub maximum_primary_record_bytes: u64,
    /// Maximum transient memory charge for one source delta's primary output.
    pub maximum_primary_batch_memory_bytes: u64,
    pub maximum_auxiliary_records: u64,
    pub maximum_auxiliary_payload_bytes: u64,
    pub maximum_auxiliary_record_bytes: u64,
    pub projection_digest: Digest,
}

impl ExternalBuildProjection {
    pub fn validate(&self, source: ExternalBuildSourceShape) -> Result<&Self> {
        source.validate()?;
        let empty_source = self.source_records == 0;
        let empty_primary = self.maximum_primary_records == 0;
        let empty_auxiliary = self.maximum_auxiliary_records == 0;
        let source_keys_empty = self.source_tenant_bytes == 0
            && self.source_resource_id_bytes == 0
            && self.maximum_tenant_bytes == 0
            && self.maximum_resource_id_bytes == 0;
        let source_keys_valid = self.source_tenant_bytes >= u64::from(self.maximum_tenant_bytes)
            && self.source_resource_id_bytes >= u64::from(self.maximum_resource_id_bytes)
            && self.source_tenant_bytes >= self.source_records
            && self.source_resource_id_bytes >= self.source_records
            && self
                .source_tenant_bytes
                .checked_add(self.source_resource_id_bytes)
                .is_some_and(|bytes| bytes <= self.source_bytes);
        if self.source_snapshot != source.snapshot
            || self.source_records != source.maximum_records
            || self.source_bytes != source.maximum_input_bytes
            || empty_source != source_keys_empty
            || (!empty_source
                && (self.maximum_tenant_bytes == 0
                    || self.maximum_resource_id_bytes == 0
                    || !source_keys_valid))
            || empty_primary
                != (self.maximum_primary_payload_bytes == 0
                    && self.maximum_primary_record_bytes == 0
                    && self.maximum_primary_batch_memory_bytes == 0)
            || empty_auxiliary
                != (self.maximum_auxiliary_payload_bytes == 0
                    && self.maximum_auxiliary_record_bytes == 0)
            || self.maximum_primary_record_bytes > self.maximum_primary_payload_bytes
            || (self.maximum_primary_records != 0 && self.maximum_primary_batch_memory_bytes == 0)
            || self.maximum_auxiliary_record_bytes > self.maximum_auxiliary_payload_bytes
            || self.provider.as_str().is_empty()
            || self.config_digest.algorithm.is_empty()
            || self.config_digest.value.is_empty()
            || self.projection_digest.algorithm.is_empty()
            || self.projection_digest.value.is_empty()
        {
            return Err(contract("external build projection shape is invalid"));
        }
        Ok(self)
    }
}

/// Constant-space observer created by an index provider for the authoritative
/// source-shape pass.
pub trait ExternalBuildProfiler: Debug + Send {
    fn memory_bound(&self) -> Result<IndexMemoryEstimate>;

    fn observe(&mut self, delta: &IndexDelta) -> Result<()>;

    fn finish(self: Box<Self>, source: ExternalBuildSourceShape)
    -> Result<ExternalBuildProjection>;
}

impl ExternalBuildSourceShape {
    pub fn validate(self) -> Result<Self> {
        let invalid_empty = self.maximum_records == 0
            && (self.maximum_input_bytes != 0 || self.maximum_record_bytes != 0);
        let invalid_non_empty = self.maximum_records != 0
            && (self.maximum_input_bytes == 0 || self.maximum_record_bytes == 0);
        if invalid_empty
            || invalid_non_empty
            || self.maximum_record_bytes > self.maximum_input_bytes
            || self.maximum_text_bytes > self.maximum_record_bytes
        {
            return Err(contract(
                "external source record, total-byte, and maximum-record bounds disagree",
            ));
        }
        Ok(self)
    }

    pub fn validate_watermark(self, watermark: IndexWatermark) -> Result<IndexWatermark> {
        self.validate()?;
        if watermark.base_seq != self.snapshot || watermark.delta_seq != self.snapshot {
            return Err(contract(
                "external build watermark does not match the frozen source snapshot",
            ));
        }
        Ok(watermark)
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ExternalBuildPlan {
    pub memory: IndexMemoryEstimate,
    pub run_memory_bytes: u64,
    pub maximum_scratch_bytes: u64,
    /// Maximum scratch plus declared final bytes that may coexist.
    pub maximum_workspace_bytes: u64,
    pub maximum_scratch_entries: u32,
    pub maximum_final_bytes: u64,
    pub final_file_count: u32,
    pub fan_in: u16,
    pub maximum_runs: u32,
    pub maximum_merge_passes: u16,
}

impl ExternalBuildPlan {
    pub fn validate(self, source: ExternalBuildSourceShape) -> Result<Self> {
        source.validate()?;
        self.memory.validate()?;
        let maximum_combined_bytes = self
            .maximum_scratch_bytes
            .checked_add(self.maximum_final_bytes)
            .ok_or_else(|| contract("external build workspace byte bound overflow"))?;
        if self.memory.retained_bytes != 0
            || self.run_memory_bytes == 0
            || self.memory.peak_bytes < self.run_memory_bytes
            || self.maximum_scratch_bytes < self.run_memory_bytes
            || self.maximum_workspace_bytes < self.maximum_scratch_bytes
            || self.maximum_workspace_bytes < self.maximum_final_bytes
            || self.maximum_workspace_bytes > maximum_combined_bytes
            || self.maximum_scratch_entries == 0
            || self.maximum_final_bytes == 0
            || self.final_file_count == 0
            || !(MIN_FAN_IN..=MAX_FAN_IN).contains(&self.fan_in)
            || self.maximum_runs == 0
            || self.maximum_merge_passes == 0
            || self.maximum_scratch_entries < self.maximum_runs
        {
            return Err(contract("external build plan shape is invalid"));
        }
        Ok(self)
    }

    pub fn workspace_plan(self) -> crate::ArtifactWorkspacePlan {
        crate::ArtifactWorkspacePlan {
            maximum_scratch_bytes: self.maximum_scratch_bytes,
            maximum_workspace_bytes: self.maximum_workspace_bytes,
            maximum_scratch_entries: self.maximum_scratch_entries,
            maximum_final_bytes: self.maximum_final_bytes,
            final_file_count: self.final_file_count,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ExternalBuildReceipt {
    pub source_snapshot: CommitSeq,
    pub source_records: u64,
    pub source_bytes: u64,
    pub output_records: u64,
    pub spill_runs: u32,
    pub merge_passes: u16,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
    pub final_bytes: u64,
    pub final_file_count: u32,
    pub run_chain_digest: Digest,
}

impl ExternalBuildReceipt {
    pub fn validate(
        &self,
        source: ExternalBuildSourceShape,
        plan: ExternalBuildPlan,
    ) -> Result<()> {
        source.validate()?;
        plan.validate(source)?;
        if self.source_snapshot != source.snapshot
            || self.source_records > source.maximum_records
            || self.source_bytes > source.maximum_input_bytes
            || self.output_records > self.source_records
            || self.spill_runs > plan.maximum_runs
            || self.merge_passes > plan.maximum_merge_passes
            || self.scratch_peak_bytes > plan.maximum_scratch_bytes
            || self.scratch_peak_entries > plan.maximum_scratch_entries
            || self.final_bytes > plan.maximum_final_bytes
            || self.final_file_count != plan.final_file_count
        {
            return Err(contract("external build receipt exceeds its frozen plan"));
        }
        if self.source_records == 0
            && (self.source_bytes != 0
                || self.output_records != 0
                || self.spill_runs != 0
                || self.merge_passes != 0)
        {
            return Err(contract("empty external build receipt is inconsistent"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScratchId(u64);

impl ScratchId {
    pub fn from_workspace(value: u64) -> Self {
        Self(value)
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone)]
pub struct ScratchArtifact {
    pub id: ScratchId,
    pub bytes: u64,
    pub digest: Digest,
    pub source: Arc<dyn ArtifactByteSource>,
}

pub trait IndexDeltaSource {
    fn shape(&self) -> ExternalBuildSourceShape;

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        None
    }

    fn next(&mut self) -> Result<Option<IndexDelta>>;

    /// Reads one typed learned-sparse document from an externally governed
    /// authority stream. Generic providers keep the fail-closed default;
    /// sparse providers must not coerce vocabulary ordinals through generic
    /// text or vector fields.
    fn next_sparse(&mut self) -> Result<Option<crate::sparse::SparseDocument>> {
        Err(StableError::new(
            "UNSUPPORTED_EXTERNAL_SOURCE",
            "external source does not provide typed learned-sparse documents",
        ))
    }
}

pub trait ArtifactBuildWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact>;

    /// Writes a private random-access scratch artifact. The default remains
    /// fail-closed so stores must explicitly provide governed seekable I/O.
    fn write_seekable_scratch(
        &mut self,
        _emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        Err(StableError::new(
            "ARTIFACT_SEEKABLE_SCRATCH_UNSUPPORTED",
            "artifact build workspace does not support seekable scratch",
        ))
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact>;

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()>;

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile>;

    /// Reopens a final file from the store-owned staging namespace.
    ///
    /// Implementations must verify the complete file against the metadata
    /// returned by `write_final` before returning the ranged source. This is
    /// intentionally separate from the emitter pass: providers use it for
    /// semantic readback of the bytes that will actually be published.
    fn open_final(&self, _name: &str) -> Result<crate::ArtifactRangeFile> {
        Err(StableError::new(
            "ARTIFACT_FINAL_READBACK_UNSUPPORTED",
            "artifact build workspace does not support verified final-file readback",
        ))
    }
}

#[derive(Debug)]
pub struct ExternalIndexBuildOutput {
    pub watermark: IndexWatermark,
    pub verification: IndexVerificationReport,
    pub receipt: ExternalBuildReceipt,
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ExternalWorkspaceUsage {
    /// Maximum actual scratch plus final bytes owned at the same instant.
    pub workspace_peak_bytes: u64,
    #[serde(default)]
    pub scratch_peak_bytes: u64,
    #[serde(default)]
    pub scratch_peak_entries: u32,
    pub scratch_write_calls: u64,
    pub scratch_written_bytes: u64,
    pub scratch_open_calls: u64,
    pub scratch_read_calls: u64,
    pub scratch_read_bytes: u64,
    pub scratch_read_errors: u64,
    pub scratch_remove_calls: u64,
    pub final_write_calls: u64,
    pub final_written_bytes: u64,
    #[serde(default)]
    pub final_open_calls: u64,
    #[serde(default)]
    pub final_read_calls: u64,
    #[serde(default)]
    pub final_read_bytes: u64,
    #[serde(default)]
    pub final_read_errors: u64,
}

impl ExternalWorkspaceUsage {
    pub fn validate(self, receipt: &ExternalBuildReceipt) -> Result<Self> {
        if self.workspace_peak_bytes < receipt.scratch_peak_bytes
            || self.workspace_peak_bytes < receipt.final_bytes
            || self.scratch_peak_bytes != receipt.scratch_peak_bytes
            || self.scratch_peak_entries != receipt.scratch_peak_entries
            || self.scratch_written_bytes < receipt.scratch_peak_bytes
            || self.scratch_remove_calls != self.scratch_write_calls
            || self.scratch_read_errors != 0
            || self.final_write_calls != u64::from(receipt.final_file_count)
            || self.final_written_bytes != receipt.final_bytes
            || self.final_read_errors != 0
        {
            return Err(contract(
                "external workspace usage disagrees with the successful build receipt",
            ));
        }
        Ok(self)
    }

    pub fn validate_plan(self, plan: ExternalBuildPlan) -> Result<Self> {
        self.validate_workspace_plan(plan.workspace_plan())
    }

    pub fn validate_workspace_plan(self, plan: crate::ArtifactWorkspacePlan) -> Result<Self> {
        plan.validate()?;
        if self.workspace_peak_bytes > plan.maximum_workspace_bytes
            || self.scratch_peak_bytes > plan.maximum_scratch_bytes
            || self.scratch_peak_entries > plan.maximum_scratch_entries
            || self.final_written_bytes > plan.maximum_final_bytes
            || self.final_write_calls != u64::from(plan.final_file_count)
        {
            return Err(contract(
                "external workspace usage exceeds its frozen workspace plan",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct ExternalPublishedArtifacts {
    pub manifest: ArtifactManifest,
    pub output: ExternalIndexBuildOutput,
    pub workspace: ExternalWorkspaceUsage,
}

pub trait ExternalIndexBuilder: Debug + Send {
    /// Builds against the complete publication watermark frozen by the store.
    /// Providers must preserve it in `ExternalIndexBuildOutput` rather than
    /// synthesizing schema or policy generations from the source snapshot.
    fn build(
        self: Box<Self>,
        watermark: IndexWatermark,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput>;
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_BUILD_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::{self, Write};

    use cognivium_types::{Generation, ResourceId, TenantId};

    use super::*;
    use crate::DeltaOperation;

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug)]
    struct BytesEmitter(&'static [u8]);

    impl ArtifactFileEmitter for BytesEmitter {
        fn maximum_bytes(&self) -> u64 {
            self.0.len() as u64
        }

        fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
            output
                .write_all(self.0)
                .map_err(|error| StableError::new("TEST_IO", error.to_string()))
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        scratch: BTreeMap<ScratchId, ScratchArtifact>,
        finals: BTreeMap<String, ArtifactFile>,
    }

    impl MemoryWorkspace {
        fn emit(emitter: &mut dyn ArtifactFileEmitter) -> Result<Vec<u8>> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            if bytes.len() as u64 > emitter.maximum_bytes() {
                return Err(contract("emitter exceeded its declared maximum"));
            }
            Ok(bytes)
        }
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let bytes = Self::emit(emitter)?;
            self.next += 1;
            let artifact = ScratchArtifact {
                id: ScratchId::from_workspace(self.next),
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(BytesSource(bytes)),
            };
            self.scratch.insert(artifact.id, artifact.clone());
            Ok(artifact)
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            self.scratch
                .get(&id)
                .cloned()
                .ok_or_else(|| contract("scratch artifact is not owned"))
        }

        fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
            self.scratch
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| contract("scratch artifact is not owned"))
        }

        fn write_final(
            &mut self,
            name: &str,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            if self.finals.contains_key(name) {
                return Err(contract("final artifact name is duplicated"));
            }
            let bytes = Self::emit(emitter)?;
            let file = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            };
            self.finals.insert(name.to_owned(), file.clone());
            Ok(file)
        }
    }

    #[derive(Debug)]
    struct VecSource {
        shape: ExternalBuildSourceShape,
        values: std::vec::IntoIter<IndexDelta>,
    }

    impl IndexDeltaSource for VecSource {
        fn shape(&self) -> ExternalBuildSourceShape {
            self.shape
        }

        fn next(&mut self) -> Result<Option<IndexDelta>> {
            Ok(self.values.next())
        }
    }

    fn source(records: u64, bytes: u64) -> ExternalBuildSourceShape {
        ExternalBuildSourceShape {
            snapshot: CommitSeq(41),
            maximum_records: records,
            maximum_input_bytes: bytes,
            maximum_record_bytes: if records == 0 { 0 } else { bytes },
            maximum_text_bytes: 0,
        }
    }

    fn plan() -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(2_000_000, 0).unwrap(),
            run_memory_bytes: 1_000_000,
            maximum_scratch_bytes: 8_000_000,
            maximum_workspace_bytes: 12_000_000,
            maximum_scratch_entries: 16,
            maximum_final_bytes: 4_000_000,
            final_file_count: 3,
            fan_in: 4,
            maximum_runs: 8,
            maximum_merge_passes: 3,
        }
    }

    fn receipt() -> ExternalBuildReceipt {
        ExternalBuildReceipt {
            source_snapshot: CommitSeq(41),
            source_records: 100,
            source_bytes: 100_000,
            output_records: 90,
            spill_runs: 4,
            merge_passes: 1,
            scratch_peak_bytes: 2_000_000,
            scratch_peak_entries: 6,
            final_bytes: 1_000_000,
            final_file_count: 3,
            run_chain_digest: Digest::blake3(b"runs"),
        }
    }

    fn delta() -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(41),
            tenant: TenantId::parse("tenant").unwrap(),
            resource_id: ResourceId::parse("resource").unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(vec![1.0, 2.0]),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        }
    }

    #[test]
    fn source_plan_and_receipt_contracts_accept_only_bounded_shapes() {
        let source = source(100, 100_000);
        let watermark = IndexWatermark {
            base_seq: source.snapshot,
            delta_seq: source.snapshot,
            schema_generation: Generation(7),
            policy_generation: Generation(9),
        };
        assert_eq!(source.validate_watermark(watermark).unwrap(), watermark);
        assert_eq!(
            source
                .validate_watermark(IndexWatermark {
                    delta_seq: CommitSeq(source.snapshot.0 + 1),
                    ..watermark
                })
                .unwrap_err()
                .code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
        let plan = plan().validate(source).unwrap();
        receipt().validate(source, plan).unwrap();

        for invalid in [
            ExternalBuildSourceShape {
                maximum_records: 0,
                ..source
            },
            ExternalBuildSourceShape {
                maximum_input_bytes: 0,
                ..source
            },
            ExternalBuildSourceShape {
                maximum_record_bytes: 0,
                ..source
            },
        ] {
            assert_eq!(
                invalid.validate().unwrap_err().code,
                "INDEX_EXTERNAL_BUILD_CONTRACT"
            );
        }

        for invalid in [
            ExternalBuildPlan {
                memory: IndexMemoryEstimate::new(2_000_000, 1).unwrap(),
                ..plan
            },
            ExternalBuildPlan {
                run_memory_bytes: 0,
                ..plan
            },
            ExternalBuildPlan { fan_in: 1, ..plan },
            ExternalBuildPlan {
                fan_in: MAX_FAN_IN + 1,
                ..plan
            },
            ExternalBuildPlan {
                maximum_scratch_entries: plan.maximum_runs - 1,
                ..plan
            },
            ExternalBuildPlan {
                maximum_workspace_bytes: plan.maximum_scratch_bytes - 1,
                ..plan
            },
            ExternalBuildPlan {
                maximum_workspace_bytes: plan.maximum_scratch_bytes + plan.maximum_final_bytes + 1,
                ..plan
            },
            ExternalBuildPlan {
                maximum_scratch_bytes: u64::MAX,
                maximum_workspace_bytes: u64::MAX,
                ..plan
            },
        ] {
            assert_eq!(
                invalid.validate(source).unwrap_err().code,
                "INDEX_EXTERNAL_BUILD_CONTRACT"
            );
        }
    }

    #[test]
    fn projection_key_shape_is_source_bound_and_fail_closed() {
        let source_shape = source(2, 1_000);
        let projection = ExternalBuildProjection {
            provider: ProviderId::parse("builtin.test").unwrap(),
            config_digest: Digest::blake3(b"config"),
            source_snapshot: source_shape.snapshot,
            source_records: 2,
            source_bytes: 1_000,
            source_tenant_bytes: 12,
            source_resource_id_bytes: 16,
            maximum_tenant_bytes: 6,
            maximum_resource_id_bytes: 8,
            maximum_primary_records: 2,
            maximum_primary_payload_bytes: 800,
            maximum_primary_record_bytes: 400,
            maximum_primary_batch_memory_bytes: 900,
            maximum_auxiliary_records: 0,
            maximum_auxiliary_payload_bytes: 0,
            maximum_auxiliary_record_bytes: 0,
            projection_digest: Digest::blake3(b"projection"),
        };
        projection.validate(source_shape).unwrap();
        for invalid in [
            ExternalBuildProjection {
                source_tenant_bytes: 1,
                ..projection.clone()
            },
            ExternalBuildProjection {
                maximum_resource_id_bytes: 17,
                ..projection.clone()
            },
            ExternalBuildProjection {
                source_resource_id_bytes: 995,
                ..projection.clone()
            },
            ExternalBuildProjection {
                source_snapshot: CommitSeq(42),
                ..projection.clone()
            },
        ] {
            assert_eq!(
                invalid.validate(source_shape).unwrap_err().code,
                "INDEX_EXTERNAL_BUILD_CONTRACT"
            );
        }
        let empty_source = source(0, 0);
        assert_eq!(
            ExternalBuildProjection {
                source_snapshot: empty_source.snapshot,
                source_records: 0,
                source_bytes: 0,
                source_tenant_bytes: 1,
                source_resource_id_bytes: 0,
                maximum_tenant_bytes: 0,
                maximum_resource_id_bytes: 0,
                maximum_primary_records: 0,
                maximum_primary_payload_bytes: 0,
                maximum_primary_record_bytes: 0,
                maximum_primary_batch_memory_bytes: 0,
                maximum_auxiliary_records: 0,
                maximum_auxiliary_payload_bytes: 0,
                maximum_auxiliary_record_bytes: 0,
                ..projection
            }
            .validate(empty_source)
            .unwrap_err()
            .code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
    }

    #[test]
    fn every_receipt_resource_overrun_fails_closed() {
        let source = source(100, 100_000);
        let plan = plan();
        let invalid = [
            ExternalBuildReceipt {
                source_snapshot: CommitSeq(42),
                ..receipt()
            },
            ExternalBuildReceipt {
                source_records: 101,
                ..receipt()
            },
            ExternalBuildReceipt {
                source_bytes: 100_001,
                ..receipt()
            },
            ExternalBuildReceipt {
                output_records: 101,
                ..receipt()
            },
            ExternalBuildReceipt {
                spill_runs: 9,
                ..receipt()
            },
            ExternalBuildReceipt {
                merge_passes: 4,
                ..receipt()
            },
            ExternalBuildReceipt {
                scratch_peak_bytes: 8_000_001,
                ..receipt()
            },
            ExternalBuildReceipt {
                scratch_peak_entries: 17,
                ..receipt()
            },
            ExternalBuildReceipt {
                final_bytes: 4_000_001,
                ..receipt()
            },
            ExternalBuildReceipt {
                final_file_count: 2,
                ..receipt()
            },
        ];
        for receipt in invalid {
            assert_eq!(
                receipt.validate(source, plan).unwrap_err().code,
                "INDEX_EXTERNAL_BUILD_CONTRACT"
            );
        }
    }

    #[test]
    fn empty_source_and_receipt_have_one_canonical_shape() {
        let source = source(0, 0);
        let plan = plan();
        let empty = ExternalBuildReceipt {
            source_snapshot: source.snapshot,
            source_records: 0,
            source_bytes: 0,
            output_records: 0,
            spill_runs: 0,
            merge_passes: 0,
            scratch_peak_bytes: 0,
            scratch_peak_entries: 0,
            final_bytes: 96,
            final_file_count: 3,
            run_chain_digest: Digest::blake3(b"empty"),
        };
        empty.validate(source, plan).unwrap();
        assert_eq!(
            ExternalBuildReceipt {
                spill_runs: 1,
                ..empty
            }
            .validate(source, plan)
            .unwrap_err()
            .code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
    }

    #[test]
    fn successful_workspace_usage_must_match_the_build_receipt() {
        let receipt = receipt();
        let usage = ExternalWorkspaceUsage {
            workspace_peak_bytes: 3_000_000,
            scratch_peak_bytes: 2_000_000,
            scratch_peak_entries: 6,
            scratch_write_calls: 4,
            scratch_written_bytes: 3_000_000,
            scratch_open_calls: 7,
            scratch_read_calls: 20,
            scratch_read_bytes: 5_000_000,
            scratch_read_errors: 0,
            scratch_remove_calls: 4,
            final_write_calls: 3,
            final_written_bytes: 1_000_000,
            ..Default::default()
        };
        assert_eq!(usage.validate(&receipt).unwrap(), usage);
        for invalid in [
            ExternalWorkspaceUsage {
                workspace_peak_bytes: 1_999_999,
                ..usage
            },
            ExternalWorkspaceUsage {
                scratch_written_bytes: 1_999_999,
                ..usage
            },
            ExternalWorkspaceUsage {
                scratch_remove_calls: 3,
                ..usage
            },
            ExternalWorkspaceUsage {
                scratch_read_errors: 1,
                ..usage
            },
            ExternalWorkspaceUsage {
                final_write_calls: 2,
                ..usage
            },
            ExternalWorkspaceUsage {
                final_written_bytes: 999_999,
                ..usage
            },
        ] {
            assert_eq!(
                invalid.validate(&receipt).unwrap_err().code,
                "INDEX_EXTERNAL_BUILD_CONTRACT"
            );
        }
        assert_eq!(usage.validate_plan(plan()).unwrap(), usage);
        assert_eq!(
            ExternalWorkspaceUsage {
                workspace_peak_bytes: plan().maximum_workspace_bytes + 1,
                ..usage
            }
            .validate_plan(plan())
            .unwrap_err()
            .code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
    }

    #[test]
    fn object_safe_source_and_workspace_preserve_owned_lifecycles() {
        let mut source: Box<dyn IndexDeltaSource> = Box::new(VecSource {
            shape: source(1, 1_000),
            values: vec![delta()].into_iter(),
        });
        assert_eq!(source.shape().snapshot, CommitSeq(41));
        assert_eq!(
            source.next().unwrap().unwrap().resource_id.as_str(),
            "resource"
        );
        assert!(source.next().unwrap().is_none());

        let mut workspace: Box<dyn ArtifactBuildWorkspace> = Box::new(MemoryWorkspace::default());
        let scratch = workspace
            .write_scratch(&mut BytesEmitter(b"sorted-run"))
            .unwrap();
        assert_eq!(scratch.id.value(), 1);
        assert_eq!(scratch.bytes, 10);
        let reopened = workspace.open_scratch(scratch.id).unwrap();
        let mut bytes = vec![0; reopened.bytes as usize];
        reopened.source.read_exact_at(0, &mut bytes).unwrap();
        assert_eq!(bytes, b"sorted-run");
        workspace.remove_scratch(scratch.id).unwrap();
        assert_eq!(
            workspace.open_scratch(scratch.id).unwrap_err().code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
        let final_file = workspace
            .write_final("data.bin", &mut BytesEmitter(b"final"))
            .unwrap();
        assert_eq!(final_file.bytes, 5);
        assert_eq!(
            workspace
                .write_final("data.bin", &mut BytesEmitter(b"duplicate"))
                .unwrap_err()
                .code,
            "INDEX_EXTERNAL_BUILD_CONTRACT"
        );
    }
}
