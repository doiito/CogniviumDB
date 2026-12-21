use std::io::{Cursor, Read, Seek, Write};
use std::sync::Arc;

use cognivium_common::{Digest, MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::{CommitSeq, ResourceId};

use crate::encode_memory::EncodeMemoryPool;
use crate::format_v3::{
    EncodedGroupEntry, EncodedGroupParts, PrepareError, begin_encoded_segment,
    finish_encoded_segment, prepare_group, segment_fixed_estimate, write_group_into,
};
use crate::typed::{
    MAX_TYPED_FIELDS, MAX_TYPED_PROJECTED_ROW_BYTES, MAX_TYPED_PROJECTOR_SCRATCH_BYTES,
};
use crate::{
    ColumnCodecRegistry, ColumnarLimits, PayloadCodecUsage, PayloadCompression, PhysicalRow,
    PointFilterPolicy,
};

const BUFFER_FIXED_ESTIMATE: usize = 256;
const ROW_BUFFER_ESTIMATE: usize = 96;
const PREVIOUS_KEY_ESTIMATE: usize = 4 * std::mem::size_of::<usize>();
const FINISH_HASH_BUFFER_BYTES: usize = 128 * 1024;
const ENCODE_SCRATCH_MULTIPLIER: usize = 8;
const TYPED_SLOT_MEMORY_BYTES: usize = std::mem::size_of::<Option<crate::TypedColumnValue>>() + 256;

struct CompletedSegment<S> {
    sink: S,
    stats: SegmentEncodeStats,
    #[cfg(feature = "metadata-tail")]
    metadata: Option<crate::MetadataTailProof>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentEncodeStats {
    pub rows: usize,
    pub groups: usize,
    pub encoded_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_estimated_bytes: usize,
    pub maximum_buffered_admitted_bytes: usize,
    pub maximum_scratch_admitted_bytes: usize,
    pub filter_encoded_bytes: usize,
    pub maximum_filter_scratch_bytes: usize,
    pub typed_projection_encoded_bytes: usize,
    pub maximum_typed_projection_scratch_bytes: usize,
    pub payload_codec: PayloadCodecUsage,
    pub digest: Digest,
    pub crc32: u32,
}

#[derive(Debug)]
pub struct SortedSegmentEncoder<S = Cursor<Vec<u8>>> {
    limits: ColumnarLimits,
    sink: S,
    region_start: u64,
    entries: Vec<EncodedGroupEntry>,
    group: Vec<PhysicalRow>,
    row_count: usize,
    total_payload_bytes: usize,
    conservative_encoded_bytes: usize,
    logical_estimated_bytes: usize,
    current_buffered_estimated_bytes: usize,
    maximum_buffered_rows: usize,
    maximum_buffered_estimated_bytes: usize,
    maximum_buffered_admitted_bytes: usize,
    maximum_scratch_admitted_bytes: usize,
    min_commit: Option<CommitSeq>,
    max_commit: Option<CommitSeq>,
    previous: Option<(ResourceId, CommitSeq)>,
    failed: bool,
    codecs: Arc<ColumnCodecRegistry>,
    filter_encoded_bytes: usize,
    maximum_filter_scratch_bytes: usize,
    typed_projection_encoded_bytes: usize,
    maximum_typed_projection_scratch_bytes: usize,
    payload_codec: PayloadCodecUsage,
    encode_memory: EncodeMemoryPool,
    buffered_reservation: MemoryReservation,
    group_dynamic_bytes: usize,
    previous_key_bytes: usize,
    #[cfg(feature = "metadata-tail")]
    pub(crate) metadata_tail: Option<crate::metadata_tail::TailSpool>,
}

impl SortedSegmentEncoder<Cursor<Vec<u8>>> {
    pub fn new(limits: ColumnarLimits) -> Result<Self> {
        Self::with_sink(Cursor::new(Vec::new()), limits)
    }

    pub fn new_with_codecs(
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        Self::with_sink_and_codecs(Cursor::new(Vec::new()), limits, codecs)
    }

    pub fn finish(self) -> Result<(Vec<u8>, SegmentEncodeStats)> {
        self.finish_into()
            .map(|(sink, stats)| (sink.into_inner(), stats))
    }
}

impl<S: Read + Write + Seek> SortedSegmentEncoder<S> {
    pub fn with_sink(sink: S, limits: ColumnarLimits) -> Result<Self> {
        Self::with_sink_at(sink, 0, limits)
    }

    pub fn with_sink_and_codecs(
        sink: S,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        Self::with_sink_at_and_codecs(sink, 0, limits, codecs)
    }

    pub fn with_sink_at(sink: S, region_start: u64, limits: ColumnarLimits) -> Result<Self> {
        Self::with_sink_at_and_codecs(
            sink,
            region_start,
            limits,
            Arc::new(ColumnCodecRegistry::with_builtins()),
        )
    }

    pub fn with_sink_at_and_codecs(
        sink: S,
        region_start: u64,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        let memory_limit = maximum_encode_memory_bytes(&limits)?;
        let memory = EncodeMemoryPool::new(&SharedMemoryBudget::new(memory_limit));
        Self::with_sink_at_and_codecs_and_memory(sink, region_start, limits, codecs, memory)
    }

    pub fn with_sink_at_and_codecs_and_memory(
        sink: S,
        region_start: u64,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
        encode_memory: EncodeMemoryPool,
    ) -> Result<Self> {
        limits.validate()?;
        if let PointFilterPolicy::Algorithm { id, version } = limits.point_filter
            && codecs.filters().algorithm(id, version).is_none()
        {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "configured membership writer algorithm is not registered",
            ));
        }
        let payload_codec = match limits.payload_compression {
            PayloadCompression::Raw => None,
            PayloadCompression::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
            PayloadCompression::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
            PayloadCompression::Adaptive {
                codec_id,
                codec_version,
            } => Some(PageCodecKey::new(codec_id, codec_version)),
        };
        if let Some(key) = payload_codec
            && codecs.page_codecs().codec(key).is_none()
        {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "configured payload writer codec is not registered",
            ));
        }
        if payload_codec.is_some()
            && codecs
                .compression_probes()
                .probe(limits.payload_compression_probe)
                .is_none()
        {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "configured payload compression probe is not registered",
            ));
        }
        let row_group_rows = limits.row_group_rows;
        let fixed_buffer_bytes = fixed_buffer_estimate(&limits)?;
        let buffered_reservation = encode_memory.reserve_buffered(fixed_buffer_bytes)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(limits.max_row_groups)
            .map_err(|_| limit("columnar group directory allocation failed"))?;
        let mut group = Vec::new();
        group
            .try_reserve_exact(row_group_rows)
            .map_err(|_| limit("columnar row-group slot allocation failed"))?;
        let sink = begin_encoded_segment(sink, region_start)?;
        Ok(Self {
            limits,
            sink,
            region_start,
            entries,
            group,
            row_count: 0,
            total_payload_bytes: 0,
            conservative_encoded_bytes: segment_fixed_estimate()?,
            logical_estimated_bytes: BUFFER_FIXED_ESTIMATE,
            current_buffered_estimated_bytes: BUFFER_FIXED_ESTIMATE,
            maximum_buffered_rows: 0,
            maximum_buffered_estimated_bytes: BUFFER_FIXED_ESTIMATE,
            maximum_buffered_admitted_bytes: fixed_buffer_bytes,
            maximum_scratch_admitted_bytes: 0,
            min_commit: None,
            max_commit: None,
            previous: None,
            failed: false,
            codecs,
            filter_encoded_bytes: 0,
            maximum_filter_scratch_bytes: 0,
            typed_projection_encoded_bytes: 0,
            maximum_typed_projection_scratch_bytes: 0,
            payload_codec: PayloadCodecUsage::default(),
            encode_memory,
            buffered_reservation,
            group_dynamic_bytes: 0,
            previous_key_bytes: 0,
            #[cfg(feature = "metadata-tail")]
            metadata_tail: None,
        })
    }

    pub fn push(&mut self, row: PhysicalRow) -> Result<()> {
        if self.failed {
            return Err(state_error());
        }
        let result = self.push_inner(row);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub fn finish_into(self) -> Result<(S, SegmentEncodeStats)> {
        self.finish_into_observed(&mut |_, _| Ok(()))
    }

    /// Finish a V3 segment while streaming its bytes to an enclosing file proof.
    /// The observer receives the total segment length and each consecutive slice,
    /// from the finalized header to the footer. Discard its state on any error.
    #[doc(hidden)]
    pub fn finish_into_observed(
        self,
        observe: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<(S, SegmentEncodeStats)> {
        let completed = self.finish_internal(observe)?;
        #[cfg(feature = "metadata-tail")]
        if completed.metadata.is_some() {
            return Err(state_error());
        }
        Ok((completed.sink, completed.stats))
    }

    #[cfg(feature = "metadata-tail")]
    pub(crate) fn finish_metadata_tail(self) -> Result<(S, crate::MetadataTailEncodeStats)> {
        let completed = self.finish_internal(&mut |_, _| Ok(()))?;
        let metadata = completed.metadata.ok_or_else(state_error)?;
        Ok((
            completed.sink,
            crate::MetadataTailEncodeStats {
                segment: completed.stats,
                metadata,
            },
        ))
    }

    fn finish_internal(
        mut self,
        observe: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<CompletedSegment<S>> {
        if self.failed {
            return Err(state_error());
        }
        self.flush_group()?;
        let _scratch = self
            .encode_memory
            .reserve_scratch(FINISH_HASH_BUFFER_BYTES)?;
        self.maximum_scratch_admitted_bytes = self
            .maximum_scratch_admitted_bytes
            .max(FINISH_HASH_BUFFER_BYTES);
        let min_commit = self.min_commit.unwrap_or_default();
        let max_commit = self.max_commit.unwrap_or_default();
        #[cfg(feature = "metadata-tail")]
        let (finished, metadata) = if let Some(spool) = self.metadata_tail.take() {
            let (finished, metadata) = crate::metadata_tail::finish_segment(
                self.sink,
                spool,
                self.entries.len(),
                self.row_count,
                min_commit,
                max_commit,
                &self.limits,
                self.region_start,
            )?;
            (finished, Some(metadata))
        } else {
            (
                finish_encoded_segment(
                    self.sink,
                    &self.entries,
                    self.row_count,
                    (min_commit, max_commit),
                    &self.limits,
                    self.region_start,
                    observe,
                )?,
                None,
            )
        };
        #[cfg(not(feature = "metadata-tail"))]
        let finished = finish_encoded_segment(
            self.sink,
            &self.entries,
            self.row_count,
            (min_commit, max_commit),
            &self.limits,
            self.region_start,
            observe,
        )?;
        let stats = SegmentEncodeStats {
            rows: self.row_count,
            groups: self.entries.len(),
            encoded_bytes: finished.encoded_bytes,
            maximum_buffered_rows: self.maximum_buffered_rows,
            maximum_buffered_estimated_bytes: self.maximum_buffered_estimated_bytes,
            maximum_buffered_admitted_bytes: self.maximum_buffered_admitted_bytes,
            maximum_scratch_admitted_bytes: self.maximum_scratch_admitted_bytes,
            filter_encoded_bytes: self.filter_encoded_bytes,
            maximum_filter_scratch_bytes: self.maximum_filter_scratch_bytes,
            typed_projection_encoded_bytes: self.typed_projection_encoded_bytes,
            maximum_typed_projection_scratch_bytes: self.maximum_typed_projection_scratch_bytes,
            payload_codec: self.payload_codec,
            digest: finished.digest,
            crc32: finished.crc32,
        };
        Ok(CompletedSegment {
            sink: finished.sink,
            stats,
            #[cfg(feature = "metadata-tail")]
            metadata,
        })
    }

    pub const fn rows(&self) -> usize {
        self.row_count
    }

    pub const fn logical_estimated_bytes(&self) -> usize {
        self.logical_estimated_bytes
    }

    fn push_inner(&mut self, row: PhysicalRow) -> Result<()> {
        self.limits.validate_row(&row)?;
        let next_rows = self
            .row_count
            .checked_add(1)
            .ok_or_else(|| limit("row count overflow"))?;
        if next_rows > self.limits.max_rows {
            return Err(limit("row count exceeds configured maximum"));
        }
        let next_payload = self
            .total_payload_bytes
            .checked_add(row.payload.len())
            .ok_or_else(|| limit("payload byte count overflow"))?;
        if next_payload > self.limits.max_total_payload_bytes {
            return Err(limit("payload bytes exceed configured maximum"));
        }
        let next_conservative = self
            .conservative_encoded_bytes
            .checked_add(row.resource_id.as_str().len())
            .and_then(|value| value.checked_add(row.type_url.len()))
            .and_then(|value| value.checked_add(row.payload.len()))
            .and_then(|value| value.checked_add(64))
            .ok_or_else(|| limit("segment size estimate overflow"))?;
        if next_conservative > self.limits.max_segment_bytes {
            return Err(limit("segment size estimate exceeds configured maximum"));
        }
        let key = (&row.resource_id, row.commit_seq);
        if self
            .previous
            .as_ref()
            .is_some_and(|(id, commit)| (id, *commit) >= key)
        {
            return Err(corrupt("MVCC rows are not strictly ordered"));
        }
        let row_estimate = buffered_row_estimate(&row)?;
        let mut next_buffered = self
            .current_buffered_estimated_bytes
            .checked_add(row_estimate)
            .ok_or_else(|| limit("row group buffer estimate overflow"))?;
        if next_buffered > self.limits.max_decoded_row_group_bytes && !self.group.is_empty() {
            self.flush_group()?;
            next_buffered = BUFFER_FIXED_ESTIMATE
                .checked_add(row_estimate)
                .ok_or_else(|| limit("row group buffer estimate overflow"))?;
        }
        if next_buffered > self.limits.max_decoded_row_group_bytes {
            return Err(limit(
                "one decoded row exceeds the configured row-group memory limit",
            ));
        }
        let next_logical = self
            .logical_estimated_bytes
            .checked_add(row_estimate)
            .ok_or_else(|| limit("segment logical estimate overflow"))?;
        let next_previous_key_bytes = row
            .resource_id
            .as_str()
            .len()
            .checked_add(PREVIOUS_KEY_ESTIMATE)
            .ok_or_else(|| limit("row ordering key estimate overflow"))?;
        let growth = row_estimate
            .checked_add(next_previous_key_bytes)
            .ok_or_else(|| limit("row-group ownership estimate overflow"))?;
        self.encode_memory
            .grow_buffered(&mut self.buffered_reservation, growth)?;
        self.previous = Some((row.resource_id.clone(), row.commit_seq));
        self.min_commit = Some(
            self.min_commit
                .map_or(row.commit_seq, |value| value.min(row.commit_seq)),
        );
        self.max_commit = Some(
            self.max_commit
                .map_or(row.commit_seq, |value| value.max(row.commit_seq)),
        );
        self.row_count = next_rows;
        self.total_payload_bytes = next_payload;
        self.conservative_encoded_bytes = next_conservative;
        self.current_buffered_estimated_bytes = next_buffered;
        self.logical_estimated_bytes = next_logical;
        self.group.push(row);
        self.group_dynamic_bytes = self
            .group_dynamic_bytes
            .checked_add(row_estimate)
            .ok_or_else(|| limit("row-group ownership estimate overflow"))?;
        self.buffered_reservation.shrink(self.previous_key_bytes)?;
        self.previous_key_bytes = next_previous_key_bytes;
        self.maximum_buffered_admitted_bytes = self
            .maximum_buffered_admitted_bytes
            .max(self.buffered_reservation.bytes());
        self.maximum_buffered_rows = self.maximum_buffered_rows.max(self.group.len());
        self.maximum_buffered_estimated_bytes =
            self.maximum_buffered_estimated_bytes.max(next_buffered);
        if self.group.len() == self.limits.row_group_rows {
            self.flush_group()?;
        }
        Ok(())
    }

    fn flush_group(&mut self) -> Result<()> {
        if self.group.is_empty() {
            return Ok(());
        }
        let mut group = std::mem::take(&mut self.group);
        let first_row = self
            .row_count
            .checked_sub(group.len())
            .ok_or_else(|| corrupt("row group start underflow"))?;
        self.flush_rows(&group, first_row)?;
        self.buffered_reservation.shrink(self.group_dynamic_bytes)?;
        self.group_dynamic_bytes = 0;
        self.current_buffered_estimated_bytes = BUFFER_FIXED_ESTIMATE;
        group.clear();
        self.group = group;
        Ok(())
    }

    fn flush_rows(&mut self, rows: &[PhysicalRow], first_row: usize) -> Result<()> {
        if self.entries.len() >= self.limits.max_row_groups {
            return Err(limit("row group count exceeds configured maximum"));
        }
        let typed_pack_limit = self
            .limits
            .max_column_bytes
            .min(self.limits.max_row_group_bytes);
        let typed_scratch = self
            .codecs
            .typed_projections()
            .encode_scratch_memory_bound(rows, MAX_TYPED_FIELDS, typed_pack_limit)?;
        let scratch_bytes = encode_scratch_estimate(self.current_buffered_estimated_bytes)?
            .checked_add(typed_scratch)
            .ok_or_else(|| limit("columnar typed scratch estimate overflow"))?;
        let reservation = self.encode_memory.reserve_scratch(scratch_bytes)?;
        self.maximum_scratch_admitted_bytes =
            self.maximum_scratch_admitted_bytes.max(scratch_bytes);
        self.maximum_typed_projection_scratch_bytes = self
            .maximum_typed_projection_scratch_bytes
            .max(typed_scratch);
        let (block, usage) = match prepare_group(rows, &self.limits, &self.codecs) {
            Ok(prepared) => prepared,
            Err(PrepareError::TooLarge(_)) if rows.len() > 1 => {
                // All original rows remain charged. Each child reserves its own
                // scratch after the failed attempt's allocations have dropped.
                drop(reservation);
                let (left, right) = rows.split_at(rows.len() / 2);
                self.flush_rows(left, first_row)?;
                return self.flush_rows(right, first_row + left.len());
            }
            Err(error) => return Err(error.into_stable()),
        };
        self.write_block(block, first_row)?;
        self.payload_codec.saturating_merge(usage.payload_codec);
        let filter_bytes = usage.filter_bytes;
        self.filter_encoded_bytes = self
            .filter_encoded_bytes
            .checked_add(filter_bytes)
            .ok_or_else(|| limit("filter byte count overflow"))?;
        // During block assembly both the filter column and its output copy live.
        let scratch = filter_bytes
            .checked_mul(2)
            .ok_or_else(|| limit("filter scratch estimate overflow"))?;
        self.maximum_filter_scratch_bytes = self.maximum_filter_scratch_bytes.max(scratch);
        self.maximum_buffered_estimated_bytes = self.maximum_buffered_estimated_bytes.max(
            self.current_buffered_estimated_bytes
                .checked_add(scratch)
                .ok_or_else(|| limit("filter buffer estimate overflow"))?,
        );
        self.typed_projection_encoded_bytes = self
            .typed_projection_encoded_bytes
            .checked_add(usage.typed_projection_bytes)
            .ok_or_else(|| limit("typed projection byte count overflow"))?;
        let typed_assembly_scratch = usage
            .typed_projection_bytes
            .checked_mul(2)
            .ok_or_else(|| limit("typed projection scratch estimate overflow"))?;
        self.maximum_buffered_estimated_bytes = self.maximum_buffered_estimated_bytes.max(
            self.current_buffered_estimated_bytes
                .checked_add(scratch)
                .and_then(|bytes| bytes.checked_add(typed_assembly_scratch))
                .ok_or_else(|| limit("extension buffer estimate overflow"))?,
        );
        Ok(())
    }

    fn write_block(&mut self, block: EncodedGroupParts, first_row: usize) -> Result<()> {
        #[cfg(feature = "metadata-tail")]
        if let Some(spool) = self.metadata_tail.as_mut() {
            return crate::format_v3::write_group_into_tail(
                &mut self.sink,
                spool,
                &mut self.entries,
                block,
                first_row,
                self.region_start,
                &self.limits,
            );
        }
        write_group_into(
            &mut self.sink,
            &mut self.entries,
            block,
            first_row,
            self.region_start,
            &self.limits,
        )
    }
}

fn buffered_row_estimate(row: &PhysicalRow) -> Result<usize> {
    row.resource_id
        .as_str()
        .len()
        .checked_add(row.type_url.len())
        .and_then(|value| value.checked_add(row.payload.len()))
        .and_then(|value| value.checked_add(ROW_BUFFER_ESTIMATE))
        .ok_or_else(|| limit("row group buffer estimate overflow"))
}

fn fixed_buffer_estimate(limits: &ColumnarLimits) -> Result<usize> {
    limits
        .row_group_rows
        .checked_mul(std::mem::size_of::<PhysicalRow>())
        .and_then(|bytes| {
            limits
                .max_row_groups
                .checked_mul(std::mem::size_of::<EncodedGroupEntry>())
                .and_then(|entries| bytes.checked_add(entries))
        })
        .and_then(|bytes| bytes.checked_add(BUFFER_FIXED_ESTIMATE))
        .ok_or_else(|| limit("columnar encoder fixed buffer estimate overflow"))
}

fn encode_scratch_estimate(buffered_bytes: usize) -> Result<usize> {
    buffered_bytes
        .checked_mul(ENCODE_SCRATCH_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(FINISH_HASH_BUFFER_BYTES))
        .ok_or_else(|| limit("columnar encode scratch estimate overflow"))
}

pub fn maximum_encode_memory_bytes(limits: &ColumnarLimits) -> Result<usize> {
    fixed_buffer_estimate(limits)?
        .checked_add(limits.max_decoded_row_group_bytes)
        .and_then(|bytes| {
            limits
                .max_resource_id_bytes
                .checked_add(PREVIOUS_KEY_ESTIMATE)
                .and_then(|previous| bytes.checked_add(previous))
        })
        .and_then(|bytes| {
            encode_scratch_estimate(limits.max_decoded_row_group_bytes)
                .ok()
                .and_then(|scratch| {
                    maximum_typed_encode_scratch(limits)
                        .ok()
                        .and_then(|typed| scratch.checked_add(typed))
                })
                .and_then(|scratch| bytes.checked_add(scratch))
        })
        .ok_or_else(|| limit("isolated columnar encode memory limit overflow"))
}

fn maximum_typed_encode_scratch(limits: &ColumnarLimits) -> Result<usize> {
    let slots = limits
        .row_group_rows
        .checked_mul(MAX_TYPED_FIELDS)
        .and_then(|count| count.checked_mul(TYPED_SLOT_MEMORY_BYTES))
        .ok_or_else(|| limit("maximum typed slot estimate overflow"))?;
    let pack = limits
        .max_column_bytes
        .min(limits.max_row_group_bytes)
        .checked_mul(3)
        .ok_or_else(|| limit("maximum typed pack estimate overflow"))?;
    slots
        .checked_add(pack)
        .and_then(|bytes| bytes.checked_add(MAX_TYPED_PROJECTED_ROW_BYTES))
        .and_then(|bytes| bytes.checked_add(MAX_TYPED_PROJECTOR_SCRATCH_BYTES))
        .ok_or_else(|| limit("maximum typed encode scratch estimate overflow"))
}

fn state_error() -> StableError {
    StableError::new(
        "COLUMNAR_ENCODER_STATE",
        "failed columnar encoder cannot accept or finish rows",
    )
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_LIMIT", message)
}
