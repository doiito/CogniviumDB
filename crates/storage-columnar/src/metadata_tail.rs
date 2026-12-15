//! Opt-in V4 encoding and reading. Trusted Storage publication is a separate unit.
use std::fmt::Debug;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use cognivium_common::{Digest, Result, SharedMemoryBudget, StableError};
use cognivium_types::CommitSeq;

use crate::format_v3::FinishedSegment;
use crate::{
    ColumnCodecRegistry, ColumnarLimits, EncodeMemoryPool, PhysicalRow, SegmentEncodeStats,
    SortedSegmentEncoder, maximum_encode_memory_bytes,
};

pub(crate) const HEADER_BYTES: usize = 64;
pub(crate) const METADATA_HEADER_BYTES: usize = 32;
pub(crate) const RECORD_HEADER_BYTES: usize = 64;
pub(crate) const FOOTER_BYTES: usize = 128;
pub(crate) const METADATA_DOMAIN: &[u8] = b"CogniviumDB columnar metadata tail v4\0";
const HASH_BUFFER_BYTES: usize = 128 * 1024;
mod options;
pub(crate) mod read;
mod stream;
pub(crate) mod wire;

pub use options::MetadataTailReadOptions;

/// Both proofs must originate from the same trusted immutable parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedMetadataTailIntegrity {
    pub segment: crate::ExpectedSegmentIntegrity,
    pub metadata: MetadataTailProof,
}

/// Owned readback after metadata production has ended.
pub trait MetadataSpoolReader: Read + Seek + Send {}
impl<T: Read + Seek + Send> MetadataSpoolReader for T {}

/// Owner-supplied staging, separate from the final data sink.
///
/// Implementations must admit and retain their own memory, physical bytes,
/// namespace, keys, original I/O context and cleanup owner. `len` must be a cheap
/// logical-byte count. `append` adds all bytes or fails. Finishing consumes write
/// permission and returns exactly those bytes at offset zero, with no suffix.
/// Production implementations must support more metadata than fits in memory.
pub trait MetadataSpool: Debug + Send {
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn finish_writing(self: Box<Self>) -> io::Result<Box<dyn MetadataSpoolReader>>;
}

#[derive(Debug)]
pub(crate) struct TailSpool {
    pub io: Box<dyn MetadataSpool>,
    pub records_bytes: u64,
}

/// Must be bound by the same trusted parent as the physical artifact identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataTailProof {
    pub root: Digest,
    pub metadata_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataTailEncodeStats {
    pub segment: SegmentEncodeStats,
    pub metadata: MetadataTailProof,
}

/// Explicit V4 writer, retaining the original group bytes and query locality.
///
/// This capability is gated by `metadata-tail`. Existing constructors keep the
/// original layout. Storage must not publish V4 until its reader and trusted
/// metadata-proof binding are available and validated.
#[derive(Debug)]
pub struct MetadataTailEncoder<S: Read + Write + Seek> {
    core: SortedSegmentEncoder<S>,
}

impl<S: Read + Write + Seek> MetadataTailEncoder<S> {
    pub fn with_sink(
        sink: S,
        spool: Box<dyn MetadataSpool>,
        limits: ColumnarLimits,
    ) -> Result<Self> {
        let memory = SharedMemoryBudget::new(maximum_encode_memory_bytes(&limits)?);
        Self::with_sink_at_and_codecs_and_memory(
            sink,
            spool,
            0,
            limits,
            Arc::new(ColumnCodecRegistry::with_builtins()),
            EncodeMemoryPool::new(&memory),
        )
    }

    pub fn with_sink_at_and_codecs_and_memory(
        sink: S,
        spool: Box<dyn MetadataSpool>,
        region_start: u64,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
        memory: EncodeMemoryPool,
    ) -> Result<Self> {
        limits.validate()?;
        if !spool.is_empty() {
            return Err(limit("metadata spool must start empty"));
        }
        if limits.max_segment_bytes < HEADER_BYTES + METADATA_HEADER_BYTES + FOOTER_BYTES {
            return Err(limit("metadata-tail fixed bytes exceed segment limit"));
        }
        let mut core = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
            sink,
            region_start,
            limits,
            codecs,
            memory,
        )?;
        core.metadata_tail = Some(TailSpool {
            io: spool,
            records_bytes: 0,
        });
        Ok(Self { core })
    }

    pub fn push(&mut self, row: PhysicalRow) -> Result<()> {
        self.core.push(row)
    }

    pub fn rows(&self) -> usize {
        self.core.rows()
    }

    /// Logical row estimate; the actual encoded limit also includes the tail.
    pub fn logical_estimated_bytes(&self) -> usize {
        self.core.logical_estimated_bytes()
    }

    pub fn finish_into(self) -> Result<(S, MetadataTailEncodeStats)> {
        self.core.finish_metadata_tail()
    }
}

pub(crate) fn limit(message: &str) -> StableError {
    StableError::new("COLUMNAR_LIMIT", message)
}

fn io_error(error: io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

pub(crate) fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn u64_value(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("metadata-tail size exceeds u64"))
}

fn u32_value(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("metadata-tail count exceeds u32"))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_segment<S: Read + Write + Seek>(
    mut sink: S,
    spool: TailSpool,
    groups: usize,
    rows: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    limits: &ColumnarLimits,
    region_start: u64,
) -> Result<(FinishedSegment<S>, MetadataTailProof)> {
    if spool.io.len() != spool.records_bytes {
        return Err(limit("metadata spool length changed"));
    }
    let metadata_offset = sink
        .stream_position()
        .map_err(io_error)?
        .checked_sub(region_start)
        .filter(|offset| *offset >= HEADER_BYTES as u64)
        .ok_or_else(|| limit("metadata-tail sink position is invalid"))?;
    let metadata_bytes = spool
        .records_bytes
        .checked_add(METADATA_HEADER_BYTES as u64)
        .ok_or_else(|| limit("metadata-tail length overflow"))?;
    let total = metadata_offset
        .checked_add(metadata_bytes)
        .and_then(|bytes| bytes.checked_add(FOOTER_BYTES as u64))
        .ok_or_else(|| limit("metadata-tail segment length overflow"))?;
    if total > u64_value(limits.max_segment_bytes)? {
        return Err(limit("metadata-tail segment exceeds configured maximum"));
    }
    let mut header = [0; HEADER_BYTES];
    header[..8].copy_from_slice(b"CVCLSG04");
    header[8..10].copy_from_slice(&4u16.to_le_bytes());
    put_u64(&mut header, 12, 1);
    put_u32(&mut header, 20, u32_value(groups)?);
    put_u64(&mut header, 24, u64_value(rows)?);
    put_u64(&mut header, 32, min_commit.0);
    put_u64(&mut header, 40, max_commit.0);
    put_u64(&mut header, 48, metadata_offset);
    let crc = cognivium_common::checksum::hash(&header[..56]);
    put_u32(&mut header, 56, crc);
    sink.seek(SeekFrom::Start(region_start)).map_err(io_error)?;
    sink.write_all(&header).map_err(io_error)?;
    sink.flush().map_err(io_error)?;
    sink.seek(SeekFrom::Start(region_start)).map_err(io_error)?;

    let count = usize::try_from(metadata_offset.min(HASH_BUFFER_BYTES as u64))
        .map_err(|_| limit("metadata-tail hash buffer exceeds address space"))?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(count)
        .map_err(|_| limit("metadata-tail hash allocation failed"))?;
    if buffer.capacity() != count {
        return Err(limit("metadata-tail hash capacity differs from admission"));
    }
    buffer.resize(count, 0);
    let mut content = blake3::Hasher::new();
    let mut file_crc = cognivium_common::checksum::Hasher::new();
    let mut remaining = metadata_offset;
    while remaining != 0 {
        let count = remaining.min(buffer.len() as u64) as usize;
        sink.read_exact(&mut buffer[..count]).map_err(io_error)?;
        content.update(&buffer[..count]);
        file_crc.update(&buffer[..count]);
        remaining -= count as u64;
    }
    let mut metadata_header = [0; METADATA_HEADER_BYTES];
    metadata_header[..8].copy_from_slice(b"CVCLMD04");
    metadata_header[8..10].copy_from_slice(&4u16.to_le_bytes());
    put_u32(&mut metadata_header, 12, u32_value(groups)?);
    put_u64(&mut metadata_header, 16, spool.records_bytes);
    let crc = cognivium_common::checksum::hash(&metadata_header[..28]);
    put_u32(&mut metadata_header, 28, crc);
    sink.write_all(&metadata_header).map_err(io_error)?;
    content.update(&metadata_header);
    file_crc.update(&metadata_header);
    let mut metadata_root = blake3::Hasher::new();
    metadata_root.update(METADATA_DOMAIN);
    metadata_root.update(&header);
    metadata_root.update(&metadata_header);
    let mut remaining = spool.records_bytes;
    let mut input = spool.io.finish_writing().map_err(io_error)?;
    if input.stream_position().map_err(io_error)? != 0 {
        return Err(limit("metadata spool readback must start at zero"));
    }
    while remaining != 0 {
        let requested = remaining.min(buffer.len() as u64) as usize;
        let count = input.read(&mut buffer[..requested]).map_err(io_error)?;
        if count == 0 || count > requested {
            return Err(limit("metadata spool readback length is invalid"));
        }
        sink.write_all(&buffer[..count]).map_err(io_error)?;
        content.update(&buffer[..count]);
        file_crc.update(&buffer[..count]);
        metadata_root.update(&buffer[..count]);
        remaining -= count as u64;
    }
    if input.read(&mut [0; 1]).map_err(io_error)? != 0 {
        return Err(limit("metadata spool has an unexpected suffix"));
    }
    drop(input);
    let root = metadata_root.finalize();
    let mut footer = [0; FOOTER_BYTES];
    footer[..8].copy_from_slice(b"CVCLFT04");
    put_u64(&mut footer, 8, metadata_offset);
    put_u64(&mut footer, 16, metadata_bytes);
    put_u64(&mut footer, 24, total);
    footer[32..64].copy_from_slice(content.finalize().as_bytes());
    footer[64..96].copy_from_slice(root.as_bytes());
    let mut footer_crc = cognivium_common::checksum::Hasher::new();
    footer_crc.update(&footer[..120]);
    footer_crc.update(&footer[124..]);
    put_u32(&mut footer, 120, footer_crc.finalize());
    sink.write_all(&footer).map_err(io_error)?;
    sink.flush().map_err(io_error)?;
    content.update(&footer);
    file_crc.update(&footer);
    Ok((
        FinishedSegment {
            sink,
            encoded_bytes: usize::try_from(total)
                .map_err(|_| limit("metadata-tail file exceeds address space"))?,
            digest: Digest {
                algorithm: "blake3".into(),
                value: content.finalize().to_hex().to_string(),
            },
            crc32: file_crc.finalize(),
        },
        MetadataTailProof {
            root: Digest {
                algorithm: "blake3".into(),
                value: root.to_hex().to_string(),
            },
            metadata_bytes,
        },
    ))
}

#[cfg(test)]
mod tests;
