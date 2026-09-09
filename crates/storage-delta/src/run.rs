use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_columnar::{
    ColumnarLimits, PhysicalRow, RowGroupCachePool, SegmentCursor, SegmentEncodeStats,
    SegmentReader, SortedSegmentEncoder,
};
use cognivium_types::{CommitSeq, ResourceId};

const RUN_MAGIC: &[u8; 8] = b"CVDLRN01";
const FOOTER_MAGIC: &[u8; 8] = b"CVDLFT01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FEATURES: u64 = 0;
const HEADER_LEN: usize = 72;
const FOOTER_LEN: usize = 52;
const HASH_BUFFER_BYTES: usize = 128 * 1024;

pub const MAX_RUN_LEVEL: u8 = 31;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunEncodeStats {
    pub rows: usize,
    pub groups: usize,
    pub encoded_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_estimated_bytes: usize,
    pub digest: Digest,
    pub crc32: u32,
}

#[derive(Debug)]
pub struct SortedRunEncoder<S = Cursor<Vec<u8>>> {
    inner: SortedSegmentEncoder<S>,
    coverage_start: CommitSeq,
    coverage_end: CommitSeq,
    level: u8,
    failed: bool,
}

impl SortedRunEncoder<Cursor<Vec<u8>>> {
    pub fn new(
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<Self> {
        Self::with_sink(
            Cursor::new(Vec::new()),
            coverage_start,
            coverage_end,
            level,
            limits,
        )
    }

    pub fn finish(self) -> Result<(Vec<u8>, RunEncodeStats)> {
        self.finish_into()
            .map(|(sink, stats)| (sink.into_inner(), stats))
    }
}

impl<S: Read + Write + Seek> SortedRunEncoder<S> {
    pub fn with_sink(
        mut sink: S,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<Self> {
        validate_envelope(coverage_start, coverage_end, level)?;
        if sink.seek(SeekFrom::End(0)).map_err(io_error)? != 0 {
            return Err(StableError::new(
                "DELTA_RUN_ENCODER_SINK",
                "delta run sink must initially be empty",
            ));
        }
        sink.seek(SeekFrom::Start(0)).map_err(io_error)?;
        sink.write_all(&[0; HEADER_LEN]).map_err(io_error)?;
        Ok(Self {
            inner: SortedSegmentEncoder::with_sink_at(sink, HEADER_LEN as u64, limits)?,
            coverage_start,
            coverage_end,
            level,
            failed: false,
        })
    }

    pub fn push(&mut self, row: PhysicalRow) -> Result<()> {
        if self.failed {
            return Err(encoder_state_error());
        }
        let result = if row.commit_seq < self.coverage_start || row.commit_seq > self.coverage_end {
            Err(StableError::new(
                "INVALID_DELTA_RUN",
                "delta run row is outside its coverage",
            ))
        } else {
            self.inner.push(row)
        };
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub fn finish_into(self) -> Result<(S, RunEncodeStats)> {
        if self.failed {
            return Err(encoder_state_error());
        }
        let coverage_start = self.coverage_start;
        let coverage_end = self.coverage_end;
        let level = self.level;
        let (sink, inner) = self.inner.finish_into()?;
        finish_run_sink(sink, inner, coverage_start, coverage_end, level)
    }
}

fn finish_run_sink<S: Read + Write + Seek>(
    mut sink: S,
    inner: SegmentEncodeStats,
    coverage_start: CommitSeq,
    coverage_end: CommitSeq,
    level: u8,
) -> Result<(S, RunEncodeStats)> {
    let footer_offset = HEADER_LEN
        .checked_add(inner.encoded_bytes)
        .ok_or_else(|| limit("run footer offset overflow"))?;
    let total_length = footer_offset
        .checked_add(FOOTER_LEN)
        .ok_or_else(|| limit("run size overflow"))?;
    if sink.stream_position().map_err(io_error)? != to_u64(footer_offset)? {
        return Err(corrupt("run inner sink length is inconsistent"));
    }

    let mut header = [0u8; HEADER_LEN];
    header[..8].copy_from_slice(RUN_MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u64(&mut header, 12, FEATURES);
    header[20] = level;
    put_u64(&mut header, 24, coverage_start.0);
    put_u64(&mut header, 32, coverage_end.0);
    put_u64(&mut header, 40, to_u64(inner.rows)?);
    put_u64(&mut header, 48, to_u64(inner.encoded_bytes)?);
    let header_crc = crc32fast::hash(&header[..64]);
    put_u32(&mut header, 64, header_crc);
    sink.seek(SeekFrom::Start(0)).map_err(io_error)?;
    sink.write_all(&header).map_err(io_error)?;
    sink.flush().map_err(io_error)?;

    sink.seek(SeekFrom::Start(0)).map_err(io_error)?;
    let mut envelope_hasher = blake3::Hasher::new();
    let mut file_hasher = blake3::Hasher::new();
    let mut file_crc = crc32fast::Hasher::new();
    let mut remaining = footer_offset;
    let mut buffer = vec![0u8; HASH_BUFFER_BYTES.min(remaining.max(1))];
    while remaining > 0 {
        let requested = buffer.len().min(remaining);
        sink.read_exact(&mut buffer[..requested])
            .map_err(io_error)?;
        envelope_hasher.update(&buffer[..requested]);
        file_hasher.update(&buffer[..requested]);
        file_crc.update(&buffer[..requested]);
        remaining -= requested;
    }

    let mut footer = [0u8; FOOTER_LEN];
    footer[..8].copy_from_slice(FOOTER_MAGIC);
    put_u64(&mut footer, 8, to_u64(total_length)?);
    footer[16..48].copy_from_slice(envelope_hasher.finalize().as_bytes());
    let footer_crc = crc32fast::hash(&footer[..48]);
    put_u32(&mut footer, 48, footer_crc);
    sink.write_all(&footer).map_err(io_error)?;
    sink.flush().map_err(io_error)?;
    file_hasher.update(&footer);
    file_crc.update(&footer);
    let digest = Digest {
        algorithm: "blake3".into(),
        value: file_hasher.finalize().to_hex().to_string(),
    };
    Ok((
        sink,
        RunEncodeStats {
            rows: inner.rows,
            groups: inner.groups,
            encoded_bytes: total_length,
            maximum_buffered_rows: inner.maximum_buffered_rows,
            maximum_buffered_estimated_bytes: inner.maximum_buffered_estimated_bytes,
            digest,
            crc32: file_crc.finalize(),
        },
    ))
}

#[derive(Debug, Clone)]
pub struct ImmutableRun {
    bytes: Arc<[u8]>,
    reader: SegmentReader,
    limits: ColumnarLimits,
    coverage_start: CommitSeq,
    coverage_end: CommitSeq,
    level: u8,
}

impl ImmutableRun {
    pub fn build(
        mut rows: Vec<PhysicalRow>,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<(Vec<u8>, Self)> {
        rows.sort_by(|left, right| {
            (&left.resource_id, left.commit_seq).cmp(&(&right.resource_id, right.commit_seq))
        });
        Self::build_sorted(rows, coverage_start, coverage_end, level, limits)
    }

    pub fn build_sorted(
        rows: Vec<PhysicalRow>,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<(Vec<u8>, Self)> {
        let bytes = Self::encode_sorted(rows, coverage_start, coverage_end, level, limits.clone())?;
        let run = Self::open(bytes.clone(), limits)?;
        Ok((bytes, run))
    }

    pub fn encode_sorted(
        rows: Vec<PhysicalRow>,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<Vec<u8>> {
        validate_envelope(coverage_start, coverage_end, level)?;
        let mut encoder = SortedRunEncoder::new(coverage_start, coverage_end, level, limits)?;
        for row in rows {
            encoder.push(row)?;
        }
        encoder.finish().map(|(bytes, _)| bytes)
    }

    pub fn open(bytes: Vec<u8>, limits: ColumnarLimits) -> Result<Self> {
        let cache = RowGroupCachePool::from_limits(&limits)?;
        Self::open_with_cache(bytes, limits, cache)
    }

    pub fn open_with_cache(
        bytes: Vec<u8>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        limits.validate()?;
        let maximum = limits
            .max_segment_bytes
            .checked_add(HEADER_LEN + FOOTER_LEN)
            .ok_or_else(|| limit("run byte limit overflow"))?;
        if bytes.len() > maximum {
            return Err(limit("run exceeds configured byte limit"));
        }
        if bytes.len() < HEADER_LEN + FOOTER_LEN {
            return Err(corrupt("run is truncated"));
        }
        if bytes.get(..8) != Some(RUN_MAGIC.as_slice()) {
            return Err(corrupt("run magic is invalid"));
        }
        if read_u16(&bytes, 8)? != MAJOR || read_u16(&bytes, 10)? > MINOR {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "delta run version is unsupported",
            ));
        }
        if read_u64(&bytes, 12)? != FEATURES {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "delta run requires unknown features",
            ));
        }
        if bytes.get(21..24) != Some(&[0, 0, 0])
            || bytes.get(56..64) != Some(&[0; 8])
            || read_u32(&bytes, 68)? != 0
            || read_u32(&bytes, 64)? != crc32fast::hash(&bytes[..64])
        {
            return Err(corrupt("run header checksum or reserved bytes are invalid"));
        }
        let level = bytes[20];
        let coverage_start = CommitSeq(read_u64(&bytes, 24)?);
        let coverage_end = CommitSeq(read_u64(&bytes, 32)?);
        validate_envelope(coverage_start, coverage_end, level)?;
        let row_count = to_usize(read_u64(&bytes, 40)?)?;
        let inner_length = to_usize(read_u64(&bytes, 48)?)?;
        if row_count > limits.max_rows || inner_length > limits.max_segment_bytes {
            return Err(limit("run declared size exceeds configured limits"));
        }
        let footer_offset = HEADER_LEN
            .checked_add(inner_length)
            .ok_or_else(|| corrupt("run inner range overflow"))?;
        if footer_offset.checked_add(FOOTER_LEN) != Some(bytes.len()) {
            return Err(corrupt("run inner length is inconsistent"));
        }
        verify_footer(&bytes, footer_offset)?;
        let bytes: Arc<[u8]> = Arc::from(bytes);
        let reader = SegmentReader::open_shared_region_with_cache(
            bytes.clone(),
            HEADER_LEN..footer_offset,
            limits.clone(),
            cache,
        )?;
        if reader.row_count() != row_count {
            return Err(corrupt("run row count does not match inner segment"));
        }
        validate_reader_coverage(&reader, coverage_start, coverage_end)?;
        Ok(Self {
            bytes,
            reader,
            limits,
            coverage_start,
            coverage_end,
            level,
        })
    }

    pub const fn coverage_start(&self) -> CommitSeq {
        self.coverage_start
    }

    pub const fn coverage_end(&self) -> CommitSeq {
        self.coverage_end
    }

    pub const fn level(&self) -> u8 {
        self.level
    }

    pub const fn row_count(&self) -> usize {
        self.reader.row_count()
    }

    pub const fn min_commit(&self) -> CommitSeq {
        self.reader.min_commit()
    }

    pub const fn max_commit(&self) -> CommitSeq {
        self.reader.max_commit()
    }

    pub fn encoded_len(&self) -> usize {
        self.bytes.len()
    }

    pub fn reader(&self) -> &SegmentReader {
        &self.reader
    }

    pub fn cursor(&self) -> SegmentCursor {
        self.reader.cursor()
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        self.reader.visible(id, snapshot)
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        self.reader.all_rows()
    }

    pub fn verify(&self) -> Result<()> {
        let reopened = Self::open(self.bytes.to_vec(), self.limits.clone())?;
        if reopened.coverage_start != self.coverage_start
            || reopened.coverage_end != self.coverage_end
            || reopened.level != self.level
        {
            return Err(corrupt("run verification metadata changed"));
        }
        Ok(())
    }
}

fn validate_envelope(start: CommitSeq, end: CommitSeq, level: u8) -> Result<()> {
    if start.0 == 0 || start > end || level > MAX_RUN_LEVEL {
        return Err(StableError::new(
            "INVALID_DELTA_RUN",
            "delta run coverage or level is invalid",
        ));
    }
    Ok(())
}

fn validate_reader_coverage(
    reader: &SegmentReader,
    start: CommitSeq,
    end: CommitSeq,
) -> Result<()> {
    if reader.row_count() > 0 && (reader.min_commit() < start || reader.max_commit() > end) {
        return Err(corrupt("run rows are outside the declared coverage"));
    }
    let mut cursor = reader.cursor();
    let mut count = 0usize;
    while let Some(row) = cursor.next_row()? {
        if row.commit_seq < start || row.commit_seq > end {
            return Err(corrupt("run row is outside the declared coverage"));
        }
        count = count
            .checked_add(1)
            .ok_or_else(|| corrupt("run row count overflow"))?;
    }
    if count != reader.row_count() {
        return Err(corrupt("run cursor count is inconsistent"));
    }
    Ok(())
}

fn verify_footer(bytes: &[u8], offset: usize) -> Result<()> {
    if bytes.get(offset..offset + 8) != Some(FOOTER_MAGIC.as_slice())
        || to_usize(read_u64(bytes, offset + 8)?)? != bytes.len()
        || bytes.get(offset + 16..offset + 48)
            != Some(blake3::hash(&bytes[..offset]).as_bytes().as_slice())
        || read_u32(bytes, offset + 48)? != crc32fast::hash(&bytes[offset..offset + 48])
    {
        return Err(corrupt("run footer or strong digest is invalid"));
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, offset)?))
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| corrupt("run offset overflow"))?;
    bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("run integer is truncated"))?
        .try_into()
        .map_err(|_| corrupt("run integer has invalid length"))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("run value exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit("run value exceeds address space"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("DELTA_RUN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("DELTA_RUN_LIMIT", message)
}

fn encoder_state_error() -> StableError {
    StableError::new(
        "DELTA_RUN_ENCODER_STATE",
        "failed delta run encoder cannot accept or finish rows",
    )
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}
