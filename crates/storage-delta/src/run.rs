use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Digest, Result, SharedMemoryBudget, StableError};
use cognivium_storage_columnar::{
    ByteSource, ColumnCodecRegistry, ColumnarLimits, EncodeMemoryPool, ExpectedSegmentIntegrity,
    MemoryByteSource, PhysicalRow, RowGroupCachePool, SegmentCursor, SegmentEncodeStats,
    SegmentReader, SortedSegmentEncoder, maximum_encode_memory_bytes, read_source_bytes,
    validate_source_region,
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
    pub maximum_buffered_admitted_bytes: usize,
    pub maximum_scratch_admitted_bytes: usize,
    pub digest: Digest,
    pub crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedRunIntegrity {
    pub digest: Digest,
    pub crc32: u32,
    pub row_count: usize,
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
        sink: S,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
    ) -> Result<Self> {
        Self::with_sink_and_codecs(
            sink,
            coverage_start,
            coverage_end,
            level,
            limits,
            Arc::new(ColumnCodecRegistry::with_builtins()),
        )
    }

    pub fn with_sink_and_codecs(
        sink: S,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        let memory_limit = maximum_encode_memory_bytes(&limits)?;
        let encode_memory = EncodeMemoryPool::new(&SharedMemoryBudget::new(memory_limit));
        Self::with_sink_and_codecs_and_memory(
            sink,
            coverage_start,
            coverage_end,
            level,
            limits,
            codecs,
            encode_memory,
        )
    }

    pub fn with_sink_and_codecs_and_memory(
        mut sink: S,
        coverage_start: CommitSeq,
        coverage_end: CommitSeq,
        level: u8,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
        encode_memory: EncodeMemoryPool,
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
            inner: SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
                sink,
                HEADER_LEN as u64,
                limits,
                codecs,
                encode_memory,
            )?,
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
        let rows = self.inner.rows();
        let mut proof = RunProof::new();
        let (sink, inner) = self.inner.finish_into_observed(&mut |length, bytes| {
            if proof.length.is_none() {
                proof.header = run_header(
                    self.coverage_start,
                    self.coverage_end,
                    self.level,
                    rows,
                    length,
                )?;
                proof.hash.update(&proof.header);
                proof.crc.update(&proof.header);
                proof.length = Some(length);
            }
            proof.observed = proof
                .observed
                .checked_add(bytes.len())
                .ok_or_else(|| limit("observed run length overflow"))?;
            if proof.length != Some(length) || proof.observed > length {
                return Err(corrupt("run proof received inconsistent segment length"));
            }
            proof.hash.update(bytes);
            proof.crc.update(bytes);
            Ok(())
        })?;
        if inner.rows != rows
            || proof.length != Some(inner.encoded_bytes)
            || proof.observed != inner.encoded_bytes
        {
            return Err(corrupt("run proof does not cover the entire segment"));
        }
        finish_run_sink(sink, inner, proof)
    }
}

struct RunProof {
    header: [u8; HEADER_LEN],
    length: Option<usize>,
    observed: usize,
    hash: blake3::Hasher,
    crc: cognivium_common::checksum::Hasher,
}

impl RunProof {
    fn new() -> Self {
        Self {
            header: [0; HEADER_LEN],
            length: None,
            observed: 0,
            hash: blake3::Hasher::new(),
            crc: cognivium_common::checksum::Hasher::new(),
        }
    }
}

fn run_header(
    coverage_start: CommitSeq,
    coverage_end: CommitSeq,
    level: u8,
    rows: usize,
    length: usize,
) -> Result<[u8; HEADER_LEN]> {
    let mut header = [0u8; HEADER_LEN];
    header[..8].copy_from_slice(RUN_MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u64(&mut header, 12, FEATURES);
    header[20] = level;
    put_u64(&mut header, 24, coverage_start.0);
    put_u64(&mut header, 32, coverage_end.0);
    put_u64(&mut header, 40, to_u64(rows)?);
    put_u64(&mut header, 48, to_u64(length)?);
    let header_crc = cognivium_common::checksum::hash(&header[..64]);
    put_u32(&mut header, 64, header_crc);
    Ok(header)
}

fn finish_run_sink<S: Write + Seek>(
    mut sink: S,
    inner: SegmentEncodeStats,
    proof: RunProof,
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

    sink.seek(SeekFrom::Start(0)).map_err(io_error)?;
    sink.write_all(&proof.header).map_err(io_error)?;
    sink.flush().map_err(io_error)?;
    let end = to_u64(footer_offset)?;
    if sink.seek(SeekFrom::Start(end)).map_err(io_error)? != end {
        return Err(corrupt("run footer seek returned unexpected position"));
    }
    let mut file_hasher = proof.hash;
    let mut file_crc = proof.crc;
    let mut footer = [0u8; FOOTER_LEN];
    footer[..8].copy_from_slice(FOOTER_MAGIC);
    put_u64(&mut footer, 8, to_u64(total_length)?);
    // finalize borrows the prefix state. Continue with the footer for the file proof.
    footer[16..48].copy_from_slice(file_hasher.finalize().as_bytes());
    let footer_crc = cognivium_common::checksum::hash(&footer[..48]);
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
            maximum_buffered_admitted_bytes: inner.maximum_buffered_admitted_bytes,
            maximum_scratch_admitted_bytes: inner.maximum_scratch_admitted_bytes,
            digest,
            crc32: file_crc.finalize(),
        },
    ))
}

#[derive(Debug, Clone)]
pub struct ImmutableRun {
    source: Arc<dyn ByteSource>,
    region_start: u64,
    region_end: u64,
    reader: SegmentReader,
    limits: ColumnarLimits,
    coverage_start: CommitSeq,
    coverage_end: CommitSeq,
    level: u8,
    file_digest: Digest,
    file_crc32: u32,
    codecs: Arc<ColumnCodecRegistry>,
}

enum RunOpen {
    Full,
    Manifest(ExpectedRunIntegrity),
    PublishedV3,
}

impl ImmutableRun {
    /// A Run's embedded columnar region is not its complete physical object.
    pub fn physical_backup_input(
        &self,
    ) -> Option<cognivium_storage_columnar::PhysicalBackupInput<'_>> {
        if self.region_start != 0 || self.region_end != self.source.len() {
            return None;
        }
        self.source.physical_backup_input()
    }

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
        let length = bytes.len() as u64;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
        Self::open_source_region_with_cache(source, 0..length, limits, cache)
    }

    pub fn open_source_region_with_cache(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        Self::open_source_region_with_cache_and_codecs(
            source,
            region,
            limits,
            cache,
            Arc::new(ColumnCodecRegistry::with_builtins()),
        )
    }

    pub fn open_source_region_with_cache_and_codecs(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        Self::open_source_region_internal(source, region, limits, cache, codecs, RunOpen::Full)
    }

    pub fn open_source_region_with_cache_and_codecs_manifest_bound(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
        expected: ExpectedRunIntegrity,
    ) -> Result<Self> {
        Self::open_source_region_internal(
            source,
            region,
            limits,
            cache,
            codecs,
            RunOpen::Manifest(expected),
        )
    }

    /// Reopen a newly encoded V3 run with full segment and envelope verification.
    /// Callers must still compare the returned file proof with their write receipt.
    #[doc(hidden)]
    pub fn open_published_v3(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        Self::open_source_region_internal(
            source,
            region,
            limits,
            cache,
            codecs,
            RunOpen::PublishedV3,
        )
    }

    fn open_source_region_internal(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
        mode: RunOpen,
    ) -> Result<Self> {
        limits.validate()?;
        validate_source_region(source.as_ref(), &region).map_err(source_error)?;
        let run_length = to_usize(
            region
                .end
                .checked_sub(region.start)
                .ok_or_else(|| corrupt("run source region is invalid"))?,
        )?;
        let maximum = limits
            .max_segment_bytes
            .checked_add(HEADER_LEN + FOOTER_LEN)
            .ok_or_else(|| limit("run byte limit overflow"))?;
        if run_length > maximum {
            return Err(limit("run exceeds configured byte limit"));
        }
        if run_length < HEADER_LEN + FOOTER_LEN {
            return Err(corrupt("run is truncated"));
        }
        let header = read_run_region(source.as_ref(), &region, 0, HEADER_LEN)?;
        if header.get(..8) != Some(RUN_MAGIC.as_slice()) {
            return Err(corrupt("run magic is invalid"));
        }
        if read_u16(&header, 8)? != MAJOR || read_u16(&header, 10)? > MINOR {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "delta run version is unsupported",
            ));
        }
        if read_u64(&header, 12)? != FEATURES {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "delta run requires unknown features",
            ));
        }
        if header.get(21..24) != Some(&[0, 0, 0])
            || header.get(56..64) != Some(&[0; 8])
            || read_u32(&header, 68)? != 0
            || read_u32(&header, 64)? != cognivium_common::checksum::hash(&header[..64])
        {
            return Err(corrupt("run header checksum or reserved bytes are invalid"));
        }
        let level = header[20];
        let coverage_start = CommitSeq(read_u64(&header, 24)?);
        let coverage_end = CommitSeq(read_u64(&header, 32)?);
        validate_envelope(coverage_start, coverage_end, level)?;
        let row_count = to_usize(read_u64(&header, 40)?)?;
        let inner_length = to_usize(read_u64(&header, 48)?)?;
        if row_count > limits.max_rows || inner_length > limits.max_segment_bytes {
            return Err(limit("run declared size exceeds configured limits"));
        }
        let footer_offset = HEADER_LEN
            .checked_add(inner_length)
            .ok_or_else(|| corrupt("run inner range overflow"))?;
        if footer_offset.checked_add(FOOTER_LEN) != Some(run_length) {
            return Err(corrupt("run inner length is inconsistent"));
        }
        let inner_start = region
            .start
            .checked_add(HEADER_LEN as u64)
            .ok_or_else(|| corrupt("run inner source offset overflow"))?;
        let inner_end = inner_start
            .checked_add(inner_length as u64)
            .ok_or_else(|| corrupt("run inner source range overflow"))?;
        let footer = read_footer(source.as_ref(), &region, footer_offset, run_length)?;
        let (reader, (file_digest, file_crc32)) = if let RunOpen::PublishedV3 = mode {
            let mut hash = blake3::Hasher::new();
            let mut crc = cognivium_common::checksum::Hasher::new();
            hash.update(&header);
            crc.update(&header);
            let mut bytes_left = Some(inner_length);
            let reader = SegmentReader::open_v3_observed(
                source.clone(),
                inner_start..inner_end,
                limits.clone(),
                cache,
                codecs.clone(),
                &mut |bytes| {
                    bytes_left = bytes_left.and_then(|left| left.checked_sub(bytes.len()));
                    hash.update(bytes);
                    crc.update(bytes);
                },
            )?;
            if bytes_left != Some(0) {
                return Err(corrupt("run proof did not observe exactly one segment"));
            }
            (reader, finish_verification(&footer, hash, crc)?)
        } else {
            let bound = matches!(mode, RunOpen::Manifest(_));
            let verified = verify_footer(
                source.as_ref(),
                &region,
                footer_offset,
                &footer,
                inner_length,
                bound.then_some(row_count),
            )?;
            if let RunOpen::Manifest(expected) = mode
                && (expected.digest != verified.file_digest
                    || expected.crc32 != verified.file_crc32
                    || expected.row_count != row_count)
            {
                return Err(corrupt("delta run does not match its manifest proof"));
            }
            let reader = if let Some(inner) = verified.inner {
                SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                    source.clone(),
                    inner_start..inner_end,
                    limits.clone(),
                    cache,
                    codecs.clone(),
                    inner,
                )?
            } else {
                SegmentReader::open_source_region_with_cache_and_codecs(
                    source.clone(),
                    inner_start..inner_end,
                    limits.clone(),
                    cache,
                    codecs.clone(),
                )?
            };
            (reader, (verified.file_digest, verified.file_crc32))
        };
        if reader.row_count() != row_count {
            return Err(corrupt("run row count does not match inner segment"));
        }
        validate_reader_coverage(&reader, coverage_start, coverage_end)?;
        Ok(Self {
            source,
            region_start: region.start,
            region_end: region.end,
            reader,
            limits,
            coverage_start,
            coverage_end,
            level,
            file_digest,
            file_crc32,
            codecs,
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
        usize::try_from(self.region_end - self.region_start)
            .expect("validated run region length fits usize")
    }

    pub fn file_digest(&self) -> &Digest {
        &self.file_digest
    }

    pub const fn file_crc32(&self) -> u32 {
        self.file_crc32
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
        let cache = RowGroupCachePool::from_limits(&self.limits)?;
        let reopened = Self::open_source_region_with_cache_and_codecs(
            self.source.clone(),
            self.region_start..self.region_end,
            self.limits.clone(),
            cache,
            self.codecs.clone(),
        )?;
        if reopened.coverage_start != self.coverage_start
            || reopened.coverage_end != self.coverage_end
            || reopened.level != self.level
            || reopened.file_digest != self.file_digest
            || reopened.file_crc32 != self.file_crc32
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
    Ok(())
}

struct VerifiedRunDigests {
    file_digest: Digest,
    file_crc32: u32,
    inner: Option<ExpectedSegmentIntegrity>,
}

fn read_footer<'a>(
    source: &'a dyn ByteSource,
    region: &Range<u64>,
    footer_offset: usize,
    run_length: usize,
) -> Result<cognivium_storage_columnar::SourceBytes<'a>> {
    let footer = read_run_region(source, region, footer_offset, FOOTER_LEN)?;
    if footer.get(..8) != Some(FOOTER_MAGIC.as_slice())
        || to_usize(read_u64(&footer, 8)?)? != run_length
        || read_u32(&footer, 48)? != cognivium_common::checksum::hash(&footer[..48])
    {
        return Err(corrupt("run footer is invalid"));
    }
    Ok(footer)
}

fn verify_footer(
    source: &dyn ByteSource,
    region: &Range<u64>,
    footer_offset: usize,
    footer: &[u8],
    inner_length: usize,
    bound_rows: Option<usize>,
) -> Result<VerifiedRunDigests> {
    let mut file_hasher = blake3::Hasher::new();
    let mut file_crc = cognivium_common::checksum::Hasher::new();
    // An unbound segment reader computes its own proof during full validation.
    let mut inner = bound_rows.map(|rows| {
        (
            rows,
            blake3::Hasher::new(),
            cognivium_common::checksum::Hasher::new(),
        )
    });
    let inner_start = HEADER_LEN;
    let inner_end = inner_start
        .checked_add(inner_length)
        .ok_or_else(|| corrupt("run inner digest range overflow"))?;
    if inner_end != footer_offset {
        return Err(corrupt("run inner digest range is inconsistent"));
    }
    let mut offset = 0usize;
    while offset < footer_offset {
        let requested = HASH_BUFFER_BYTES.min(footer_offset - offset);
        let bytes = read_run_region(source, region, offset, requested)?;
        file_hasher.update(&bytes);
        file_crc.update(&bytes);
        let chunk_end = offset
            .checked_add(requested)
            .ok_or_else(|| corrupt("run digest offset overflow"))?;
        if let Some((_, hash, crc)) = &mut inner {
            // The read already ends at or before inner_end (the footer offset).
            let payload = &bytes[inner_start.saturating_sub(offset).min(requested)..];
            hash.update(payload);
            crc.update(payload);
        }
        offset = chunk_end;
    }
    let (file_digest, file_crc32) = finish_verification(footer, file_hasher, file_crc)?;
    Ok(VerifiedRunDigests {
        file_digest,
        file_crc32,
        inner: inner.map(|(row_count, hash, crc)| ExpectedSegmentIntegrity {
            digest: Digest {
                algorithm: "blake3".into(),
                value: hash.finalize().to_hex().to_string(),
            },
            crc32: crc.finalize(),
            row_count,
        }),
    })
}

fn finish_verification(
    footer: &[u8],
    mut hash: blake3::Hasher,
    mut crc: cognivium_common::checksum::Hasher,
) -> Result<(Digest, u32)> {
    if footer.get(16..48) != Some(hash.finalize().as_bytes().as_slice()) {
        return Err(corrupt("run strong digest is invalid"));
    }
    hash.update(footer);
    crc.update(footer);
    Ok((
        Digest {
            algorithm: "blake3".into(),
            value: hash.finalize().to_hex().to_string(),
        },
        crc.finalize(),
    ))
}

fn read_run_region<'a>(
    source: &'a dyn ByteSource,
    region: &Range<u64>,
    offset: usize,
    length: usize,
) -> Result<cognivium_storage_columnar::SourceBytes<'a>> {
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("run source range overflow"))?;
    let region_length = to_usize(
        region
            .end
            .checked_sub(region.start)
            .ok_or_else(|| corrupt("run source region is invalid"))?,
    )?;
    if end > region_length {
        return Err(corrupt("run source is truncated"));
    }
    let physical = region
        .start
        .checked_add(to_u64(offset)?)
        .ok_or_else(|| corrupt("run physical source offset overflow"))?;
    read_source_bytes(source, physical, length).map_err(source_error)
}

fn source_error(error: StableError) -> StableError {
    StableError::new(
        if error.code == "BYTE_SOURCE_LIMIT" {
            "DELTA_RUN_LIMIT"
        } else {
            "DELTA_RUN_CORRUPT"
        },
        error.message,
    )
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
