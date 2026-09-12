use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, VectorMetric};
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::config::{MAX_STRING_BYTES, PagedVectorConfig};
use crate::metrics::PagedVectorMetrics;
use crate::model::{DocumentKey, TenantLocation, VectorRecord};

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, resource_digest,
    tenant_digest,
};
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPDAT1";
const PAGE_MAGIC: &[u8; 8] = b"CGVPPAG1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 96;
const PAGE_HEADER_BYTES: usize = 128;
const RAW_FLAGS: u32 = 0;
const COMPRESSED_FLAGS: u32 = 1;

#[derive(Debug)]
pub(crate) struct DataBuildSummary {
    pub(crate) locations: Vec<(String, TenantLocation)>,
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) file_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ScanStats {
    pub page_count: u64,
    pub record_count: u64,
    pub physical_bytes: u64,
}

pub(crate) struct TenantScanContext<'a> {
    pub(crate) base_watermark: CommitSeq,
    pub(crate) config: &'a PagedVectorConfig,
    pub(crate) codecs: &'a PageCodecRuntime,
    pub(crate) metrics: &'a PagedVectorMetrics,
}

#[derive(Debug, Clone, Copy)]
struct DataShape {
    dimension: u32,
    record_count: u64,
    page_count: u64,
    file_bytes: u64,
    maximum_page_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct DataIndex {
    source: Arc<dyn ArtifactByteSource>,
    shape: DataShape,
}

#[derive(Debug, Clone, Copy)]
struct PageHeader {
    codec: PageCodecKey,
    flags: u32,
    decoded_bytes: usize,
    encoded_bytes: usize,
    record_count: u32,
    tenant_digest: [u8; 32],
    first_resource_digest: [u8; 32],
    next_offset: u64,
    encoded_crc32: u32,
    decoded_crc32: u32,
}

pub(crate) fn write_data(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    output: &mut dyn Write,
) -> Result<DataBuildSummary> {
    let planned_pages = planned_page_count(records, config)?;
    let mut header = vec![0_u8; HEADER_BYTES];
    encode_data_header(&mut header, config, records.len() as u64, planned_pages, 0)?;
    write_all(output, &header)?;
    let mut output_offset = HEADER_BYTES as u64;
    let mut locations = Vec::new();
    let mut page_count = 0_u64;
    let mut raw_pages = 0_u64;
    let mut compressed_pages = 0_u64;
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());
    let mut iterator = records.iter().peekable();
    while let Some((first_key, _)) = iterator.peek() {
        let tenant = first_key.tenant.clone();
        let digest = tenant_digest(&tenant);
        let data_start = output_offset;
        let mut tenant_pages = 0_u32;
        let mut tenant_records = 0_u64;
        let mut page_payload = Vec::new();
        let mut page_records = 0_u32;
        let mut page_first_id = String::new();
        while iterator.peek().is_some_and(|(key, _)| key.tenant == tenant) {
            let (key, record) = iterator.next().expect("peeked record exists");
            let record_bytes = encoded_record_bytes(config, key)?;
            if !page_payload.is_empty()
                && page_payload
                    .len()
                    .checked_add(record_bytes)
                    .is_none_or(|bytes| bytes > config.data_page_bytes)
            {
                let compressed = DataPageWriter {
                    output,
                    output_offset: &mut output_offset,
                    config,
                    encoders: &mut encoders,
                }
                .write(&page_payload, page_records, digest, &page_first_id)?;
                page_count = page_count
                    .checked_add(1)
                    .ok_or_else(|| limit("data page count overflow"))?;
                tenant_pages = tenant_pages
                    .checked_add(1)
                    .ok_or_else(|| limit("tenant page count overflow"))?;
                if compressed {
                    compressed_pages += 1;
                } else {
                    raw_pages += 1;
                }
                page_payload.clear();
                page_records = 0;
            }
            if page_payload.is_empty() {
                page_first_id.clone_from(&key.id);
            }
            encode_record(&mut page_payload, key, record, config)?;
            if page_payload.len() > config.data_page_bytes {
                return Err(limit("single vector record exceeds data page limit"));
            }
            page_records = page_records
                .checked_add(1)
                .ok_or_else(|| limit("page record count overflow"))?;
            tenant_records = tenant_records
                .checked_add(1)
                .ok_or_else(|| limit("tenant record count overflow"))?;
        }
        if !page_payload.is_empty() {
            let compressed = DataPageWriter {
                output,
                output_offset: &mut output_offset,
                config,
                encoders: &mut encoders,
            }
            .write(&page_payload, page_records, digest, &page_first_id)?;
            page_count = page_count
                .checked_add(1)
                .ok_or_else(|| limit("data page count overflow"))?;
            tenant_pages = tenant_pages
                .checked_add(1)
                .ok_or_else(|| limit("tenant page count overflow"))?;
            if compressed {
                compressed_pages += 1;
            } else {
                raw_pages += 1;
            }
        }
        locations.push((
            tenant,
            TenantLocation {
                data_start,
                data_end: output_offset,
                page_count: tenant_pages,
                record_count: tenant_records,
            },
        ));
    }
    if page_count > config.max_pages {
        return Err(limit("data page count exceeds configured limit"));
    }
    if page_count != planned_pages {
        return Err(corrupt("planned and emitted data page counts disagree"));
    }
    Ok(DataBuildSummary {
        locations,
        page_count,
        raw_pages,
        compressed_pages,
        file_bytes: output_offset,
    })
}

pub(crate) fn maximum_data_bytes(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
) -> Result<u64> {
    let payload = records.iter().try_fold(0_u64, |total, (key, _)| {
        total
            .checked_add(encoded_record_bytes(config, key)? as u64)
            .ok_or_else(|| limit("maximum data payload bytes overflow"))
    })?;
    let pages = planned_page_count(records, config)?;
    (HEADER_BYTES as u64)
        .checked_add(payload)
        .and_then(|bytes| bytes.checked_add(pages.checked_mul(PAGE_HEADER_BYTES as u64)?))
        .ok_or_else(|| limit("maximum data file bytes overflow"))
}

impl DataIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        let header = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_data_header(&header, source.len(), config)?;
        Ok(Self { source, shape })
    }

    pub(crate) fn record_count(&self) -> u64 {
        self.shape.record_count
    }

    pub(crate) fn page_count(&self) -> u64 {
        self.shape.page_count
    }

    pub(crate) fn file_bytes(&self) -> u64 {
        self.shape.file_bytes
    }

    pub(crate) fn scan_tenant(
        &self,
        tenant: &TenantId,
        location: TenantLocation,
        context: TenantScanContext<'_>,
        mut visitor: impl FnMut(&ResourceId, CommitSeq, &[u8]) -> Result<()>,
    ) -> Result<ScanStats> {
        let TenantScanContext {
            base_watermark,
            config,
            codecs,
            metrics,
        } = context;
        validate_location(location, self.shape.file_bytes)?;
        let expected_tenant = tenant_digest(tenant.as_str());
        let vector_bytes = usize::try_from(self.shape.dimension)
            .map_err(|_| limit("vector dimension exceeds address space"))?
            .checked_mul(4)
            .ok_or_else(|| limit("vector byte count overflow"))?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
        let mut source = SequentialRangeReader::new(
            self.source.as_ref(),
            location.data_start,
            location.data_end,
            config.scan_extent_bytes(),
            metrics,
        )?;
        let mut offset = location.data_start;
        let mut page_count = 0_u64;
        let mut record_count = 0_u64;
        let mut previous_id: Option<String> = None;
        while offset < location.data_end {
            let header_bytes = source.read_array::<PAGE_HEADER_BYTES>(offset)?;
            let page = parse_page_header(
                &header_bytes,
                offset,
                location.data_end,
                self.shape.maximum_page_bytes,
                expected_tenant,
                metrics,
            )?;
            let payload_offset = offset + PAGE_HEADER_BYTES as u64;
            let encoded = source.read(payload_offset, page.encoded_bytes)?;
            metrics.record_page_read(page.encoded_bytes, page.flags != RAW_FLAGS);
            metrics.record_checksum(encoded.len());
            if checksum::hash(encoded) != page.encoded_crc32 {
                metrics.record_checksum_failure();
                return Err(corrupt("vector data page encoded checksum is invalid"));
            }
            let decoded = decode_page(encoded, page, config, &mut decoders, metrics)?;
            metrics.record_page_decoded(decoded.len());
            parse_page_records(
                &decoded,
                page,
                vector_bytes,
                base_watermark,
                &mut previous_id,
                &mut visitor,
            )?;
            metrics.record_page_verified();
            page_count += 1;
            record_count = record_count
                .checked_add(u64::from(page.record_count))
                .ok_or_else(|| corrupt("tenant record count overflow"))?;
            offset = page.next_offset;
        }
        if offset != location.data_end
            || page_count != u64::from(location.page_count)
            || record_count != location.record_count
        {
            return Err(corrupt(
                "tenant data range counts do not match its directory",
            ));
        }
        metrics.record_tenant_records(record_count);
        Ok(ScanStats {
            page_count,
            record_count,
            physical_bytes: location.data_end - location.data_start,
        })
    }
}

struct SequentialRangeReader<'a> {
    source: &'a dyn ArtifactByteSource,
    range_start: u64,
    range_end: u64,
    extent_bytes: usize,
    buffer_start: u64,
    buffer: Vec<u8>,
    metrics: &'a PagedVectorMetrics,
}

impl<'a> SequentialRangeReader<'a> {
    fn new(
        source: &'a dyn ArtifactByteSource,
        range_start: u64,
        range_end: u64,
        extent_bytes: usize,
        metrics: &'a PagedVectorMetrics,
    ) -> Result<Self> {
        if range_start >= range_end || extent_bytes == 0 {
            return Err(corrupt("vector scan range or extent is invalid"));
        }
        Ok(Self {
            source,
            range_start,
            range_end,
            extent_bytes,
            buffer_start: range_start,
            buffer: Vec::new(),
            metrics,
        })
    }

    fn read_array<const N: usize>(&mut self, offset: u64) -> Result<[u8; N]> {
        self.read(offset, N)?
            .try_into()
            .map_err(|_| corrupt("vector scan header length is invalid"))
    }

    fn read(&mut self, offset: u64, bytes: usize) -> Result<&[u8]> {
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("vector scan range overflow"))?;
        if offset < self.range_start || end > self.range_end {
            return Err(corrupt("vector scan read exceeds tenant range"));
        }
        let buffered_end = self
            .buffer_start
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| corrupt("vector scan buffer range overflow"))?;
        if self.buffer.is_empty() || offset < self.buffer_start || end > buffered_end {
            let remaining = usize::try_from(self.range_end - offset)
                .map_err(|_| limit("vector scan range exceeds address space"))?;
            let read_bytes = self.extent_bytes.max(bytes).min(remaining);
            let retained = if !self.buffer.is_empty()
                && offset >= self.buffer_start
                && offset < buffered_end
            {
                let start = usize::try_from(offset - self.buffer_start)
                    .map_err(|_| corrupt("vector scan retained offset exceeds address space"))?;
                let retained = self.buffer.len() - start;
                self.buffer.copy_within(start.., 0);
                retained
            } else {
                0
            };
            self.buffer.resize(read_bytes, 0);
            let read_offset = offset
                .checked_add(retained as u64)
                .ok_or_else(|| corrupt("vector scan refill offset overflow"))?;
            if retained < read_bytes {
                self.source
                    .read_exact_at(read_offset, &mut self.buffer[retained..])
                    .map_err(|value| StableError::new("ARTIFACT_RANGE_IO", value.to_string()))?;
                self.metrics
                    .record_data_source_read(self.buffer.len() - retained);
            }
            self.buffer_start = offset;
        }
        let start = usize::try_from(offset - self.buffer_start)
            .map_err(|_| corrupt("vector scan buffer offset exceeds address space"))?;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| corrupt("vector scan buffer slice overflow"))?;
        self.buffer
            .get(start..end)
            .ok_or_else(|| corrupt("vector scan buffer is truncated"))
    }
}

fn encoded_record_bytes(config: &PagedVectorConfig, key: &DocumentKey) -> Result<usize> {
    if key.id.is_empty() || key.id.len() > MAX_STRING_BYTES {
        return Err(limit("resource ID exceeds vector format limit"));
    }
    usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(2 + key.id.len() + 8))
        .ok_or_else(|| limit("encoded vector record byte count overflow"))
}

fn encode_record(
    output: &mut Vec<u8>,
    key: &DocumentKey,
    record: &VectorRecord,
    config: &PagedVectorConfig,
) -> Result<()> {
    validate_vector(config, &record.vector)?;
    put_u16(
        output,
        u16::try_from(key.id.len()).map_err(|_| limit("resource ID exceeds u16"))?,
    );
    output.extend_from_slice(key.id.as_bytes());
    put_u64(output, record.source_commit.0);
    for value in &record.vector {
        put_u32(output, value.to_bits());
    }
    Ok(())
}

struct DataPageWriter<'a> {
    output: &'a mut dyn Write,
    output_offset: &'a mut u64,
    config: &'a PagedVectorConfig,
    encoders: &'a mut PageCodecEncoderPool,
}

impl DataPageWriter<'_> {
    fn write(
        &mut self,
        decoded: &[u8],
        record_count: u32,
        tenant: [u8; 32],
        first_resource: &str,
    ) -> Result<bool> {
        let (encoded, codec, compressed) =
            encode_page_payload(decoded, self.config, self.encoders)?;
        let next_offset = self
            .output_offset
            .checked_add(PAGE_HEADER_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(encoded.len() as u64))
            .ok_or_else(|| limit("vector page offset overflow"))?;
        let mut header = Vec::with_capacity(PAGE_HEADER_BYTES);
        header.extend_from_slice(PAGE_MAGIC);
        put_u16(&mut header, MAJOR);
        put_u16(&mut header, MINOR);
        put_u32(&mut header, PAGE_HEADER_BYTES as u32);
        put_u16(&mut header, codec.id);
        put_u16(&mut header, codec.version);
        put_u32(
            &mut header,
            if compressed {
                COMPRESSED_FLAGS
            } else {
                RAW_FLAGS
            },
        );
        put_u32(
            &mut header,
            u32::try_from(decoded.len()).map_err(|_| limit("decoded page exceeds u32"))?,
        );
        put_u32(
            &mut header,
            u32::try_from(encoded.len()).map_err(|_| limit("encoded page exceeds u32"))?,
        );
        put_u32(&mut header, record_count);
        put_u32(&mut header, 0);
        header.extend_from_slice(&tenant);
        header.extend_from_slice(&resource_digest(first_resource));
        put_u64(&mut header, next_offset);
        let encoded_crc = checksum::hash(&encoded);
        let decoded_crc = if compressed {
            checksum::hash(decoded)
        } else {
            encoded_crc
        };
        put_u32(&mut header, encoded_crc);
        put_u32(&mut header, decoded_crc);
        put_u32(&mut header, 0);
        put_u32(&mut header, 0);
        if header.len() != PAGE_HEADER_BYTES {
            return Err(corrupt("vector page header encoder length is invalid"));
        }
        let header_crc = checksum::hash(&header[..120]);
        overwrite_u32(&mut header, 120, header_crc)?;
        write_all(self.output, &header)?;
        write_all(self.output, &encoded)?;
        *self.output_offset = next_offset;
        Ok(compressed)
    }
}

fn planned_page_count(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
) -> Result<u64> {
    let mut pages = 0_u64;
    let mut current_tenant = None::<&str>;
    let mut payload_bytes = 0_usize;
    for key in records.keys() {
        let record_bytes = encoded_record_bytes(config, key)?;
        if current_tenant != Some(key.tenant.as_str()) {
            if payload_bytes != 0 {
                pages = pages
                    .checked_add(1)
                    .ok_or_else(|| limit("planned page count overflow"))?;
            }
            current_tenant = Some(key.tenant.as_str());
            payload_bytes = 0;
        }
        if payload_bytes != 0
            && payload_bytes
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > config.data_page_bytes)
        {
            pages = pages
                .checked_add(1)
                .ok_or_else(|| limit("planned page count overflow"))?;
            payload_bytes = 0;
        }
        payload_bytes = payload_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("planned page payload overflow"))?;
    }
    if payload_bytes != 0 {
        pages = pages
            .checked_add(1)
            .ok_or_else(|| limit("planned page count overflow"))?;
    }
    if pages > config.max_pages {
        return Err(limit("planned page count exceeds configured limit"));
    }
    Ok(pages)
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
}

fn encode_page_payload(
    decoded: &[u8],
    config: &PagedVectorConfig,
    encoders: &mut PageCodecEncoderPool,
) -> Result<(Vec<u8>, PageCodecKey, bool)> {
    let Some(key) = config.compression.codec() else {
        return Ok((decoded.to_vec(), PageCodecKey::raw(), false));
    };
    let probe = encoders
        .runtime()
        .compression_probe(CompressionProbeKey::sampled_correlation())
        .ok_or_else(|| {
            StableError::new(
                "COMPRESSION_PROBE_UNAVAILABLE",
                "built-in compression probe is missing",
            )
        })?;
    if !probe.should_attempt(decoded) {
        return Ok((decoded.to_vec(), PageCodecKey::raw(), false));
    }
    let maximum = encoders
        .runtime()
        .registry()
        .require(key)?
        .maximum_encoded_bytes(decoded.len())?;
    let encoded = encoders.encode(key, decoded, config.data_page_bytes, maximum)?;
    let minimum_saving = decoded.len().div_ceil(8);
    if encoded
        .len()
        .checked_add(minimum_saving)
        .is_some_and(|bytes| bytes <= decoded.len())
    {
        Ok((encoded, key, true))
    } else {
        Ok((decoded.to_vec(), PageCodecKey::raw(), false))
    }
}

fn encode_data_header(
    header: &mut [u8],
    config: &PagedVectorConfig,
    record_count: u64,
    page_count: u64,
    file_bytes: u64,
) -> Result<()> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, HEADER_BYTES as u32);
    put_u32(&mut bytes, config.dimension);
    put_u16(&mut bytes, encode_metric(config.metric));
    put_u16(&mut bytes, 0);
    put_u64(&mut bytes, record_count);
    put_u64(&mut bytes, page_count);
    put_u64(&mut bytes, HEADER_BYTES as u64);
    put_u64(&mut bytes, file_bytes);
    put_u32(
        &mut bytes,
        u32::try_from(config.data_page_bytes).map_err(|_| limit("page bytes exceed u32"))?,
    );
    put_u32(
        &mut bytes,
        u32::try_from(config.data_page_bytes).map_err(|_| limit("page bytes exceed u32"))?,
    );
    put_u32(&mut bytes, 0);
    bytes.resize(HEADER_BYTES, 0);
    let crc = checksum::hash(&bytes[..64]);
    overwrite_u32(&mut bytes, 64, crc)?;
    header.copy_from_slice(&bytes);
    Ok(())
}

fn parse_data_header(
    header: &[u8; HEADER_BYTES],
    source_len: u64,
    config: &PagedVectorConfig,
) -> Result<DataShape> {
    if header[..8] != MAGIC[..] {
        return Err(incompatible("paged vector data magic is unsupported"));
    }
    let mut reader = SliceReader::new(&header[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let dimension = reader.u32()?;
    let metric = decode_metric(reader.u16()?)?;
    let reserved = reader.u16()?;
    let record_count = reader.u64()?;
    let page_count = reader.u64()?;
    let first_page = reader.u64()?;
    let file_bytes = reader.u64()?;
    let maximum_page_bytes = reader.u32()? as usize;
    let maximum_encoded_bytes = reader.u32()? as usize;
    let header_crc32 = reader.u32()?;
    if major != MAJOR || minor > MINOR {
        return Err(incompatible("paged vector data version is unsupported"));
    }
    if header_bytes as usize != HEADER_BYTES
        || dimension != config.dimension
        || metric != config.metric
        || reserved != 0
        || record_count > config.max_documents
        || page_count > config.max_pages
        || (record_count == 0) != (page_count == 0)
        || first_page != HEADER_BYTES as u64
        || (file_bytes != 0 && file_bytes != source_len)
        || maximum_page_bytes != config.data_page_bytes
        || maximum_encoded_bytes != config.data_page_bytes
        || checksum::hash(&header[..64]) != header_crc32
        || header[68..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("paged vector data header is invalid"));
    }
    Ok(DataShape {
        dimension,
        record_count,
        page_count,
        file_bytes: source_len,
        maximum_page_bytes,
    })
}

fn parse_page_header(
    bytes: &[u8; PAGE_HEADER_BYTES],
    offset: u64,
    tenant_end: u64,
    maximum_page_bytes: usize,
    expected_tenant: [u8; 32],
    metrics: &PagedVectorMetrics,
) -> Result<PageHeader> {
    if bytes[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("vector data page magic is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let codec = PageCodecKey::new(reader.u16()?, reader.u16()?);
    let flags = reader.u32()?;
    let decoded_bytes = reader.u32()? as usize;
    let encoded_bytes = reader.u32()? as usize;
    let record_count = reader.u32()?;
    let reserved = reader.u32()?;
    let tenant: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("page tenant digest is invalid"))?;
    let first_resource_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("page first resource digest is invalid"))?;
    let next_offset = reader.u64()?;
    let encoded_crc32 = reader.u32()?;
    let decoded_crc32 = reader.u32()?;
    let header_crc32 = reader.u32()?;
    let trailer = reader.u32()?;
    reader.finish()?;
    let expected_next = offset
        .checked_add(PAGE_HEADER_BYTES as u64)
        .and_then(|value| value.checked_add(encoded_bytes as u64))
        .ok_or_else(|| corrupt("vector page range overflow"))?;
    metrics.record_checksum(120);
    if checksum::hash(&bytes[..120]) != header_crc32 {
        metrics.record_checksum_failure();
        return Err(corrupt("vector data page header checksum is invalid"));
    }
    let raw = codec == PageCodecKey::raw();
    if major != MAJOR
        || minor > MINOR
        || header_bytes as usize != PAGE_HEADER_BYTES
        || !matches!(flags, RAW_FLAGS | COMPRESSED_FLAGS)
        || raw != (flags == RAW_FLAGS)
        || decoded_bytes == 0
        || decoded_bytes > maximum_page_bytes
        || encoded_bytes == 0
        || encoded_bytes > maximum_page_bytes
        || (raw && decoded_bytes != encoded_bytes)
        || (!raw && decoded_bytes > encoded_bytes.saturating_mul(4_096))
        || record_count == 0
        || reserved != 0
        || tenant != expected_tenant
        || next_offset != expected_next
        || next_offset > tenant_end
        || trailer != 0
    {
        return Err(corrupt("vector data page header is invalid"));
    }
    Ok(PageHeader {
        codec,
        flags,
        decoded_bytes,
        encoded_bytes,
        record_count,
        tenant_digest: tenant,
        first_resource_digest,
        next_offset,
        encoded_crc32,
        decoded_crc32,
    })
}

fn decode_page(
    encoded: &[u8],
    page: PageHeader,
    config: &PagedVectorConfig,
    decoders: &mut PageCodecDecoderPool,
    metrics: &PagedVectorMetrics,
) -> Result<Vec<u8>> {
    if page.flags == RAW_FLAGS {
        if page.encoded_crc32 != page.decoded_crc32 {
            return Err(corrupt("raw vector page checksums disagree"));
        }
        return Ok(encoded.to_vec());
    }
    let decoded = decoders
        .decode(
            page.codec,
            encoded,
            page.decoded_bytes,
            config.data_page_bytes,
            config.max_page_expansion_ratio,
        )
        .map_err(codec_error)?;
    metrics.record_checksum(decoded.len());
    if checksum::hash(&decoded) != page.decoded_crc32 {
        metrics.record_checksum_failure();
        return Err(corrupt("vector data page decoded checksum is invalid"));
    }
    Ok(decoded)
}

fn parse_page_records(
    bytes: &[u8],
    page: PageHeader,
    vector_bytes: usize,
    base_watermark: CommitSeq,
    previous_id: &mut Option<String>,
    visitor: &mut impl FnMut(&ResourceId, CommitSeq, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut reader = SliceReader::new(bytes);
    let mut first = None;
    for _ in 0..page.record_count {
        let id_bytes = usize::from(reader.u16()?);
        if id_bytes == 0 || id_bytes > MAX_STRING_BYTES {
            return Err(corrupt("vector record resource ID length is invalid"));
        }
        let id = std::str::from_utf8(reader.take(id_bytes)?)
            .map_err(|_| corrupt("vector record resource ID is not UTF-8"))?;
        let resource =
            ResourceId::parse(id).map_err(|_| corrupt("vector record resource ID is invalid"))?;
        if previous_id
            .as_ref()
            .is_some_and(|previous| previous.as_str() >= id)
        {
            return Err(corrupt("vector records are not strictly ordered"));
        }
        let source_commit = CommitSeq(reader.u64()?);
        if source_commit > base_watermark {
            return Err(corrupt("vector record commit exceeds the base watermark"));
        }
        let vector = reader.take(vector_bytes)?;
        validate_vector_bytes(vector)?;
        first.get_or_insert_with(|| resource_digest(id));
        visitor(&resource, source_commit, vector)?;
        *previous_id = Some(id.to_owned());
    }
    reader.finish()?;
    if first != Some(page.first_resource_digest) || page.tenant_digest == [0; 32] {
        return Err(corrupt("vector page identity binding is invalid"));
    }
    Ok(())
}

fn validate_vector_bytes(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() % 4 != 0 {
        return Err(corrupt("vector record byte shape is invalid"));
    }
    for chunk in bytes.chunks_exact(4) {
        let value = f32::from_bits(u32::from_le_bytes(
            chunk
                .try_into()
                .map_err(|_| corrupt("vector element bytes are invalid"))?,
        ));
        if !value.is_finite() {
            return Err(corrupt("vector record contains a non-finite value"));
        }
    }
    Ok(())
}

pub(crate) fn validate_vector(config: &PagedVectorConfig, vector: &[f32]) -> Result<()> {
    if vector.len() != usize::try_from(config.dimension).unwrap_or(usize::MAX)
        || vector.iter().any(|value| !value.is_finite())
    {
        return Err(StableError::new(
            "INVALID_VECTOR",
            "vector dimension or element is invalid",
        ));
    }
    if config.metric == VectorMetric::Cosine {
        let norm = vector
            .iter()
            .fold(0.0_f32, |sum, value| sum + value * value);
        if !norm.is_finite() || norm.sqrt() <= f32::EPSILON {
            return Err(StableError::new(
                "INVALID_VECTOR",
                "cosine vector must have a finite non-zero norm",
            ));
        }
    }
    Ok(())
}

fn validate_location(location: TenantLocation, file_bytes: u64) -> Result<()> {
    if location.data_start < HEADER_BYTES as u64
        || location.data_start >= location.data_end
        || location.data_end > file_bytes
        || location.page_count == 0
        || location.record_count == 0
    {
        return Err(corrupt("tenant data range is invalid"));
    }
    Ok(())
}

fn encode_metric(metric: VectorMetric) -> u16 {
    match metric {
        VectorMetric::Cosine => 1,
        VectorMetric::L2 => 2,
    }
}

fn decode_metric(value: u16) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::Cosine),
        2 => Ok(VectorMetric::L2),
        _ => Err(incompatible("paged vector metric is unsupported")),
    }
}

fn codec_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "PAGE_CODEC_UNAVAILABLE" => incompatible(error.message),
        "PAGE_CODEC_LIMIT" => limit(error.message),
        "PAGE_CODEC_MEMORY_LIMIT" => StableError {
            code: "INDEX_QUERY_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        },
        "PAGE_CODEC_MEMORY_CONTRACT" => {
            StableError::new("PAGED_VECTOR_CODEC_CONTRACT", error.message)
        }
        _ => corrupt(error.message),
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
        read_bytes: AtomicU64,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.read_bytes
                .fetch_add(output.len() as u64, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[test]
    fn sequential_reader_coalesces_reads_without_crossing_tenant_range() {
        let source = CountingSource {
            bytes: (0..=255).cycle().take(2_048).collect(),
            calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
        };
        let metrics = PagedVectorMetrics::default();
        let mut reader = SequentialRangeReader::new(&source, 100, 1_100, 256, &metrics).unwrap();
        assert_eq!(reader.read(100, 16).unwrap(), &source.bytes[100..116]);
        assert_eq!(reader.read(240, 32).unwrap(), &source.bytes[240..272]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(reader.read(350, 16).unwrap(), &source.bytes[350..366]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 2);
        assert_eq!(reader.read(1_090, 10).unwrap(), &source.bytes[1_090..1_100]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 3);
        assert_eq!(source.read_bytes.load(Ordering::Relaxed), 516);
        assert_eq!(metrics.snapshot().data_source_read_calls, 3);
        assert_eq!(metrics.snapshot().data_source_read_bytes, 516);
        assert_eq!(
            reader.read(1_099, 2).unwrap_err().code,
            "PAGED_VECTOR_CORRUPT"
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 3);
    }
}
