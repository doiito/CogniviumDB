use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_types::CommitSeq;

use crate::config::{MAX_STRING_BYTES, PagedFullTextConfig};
use crate::metrics::PagedFullTextMetrics;
use crate::model::{MemoryBase, Posting, TenantStatistics};
use crate::query_terms::{DecodedPosting, TermHit};

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, put_var_u32, read_source, read_var_u32,
    source_error,
};
use super::directory::{DirectoryEntry, EntryKey, EntryKind};
use super::{ReadBudget, corrupt, incompatible, limit};

mod scrub;

#[cfg(test)]
mod posting_tests;

const MAGIC: &[u8; 8] = b"CGFTDAT1";
const PAGE_MAGIC: &[u8; 8] = b"CGFTPAG1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 96;
const PAGE_PREFIX_BYTES: usize = 96;
const HEADER_CRC_OFFSET: usize = 64;
const PAGE_CRC_OFFSET: usize = 68;
const RAW_FLAGS: u32 = 0;
const COMPRESSED_FLAGS: u32 = 1;

#[derive(Debug)]
pub(crate) struct DataBuild {
    pub(crate) bytes: Vec<u8>,
    pub(crate) entries: Vec<DirectoryEntry>,
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) term_count: u64,
    pub(crate) document_count: u64,
    pub(crate) tenant_count: u64,
}

#[derive(Debug)]
pub(crate) struct DataIndex {
    source: Arc<dyn ArtifactByteSource>,
    shape: DataShape,
}

#[derive(Debug, Clone, Copy)]
struct DataShape {
    page_count: u64,
    document_count: u64,
    term_count: u64,
    file_bytes: u64,
    page_bytes: usize,
    max_record_bytes: usize,
    expansion_ratio: usize,
}

#[derive(Debug)]
pub(super) struct EncodedPage {
    pub(super) bytes: Vec<u8>,
    pub(super) compressed: bool,
}

#[derive(Debug)]
struct PageHeader {
    key: EntryKey,
    codec: PageCodecKey,
    flags: u32,
    decoded_bytes: usize,
    record_count: u32,
    next_offset: u64,
    encoded_crc32: u32,
    decoded_crc32: u32,
    first_id: String,
    last_id: String,
}

pub(crate) fn build_data(
    base: &MemoryBase,
    config: &PagedFullTextConfig,
    codecs: &PageCodecRuntime,
) -> Result<DataBuild> {
    if base.documents.len() > usize::try_from(config.bm25.max_documents).unwrap_or(usize::MAX)
        || base.postings.len() > usize::try_from(config.max_terms).unwrap_or(usize::MAX)
        || base.tenants.len() > usize::try_from(config.max_tenants).unwrap_or(usize::MAX)
    {
        return Err(limit("paged full-text base exceeds configured limits"));
    }
    let mut bytes = vec![0; HEADER_BYTES];
    let mut entries = Vec::new();
    let mut page_count = 0_u64;
    let mut raw_pages = 0_u64;
    let mut compressed_pages = 0_u64;
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());

    for (tenant, statistics) in &base.tenants {
        entries.push(tenant_entry(tenant, *statistics));
    }
    for ((tenant, term), postings) in &base.postings {
        let start = bytes.len() as u64;
        let mut pages = 0_u32;
        let mut total_positions = 0_u64;
        let mut payload = Vec::new();
        let mut records = 0_u32;
        let mut first_id = String::new();
        let mut last_id = String::new();
        for posting in postings {
            let record = encode_posting(posting)?;
            total_positions = total_positions
                .checked_add(posting.positions.len() as u64)
                .ok_or_else(|| limit("term position count overflow"))?;
            if !payload.is_empty()
                && payload
                    .len()
                    .checked_add(record.len())
                    .is_none_or(|length| length > config.data_page_bytes)
            {
                flush_page(
                    &mut bytes,
                    &mut encoders,
                    config,
                    EntryKind::Term,
                    tenant,
                    term,
                    &first_id,
                    &last_id,
                    &mut payload,
                    &mut records,
                    &mut pages,
                    &mut page_count,
                    &mut raw_pages,
                    &mut compressed_pages,
                )?;
            }
            if payload.is_empty() {
                first_id.clone_from(&posting.document_id);
            }
            last_id.clone_from(&posting.document_id);
            if record.len() > config.max_document_metadata_bytes {
                return Err(limit(
                    "single posting record exceeds configured extent limit",
                ));
            }
            payload.extend_from_slice(&record);
            records = records
                .checked_add(1)
                .ok_or_else(|| limit("posting page record count overflow"))?;
        }
        flush_page(
            &mut bytes,
            &mut encoders,
            config,
            EntryKind::Term,
            tenant,
            term,
            &first_id,
            &last_id,
            &mut payload,
            &mut records,
            &mut pages,
            &mut page_count,
            &mut raw_pages,
            &mut compressed_pages,
        )?;
        entries.push(DirectoryEntry {
            key: EntryKey::term(tenant, term),
            data_start: start,
            data_end: bytes.len() as u64,
            page_count: pages,
            record_count: postings.len() as u64,
            auxiliary_one: postings.len() as u64,
            auxiliary_two: total_positions,
        });
    }
    for (key, document) in &base.documents {
        let payload = encode_document(&key.id, document)?;
        if payload.len() > config.max_document_metadata_bytes {
            return Err(limit("document metadata exceeds configured extent limit"));
        }
        let start = bytes.len() as u64;
        let page = encode_page(
            &mut encoders,
            config,
            EntryKind::Document,
            &key.tenant,
            &key.id,
            &key.id,
            &key.id,
            1,
            &payload,
            start,
        )?;
        record_page(
            &page,
            &mut page_count,
            &mut raw_pages,
            &mut compressed_pages,
        )?;
        bytes.extend_from_slice(&page.bytes);
        entries.push(DirectoryEntry {
            key: EntryKey::document(&key.tenant, &key.id),
            data_start: start,
            data_end: bytes.len() as u64,
            page_count: 1,
            record_count: 1,
            auxiliary_one: u64::from(document.length),
            auxiliary_two: document.terms.len() as u64,
        });
    }
    if page_count > config.max_pages {
        return Err(limit("paged full-text page count exceeds configured limit"));
    }
    let file_bytes = bytes.len() as u64;
    encode_header(
        &mut bytes[..HEADER_BYTES],
        page_count,
        base.documents.len() as u64,
        base.postings.len() as u64,
        file_bytes,
        config,
    )?;
    Ok(DataBuild {
        bytes,
        entries,
        page_count,
        raw_pages,
        compressed_pages,
        term_count: base.postings.len() as u64,
        document_count: base.documents.len() as u64,
        tenant_count: base.tenants.len() as u64,
    })
}

pub(crate) fn maximum_data_bytes(base: &MemoryBase, config: &PagedFullTextConfig) -> Result<u64> {
    let mut bytes = HEADER_BYTES as u64;
    let mut records = 0_u64;
    for ((tenant, term), postings) in &base.postings {
        for posting in postings {
            let record = encode_posting(posting)?.len() as u64;
            bytes = bytes
                .checked_add(record)
                .and_then(|value| {
                    value.checked_add(
                        (PAGE_PREFIX_BYTES
                            + tenant.len()
                            + term.len()
                            + posting.document_id.len() * 2) as u64,
                    )
                })
                .ok_or_else(|| limit("maximum data bytes overflow"))?;
            records = records
                .checked_add(1)
                .ok_or_else(|| limit("maximum data record count overflow"))?;
        }
    }
    for (key, document) in &base.documents {
        bytes = bytes
            .checked_add(encode_document(&key.id, document)?.len() as u64)
            .and_then(|value| {
                value.checked_add((PAGE_PREFIX_BYTES + key.tenant.len() + key.id.len() * 3) as u64)
            })
            .ok_or_else(|| limit("maximum data bytes overflow"))?;
        records = records
            .checked_add(1)
            .ok_or_else(|| limit("maximum data record count overflow"))?;
    }
    bytes
        .checked_add(records.saturating_mul(64))
        .filter(|_| config.max_pages != 0)
        .ok_or_else(|| limit("maximum data bytes overflow"))
}

impl DataIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedFullTextConfig,
    ) -> Result<Self> {
        let header = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_header(&header, source.len(), config)?;
        Ok(Self { source, shape })
    }

    /// Visit into temporary query state only: a later page can still fail.
    /// Callers must discard all visited records unless the full scan succeeds.
    pub(crate) fn visit_postings(
        &self,
        entry: &DirectoryEntry,
        budget: &mut ReadBudget<'_>,
        codecs: &PageCodecRuntime,
        metrics: &PagedFullTextMetrics,
        with_positions: bool,
        mut visitor: impl FnMut(DecodedPosting),
    ) -> Result<()> {
        let key = &entry.key;
        if key.kind != EntryKind::Term {
            return Err(corrupt("posting lookup directory key is invalid"));
        }
        let mut records = 0_u64;
        let mut previous: Option<String> = None;
        self.scan_pages(key, entry, budget, codecs, metrics, |header, decoded| {
            let mut reader = SliceReader::new(decoded);
            let mut page_first = None::<String>;
            for _ in 0..header.record_count {
                let posting = decode_posting(&mut reader, with_positions)?;
                if previous
                    .as_ref()
                    .is_some_and(|value| value.as_str() >= posting.document_id.as_str())
                {
                    return Err(corrupt("posting records are not strictly ordered"));
                }
                page_first.get_or_insert_with(|| posting.document_id.clone());
                previous = Some(posting.document_id.clone());
                metrics.examined(1, posting.hit.frequency);
                records = records
                    .checked_add(1)
                    .ok_or_else(|| corrupt("posting record count overflow"))?;
                visitor(posting);
            }
            if page_first.as_deref() != Some(header.first_id.as_str())
                || previous.as_deref() != Some(header.last_id.as_str())
            {
                return Err(corrupt("posting page fences disagree with its records"));
            }
            reader.finish()
        })?;
        if records != entry.record_count {
            return Err(corrupt("posting record count disagrees with directory"));
        }
        Ok(())
    }

    pub(crate) fn document(
        &self,
        key: &EntryKey,
        entry: &DirectoryEntry,
        budget: &mut ReadBudget<'_>,
        codecs: &PageCodecRuntime,
        metrics: &PagedFullTextMetrics,
    ) -> Result<cognivium_index_bm25_core::IndexedDocument> {
        if key.kind != EntryKind::Document || entry.key != *key || entry.page_count != 1 {
            return Err(corrupt("document lookup directory key is invalid"));
        }
        let mut result = None;
        self.scan_pages(key, entry, budget, codecs, metrics, |header, decoded| {
            if header.record_count != 1 || result.is_some() {
                return Err(corrupt("document extent contains an invalid record count"));
            }
            result = Some(decode_document(decoded, &key.value)?);
            Ok(())
        })?;
        let document = result.ok_or_else(|| corrupt("document metadata record is missing"))?;
        if u64::from(document.length) != entry.auxiliary_one
            || document.terms.len() as u64 != entry.auxiliary_two
        {
            return Err(corrupt("document metadata disagrees with directory"));
        }
        Ok(document)
    }

    pub(crate) const fn page_count(&self) -> u64 {
        self.shape.page_count
    }

    pub(crate) const fn document_count(&self) -> u64 {
        self.shape.document_count
    }

    pub(crate) const fn term_count(&self) -> u64 {
        self.shape.term_count
    }

    pub(crate) const fn file_bytes(&self) -> u64 {
        self.shape.file_bytes
    }

    fn scan_pages(
        &self,
        key: &EntryKey,
        entry: &DirectoryEntry,
        budget: &mut ReadBudget<'_>,
        codecs: &PageCodecRuntime,
        metrics: &PagedFullTextMetrics,
        mut visitor: impl FnMut(&PageHeader, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if entry.data_start < HEADER_BYTES as u64
            || entry.data_start >= entry.data_end
            || entry.data_end > self.shape.file_bytes
        {
            return Err(corrupt("data directory range is invalid"));
        }
        let mut offset = entry.data_start;
        let mut pages = 0_u32;
        let mut records = 0_u64;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
        let mut source = SequentialRangeReader::new(
            self.source.as_ref(),
            entry.data_start,
            entry.data_end,
            self.shape
                .page_bytes
                .saturating_mul(4)
                .clamp(256 * 1024, 1024 * 1024),
        )?;
        while offset < entry.data_end {
            budget.check_deadline()?;
            let prefix: &[u8; PAGE_PREFIX_BYTES] = source
                .read(offset, PAGE_PREFIX_BYTES, budget, metrics)?
                .try_into()
                .map_err(|_| corrupt("data page prefix length is invalid"))?;
            let header_bytes = inspect_header_bytes(prefix, offset, self.shape, entry.data_end)?;
            let encoded_bytes = u32::from_le_bytes(
                prefix[32..36]
                    .try_into()
                    .map_err(|_| corrupt("page encoded length is invalid"))?,
            ) as usize;
            let span_bytes = header_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| corrupt("data page span overflow"))?;
            let span = source.read(offset, span_bytes, budget, metrics)?;
            let (header_raw, encoded) = span.split_at(header_bytes);
            let header =
                parse_page_header(header_raw, offset, entry.data_end, self.shape, Some(key))?;
            if checksum::hash(encoded) != header.encoded_crc32 {
                metrics.checksum_failure();
                return Err(corrupt("data page encoded checksum is invalid"));
            }
            let decoded = decode_page(encoded, &header, self.shape, &mut decoders, metrics)?;
            visitor(&header, &decoded)?;
            metrics.page_verified(encoded.len(), header.flags == COMPRESSED_FLAGS);
            pages = pages
                .checked_add(1)
                .ok_or_else(|| corrupt("data page count overflow"))?;
            records = records
                .checked_add(u64::from(header.record_count))
                .ok_or_else(|| corrupt("data record count overflow"))?;
            offset = header.next_offset;
        }
        if offset != entry.data_end || pages != entry.page_count || records != entry.record_count {
            return Err(corrupt("data extent counts disagree with directory"));
        }
        Ok(())
    }
}

struct SequentialRangeReader<'a> {
    source: &'a dyn ArtifactByteSource,
    range_start: u64,
    range_end: u64,
    extent_bytes: usize,
    buffer_start: u64,
    buffer: Vec<u8>,
}

impl<'a> SequentialRangeReader<'a> {
    fn new(
        source: &'a dyn ArtifactByteSource,
        range_start: u64,
        range_end: u64,
        extent_bytes: usize,
    ) -> Result<Self> {
        if range_start >= range_end || extent_bytes == 0 {
            return Err(corrupt("sequential data range or extent is invalid"));
        }
        Ok(Self {
            source,
            range_start,
            range_end,
            extent_bytes,
            buffer_start: range_start,
            buffer: Vec::new(),
        })
    }

    fn read<'b>(
        &'b mut self,
        offset: u64,
        bytes: usize,
        budget: &mut ReadBudget<'_>,
        metrics: &PagedFullTextMetrics,
    ) -> Result<&'b [u8]> {
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("sequential read range overflow"))?;
        if offset < self.range_start || end > self.range_end {
            return Err(corrupt("sequential read exceeds its term extent"));
        }
        let buffered_end = self
            .buffer_start
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| corrupt("sequential buffer range overflow"))?;
        if self.buffer.is_empty() || offset < self.buffer_start || end > buffered_end {
            let remaining = usize::try_from(self.range_end - offset)
                .map_err(|_| limit("term extent exceeds address space"))?;
            let read_bytes = self.extent_bytes.max(bytes).min(remaining);
            let retained = if !self.buffer.is_empty()
                && offset >= self.buffer_start
                && offset < buffered_end
            {
                let start = usize::try_from(offset - self.buffer_start)
                    .map_err(|_| corrupt("sequential retained offset overflow"))?;
                let retained = self.buffer.len() - start;
                self.buffer.copy_within(start.., 0);
                retained.min(read_bytes)
            } else {
                0
            };
            self.buffer.resize(read_bytes, 0);
            if retained < read_bytes {
                let read_offset = offset
                    .checked_add(retained as u64)
                    .ok_or_else(|| corrupt("sequential refill offset overflow"))?;
                let added = read_bytes - retained;
                budget.consume_io(added as u64)?;
                self.source
                    .read_exact_at(read_offset, &mut self.buffer[retained..])
                    .map_err(source_error)?;
                metrics.data_read(added);
            }
            self.buffer_start = offset;
        }
        let start = usize::try_from(offset - self.buffer_start)
            .map_err(|_| corrupt("sequential buffer offset overflow"))?;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| corrupt("sequential buffer slice overflow"))?;
        self.buffer
            .get(start..end)
            .ok_or_else(|| corrupt("sequential buffer is truncated"))
    }
}

pub(crate) fn verify_data_header(
    bytes: &[u8],
    config: &PagedFullTextConfig,
) -> Result<(u64, u64, u64)> {
    let header: &[u8; HEADER_BYTES] = bytes
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("data header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("data header length is invalid"))?;
    let shape = parse_header(header, bytes.len() as u64, config)?;
    Ok((shape.page_count, shape.document_count, shape.term_count))
}

#[allow(clippy::too_many_arguments)]
fn flush_page(
    output: &mut Vec<u8>,
    encoders: &mut PageCodecEncoderPool,
    config: &PagedFullTextConfig,
    kind: EntryKind,
    tenant: &str,
    value: &str,
    first_id: &str,
    last_id: &str,
    payload: &mut Vec<u8>,
    records: &mut u32,
    extent_pages: &mut u32,
    page_count: &mut u64,
    raw_pages: &mut u64,
    compressed_pages: &mut u64,
) -> Result<()> {
    if payload.is_empty() {
        return Ok(());
    }
    let page = encode_page(
        encoders,
        config,
        kind,
        tenant,
        value,
        first_id,
        last_id,
        *records,
        payload,
        output.len() as u64,
    )?;
    record_page(&page, page_count, raw_pages, compressed_pages)?;
    *extent_pages = extent_pages
        .checked_add(1)
        .ok_or_else(|| limit("extent page count overflow"))?;
    output.extend_from_slice(&page.bytes);
    payload.clear();
    *records = 0;
    Ok(())
}

fn record_page(
    page: &EncodedPage,
    page_count: &mut u64,
    raw_pages: &mut u64,
    compressed_pages: &mut u64,
) -> Result<()> {
    *page_count = page_count
        .checked_add(1)
        .ok_or_else(|| limit("page count overflow"))?;
    let counter = if page.compressed {
        compressed_pages
    } else {
        raw_pages
    };
    *counter = counter
        .checked_add(1)
        .ok_or_else(|| limit("codec page count overflow"))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn encode_page(
    encoders: &mut PageCodecEncoderPool,
    config: &PagedFullTextConfig,
    kind: EntryKind,
    tenant: &str,
    value: &str,
    first_id: &str,
    last_id: &str,
    record_count: u32,
    decoded: &[u8],
    offset: u64,
) -> Result<EncodedPage> {
    if decoded.is_empty()
        || decoded.len() > config.max_document_metadata_bytes
        || record_count == 0
        || [tenant, value, first_id, last_id]
            .iter()
            .any(|value| value.is_empty() || value.len() > MAX_STRING_BYTES)
    {
        return Err(limit("data page identity or decoded shape is invalid"));
    }
    let (encoded, codec, compressed) = encode_payload(decoded, config, encoders)?;
    let header_bytes = PAGE_PREFIX_BYTES
        .checked_add(tenant.len())
        .and_then(|bytes| bytes.checked_add(value.len()))
        .and_then(|bytes| bytes.checked_add(first_id.len()))
        .and_then(|bytes| bytes.checked_add(last_id.len()))
        .ok_or_else(|| limit("data page header bytes overflow"))?;
    let next_offset = offset
        .checked_add(header_bytes as u64)
        .and_then(|value| value.checked_add(encoded.len() as u64))
        .ok_or_else(|| limit("data page range overflow"))?;
    let decoded_crc = checksum::hash(decoded);
    let encoded_crc = if compressed {
        checksum::hash(&encoded)
    } else {
        decoded_crc
    };
    let mut header = Vec::with_capacity(header_bytes);
    header.extend_from_slice(PAGE_MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(&mut header, MINOR);
    put_u32(&mut header, header_bytes as u32);
    header.push(kind as u8);
    header.extend_from_slice(&[0; 3]);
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
    put_u32(&mut header, decoded.len() as u32);
    put_u32(&mut header, encoded.len() as u32);
    put_u32(&mut header, record_count);
    put_u32(&mut header, 0);
    put_u64(&mut header, next_offset);
    put_u32(&mut header, encoded_crc);
    put_u32(&mut header, decoded_crc);
    put_u16(&mut header, tenant.len() as u16);
    put_u16(&mut header, value.len() as u16);
    put_u16(&mut header, first_id.len() as u16);
    put_u16(&mut header, last_id.len() as u16);
    put_u32(&mut header, 0);
    header.resize(PAGE_PREFIX_BYTES, 0);
    header.extend_from_slice(tenant.as_bytes());
    header.extend_from_slice(value.as_bytes());
    header.extend_from_slice(first_id.as_bytes());
    header.extend_from_slice(last_id.as_bytes());
    let crc = page_header_crc(&header)?;
    overwrite_u32(&mut header, PAGE_CRC_OFFSET, crc)?;
    header.extend_from_slice(&encoded);
    Ok(EncodedPage {
        bytes: header,
        compressed,
    })
}

fn encode_payload(
    decoded: &[u8],
    config: &PagedFullTextConfig,
    encoders: &mut PageCodecEncoderPool,
) -> Result<(Vec<u8>, PageCodecKey, bool)> {
    let Some(codec) = config.compression.codec() else {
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
        .require(codec)?
        .maximum_encoded_bytes(decoded.len())?;
    let encoded = encoders.encode(codec, decoded, config.max_document_metadata_bytes, maximum)?;
    if encoded.len().saturating_add(decoded.len().div_ceil(8)) <= decoded.len() {
        Ok((encoded, codec, true))
    } else {
        Ok((decoded.to_vec(), PageCodecKey::raw(), false))
    }
}

pub(super) fn encode_header(
    output: &mut [u8],
    page_count: u64,
    document_count: u64,
    term_count: u64,
    file_bytes: u64,
    config: &PagedFullTextConfig,
) -> Result<()> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, HEADER_BYTES as u32);
    put_u64(&mut bytes, page_count);
    put_u64(&mut bytes, document_count);
    put_u64(&mut bytes, term_count);
    put_u64(&mut bytes, file_bytes);
    put_u32(&mut bytes, config.data_page_bytes as u32);
    put_u32(&mut bytes, config.max_document_metadata_bytes as u32);
    put_u32(&mut bytes, config.max_page_expansion_ratio as u32);
    put_u32(&mut bytes, 0);
    put_u32(&mut bytes, 0);
    bytes.resize(HEADER_BYTES, 0);
    let crc = data_header_crc(&bytes)?;
    overwrite_u32(&mut bytes, HEADER_CRC_OFFSET, crc)?;
    output.copy_from_slice(&bytes);
    Ok(())
}

fn parse_header(
    bytes: &[u8; HEADER_BYTES],
    source_bytes: u64,
    config: &PagedFullTextConfig,
) -> Result<DataShape> {
    if bytes[..8] != MAGIC[..] {
        return Err(corrupt("data file magic is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..68]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let page_count = reader.u64()?;
    let document_count = reader.u64()?;
    let term_count = reader.u64()?;
    let file_bytes = reader.u64()?;
    let page_bytes = reader.u32()? as usize;
    let max_record_bytes = reader.u32()? as usize;
    let expansion_ratio = reader.u32()? as usize;
    let reserved = reader.u32()?;
    let header_crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR {
        return Err(incompatible("data file major version is unsupported"));
    }
    if minor != MINOR
        || header_bytes as usize != HEADER_BYTES
        || page_count > config.max_pages
        || document_count > config.bm25.max_documents
        || term_count > config.max_terms
        || file_bytes != source_bytes
        || page_bytes != config.data_page_bytes
        || max_record_bytes != config.max_document_metadata_bytes
        || expansion_ratio != config.max_page_expansion_ratio
        || reserved != 0
        || header_crc != data_header_crc(bytes)?
    {
        return Err(corrupt("data file header shape or checksum is invalid"));
    }
    Ok(DataShape {
        page_count,
        document_count,
        term_count,
        file_bytes,
        page_bytes,
        max_record_bytes,
        expansion_ratio,
    })
}

fn data_header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() != HEADER_BYTES {
        return Err(corrupt("data header length is invalid"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..HEADER_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[HEADER_CRC_OFFSET + 4..]);
    Ok(hasher.finalize())
}

fn inspect_header_bytes(
    prefix: &[u8; PAGE_PREFIX_BYTES],
    offset: u64,
    shape: DataShape,
    extent_end: u64,
) -> Result<usize> {
    if prefix[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("data page magic is invalid"));
    }
    let header_bytes = u32::from_le_bytes(
        prefix[12..16]
            .try_into()
            .map_err(|_| corrupt("page header length is invalid"))?,
    ) as usize;
    let encoded_bytes = u32::from_le_bytes(
        prefix[32..36]
            .try_into()
            .map_err(|_| corrupt("page encoded length is invalid"))?,
    ) as usize;
    if !(PAGE_PREFIX_BYTES..=PAGE_PREFIX_BYTES + 4 * MAX_STRING_BYTES).contains(&header_bytes)
        || encoded_bytes == 0
        || encoded_bytes > shape.max_record_bytes
        || header_bytes
            .checked_add(encoded_bytes)
            .and_then(|span| offset.checked_add(span as u64))
            .is_none_or(|page_end| page_end > extent_end)
    {
        return Err(corrupt("data page envelope is invalid"));
    }
    Ok(header_bytes)
}

fn parse_page_header(
    bytes: &[u8],
    offset: u64,
    extent_end: u64,
    shape: DataShape,
    expected: Option<&EntryKey>,
) -> Result<PageHeader> {
    if bytes.len() < PAGE_PREFIX_BYTES || bytes[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("data page header is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..PAGE_PREFIX_BYTES]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()? as usize;
    let kind = EntryKind::decode(reader.u8()?)?;
    if reader.take(3)? != [0; 3] {
        return Err(corrupt("data page reserved bytes are non-zero"));
    }
    let codec = PageCodecKey::new(reader.u16()?, reader.u16()?);
    let flags = reader.u32()?;
    let decoded_bytes = reader.u32()? as usize;
    let encoded_bytes = reader.u32()? as usize;
    let record_count = reader.u32()?;
    let reserved = reader.u32()?;
    let next_offset = reader.u64()?;
    let encoded_crc32 = reader.u32()?;
    let decoded_crc32 = reader.u32()?;
    let tenant_bytes = usize::from(reader.u16()?);
    let value_bytes = usize::from(reader.u16()?);
    let first_bytes = usize::from(reader.u16()?);
    let last_bytes = usize::from(reader.u16()?);
    let header_crc = reader.u32()?;
    let padding = reader.take(PAGE_PREFIX_BYTES - 72)?;
    reader.finish()?;
    let mut identity = SliceReader::new(&bytes[PAGE_PREFIX_BYTES..]);
    let tenant = string(&mut identity, tenant_bytes, "tenant")?;
    let value = string(&mut identity, value_bytes, "value")?;
    let first_id = string(&mut identity, first_bytes, "first ID")?;
    let last_id = string(&mut identity, last_bytes, "last ID")?;
    identity.finish()?;
    let calculated_next = offset
        .checked_add(header_bytes as u64)
        .and_then(|value| value.checked_add(encoded_bytes as u64))
        .ok_or_else(|| corrupt("data page range overflow"))?;
    let raw = codec == PageCodecKey::raw();
    let key = EntryKey {
        kind,
        tenant,
        value,
    };
    if major != MAJOR
        || minor != MINOR
        || header_bytes != bytes.len()
        || expected.is_some_and(|expected| key != *expected)
        || padding.iter().any(|byte| *byte != 0)
        || !matches!(flags, RAW_FLAGS | COMPRESSED_FLAGS)
        || raw != (flags == RAW_FLAGS)
        || decoded_bytes == 0
        || decoded_bytes > shape.max_record_bytes
        || encoded_bytes == 0
        || encoded_bytes > shape.max_record_bytes
        || (raw && decoded_bytes != encoded_bytes)
        || (!raw && decoded_bytes > encoded_bytes.saturating_mul(shape.expansion_ratio))
        || record_count == 0
        || reserved != 0
        || first_id > last_id
        || (kind == EntryKind::Document
            && (record_count != 1 || first_id != key.value || last_id != key.value))
        || next_offset != calculated_next
        || next_offset > extent_end
        || header_crc != page_header_crc(bytes)?
    {
        return Err(corrupt("data page header shape or checksum is invalid"));
    }
    Ok(PageHeader {
        key,
        codec,
        flags,
        decoded_bytes,
        record_count,
        next_offset,
        encoded_crc32,
        decoded_crc32,
        first_id,
        last_id,
    })
}

fn page_header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() < PAGE_PREFIX_BYTES {
        return Err(corrupt("page header is truncated"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..PAGE_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[PAGE_CRC_OFFSET + 4..]);
    Ok(hasher.finalize())
}

fn decode_page(
    encoded: &[u8],
    header: &PageHeader,
    shape: DataShape,
    decoders: &mut PageCodecDecoderPool,
    metrics: &PagedFullTextMetrics,
) -> Result<Vec<u8>> {
    if header.flags == RAW_FLAGS {
        if header.encoded_crc32 != header.decoded_crc32 {
            return Err(corrupt("raw data page checksums disagree"));
        }
        return Ok(encoded.to_vec());
    }
    let decoded = decoders
        .decode(
            header.codec,
            encoded,
            header.decoded_bytes,
            shape.max_record_bytes,
            shape.expansion_ratio,
        )
        .map_err(|error| StableError::new("PAGED_FULLTEXT_CODEC", error.message))?;
    metrics.decoded_checksum(decoded.len());
    if checksum::hash(&decoded) != header.decoded_crc32 {
        metrics.checksum_failure();
        return Err(corrupt("data page decoded checksum is invalid"));
    }
    Ok(decoded)
}

pub(super) fn encode_posting(posting: &Posting) -> Result<Vec<u8>> {
    if posting.document_id.is_empty()
        || posting.document_id.len() > MAX_STRING_BYTES
        || posting.positions.is_empty()
        || posting.positions.windows(2).any(|pair| pair[0] >= pair[1])
        || posting
            .positions
            .last()
            .is_some_and(|position| *position >= posting.document_length)
    {
        return Err(corrupt("posting record shape is invalid"));
    }
    let mut output = Vec::new();
    put_u16(&mut output, posting.document_id.len() as u16);
    output.extend_from_slice(posting.document_id.as_bytes());
    put_u64(&mut output, posting.source_commit.0);
    put_u32(&mut output, posting.document_length);
    put_u32(&mut output, posting.positions.len() as u32);
    let mut previous = 0_u32;
    for (index, position) in posting.positions.iter().copied().enumerate() {
        let delta = if index == 0 {
            position
        } else {
            position
                .checked_sub(previous)
                .ok_or_else(|| corrupt("posting position underflow"))?
        };
        put_var_u32(&mut output, delta);
        previous = position;
    }
    Ok(output)
}

fn decode_posting(reader: &mut SliceReader<'_>, with_positions: bool) -> Result<DecodedPosting> {
    let id_bytes = usize::from(reader.u16()?);
    let document_id = string(reader, id_bytes, "posting document ID")?;
    let source_commit = CommitSeq(reader.u64()?);
    let document_length = reader.u32()?;
    let position_count = reader.u32()? as usize;
    if position_count == 0 || position_count > reader.remaining() {
        return Err(corrupt("posting position count is outside its record"));
    }
    let mut positions = Vec::new();
    if with_positions {
        positions
            .try_reserve_exact(position_count)
            .map_err(|_| limit("posting position allocation failed"))?;
    }
    let mut previous = 0_u32;
    for index in 0..position_count {
        let delta = read_var_u32(reader)?;
        let position = if index == 0 {
            delta
        } else {
            previous
                .checked_add(delta)
                .ok_or_else(|| corrupt("posting position overflow"))?
        };
        if index != 0 && position <= previous || position >= document_length {
            return Err(corrupt("posting positions are invalid"));
        }
        if with_positions {
            positions.push(position);
        }
        previous = position;
    }
    Ok(DecodedPosting {
        document_id,
        source_commit,
        hit: TermHit {
            document_length,
            frequency: position_count,
            positions,
        },
    })
}

pub(super) fn encode_document(
    id: &str,
    document: &cognivium_index_bm25_core::IndexedDocument,
) -> Result<Vec<u8>> {
    if id.is_empty() || id.len() > MAX_STRING_BYTES || document.terms.len() > u32::MAX as usize {
        return Err(limit("document metadata identity or term count is invalid"));
    }
    let mut output = Vec::new();
    put_u16(&mut output, id.len() as u16);
    output.extend_from_slice(id.as_bytes());
    put_u64(&mut output, document.source_commit.0);
    put_u32(&mut output, document.length);
    put_u32(&mut output, document.terms.len() as u32);
    for term in document.terms.keys() {
        if term.is_empty() || term.len() > MAX_STRING_BYTES {
            return Err(limit("document metadata term exceeds its byte limit"));
        }
        put_u16(&mut output, term.len() as u16);
        output.extend_from_slice(term.as_bytes());
    }
    Ok(output)
}

fn decode_document(
    bytes: &[u8],
    expected_id: &str,
) -> Result<cognivium_index_bm25_core::IndexedDocument> {
    let mut reader = SliceReader::new(bytes);
    let id_bytes = usize::from(reader.u16()?);
    let id = string(&mut reader, id_bytes, "document ID")?;
    let source_commit = CommitSeq(reader.u64()?);
    let length = reader.u32()?;
    let term_count = reader.u32()? as usize;
    if id != expected_id || length == 0 {
        return Err(corrupt("document metadata identity or length is invalid"));
    }
    let mut terms = BTreeMap::new();
    let mut previous: Option<String> = None;
    for _ in 0..term_count {
        let term_bytes = usize::from(reader.u16()?);
        let term = string(&mut reader, term_bytes, "document term")?;
        if previous.as_ref().is_some_and(|value| value >= &term) {
            return Err(corrupt("document metadata terms are not strictly ordered"));
        }
        previous = Some(term.clone());
        terms.insert(term, Vec::new());
    }
    reader.finish()?;
    Ok(cognivium_index_bm25_core::IndexedDocument {
        length,
        source_commit,
        terms,
    })
}

fn string(reader: &mut SliceReader<'_>, bytes: usize, label: &str) -> Result<String> {
    if bytes == 0 || bytes > MAX_STRING_BYTES {
        return Err(corrupt(format!("{label} length is invalid")));
    }
    std::str::from_utf8(reader.take(bytes)?)
        .map(str::to_owned)
        .map_err(|_| corrupt(format!("{label} is not UTF-8")))
}

fn tenant_entry(tenant: &str, statistics: TenantStatistics) -> DirectoryEntry {
    DirectoryEntry {
        key: EntryKey::tenant(tenant),
        data_start: 0,
        data_end: 0,
        page_count: 0,
        record_count: statistics.document_count,
        auxiliary_one: statistics.document_count,
        auxiliary_two: statistics.total_document_length,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posting_position_count_is_bounded_by_the_record_before_allocation() {
        let mut bytes = Vec::new();
        put_u16(&mut bytes, 1);
        bytes.push(b'a');
        put_u64(&mut bytes, 1);
        put_u32(&mut bytes, 1);
        put_u32(&mut bytes, u32::MAX);
        let mut reader = SliceReader::new(&bytes);
        assert_eq!(
            decode_posting(&mut reader, true).unwrap_err().code,
            "PAGED_FULLTEXT_CORRUPT"
        );
    }
}
