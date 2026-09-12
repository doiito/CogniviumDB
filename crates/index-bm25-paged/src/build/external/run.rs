use std::fmt::Debug;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_types::CommitSeq;

use super::record::{RunKey, RunRecord, decode, encode, key_digest};

const FILE_MAGIC: &[u8; 8] = b"CGFTRUN1";
const PAGE_MAGIC: &[u8; 8] = b"CGFRPAG1";
const FOOTER_MAGIC: &[u8; 8] = b"CGFREND1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 96;
const PAGE_HEADER_BYTES: usize = 128;
const FILE_FOOTER_BYTES: usize = 160;
const FILE_HEADER_CRC_OFFSET: usize = 64;
const PAGE_HEADER_CRC_OFFSET: usize = 44;
const FOOTER_CRC_OFFSET: usize = 144;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunSpec {
    pub(crate) page_payload_bytes: usize,
    pub(crate) maximum_record_bytes: usize,
    pub(crate) snapshot: CommitSeq,
    pub(crate) config_digest: [u8; 32],
}

impl RunSpec {
    pub(crate) fn validate(self) -> Result<Self> {
        if self.page_payload_bytes == 0
            || self.maximum_record_bytes < self.page_payload_bytes
            || self.page_payload_bytes > u32::MAX as usize
            || self.maximum_record_bytes > u32::MAX as usize
        {
            return Err(limit("external run specification is invalid"));
        }
        Ok(self)
    }
}

pub(crate) trait RunRecordSource: Debug {
    fn next_record(&mut self) -> Result<Option<RunRecord>>;
}

#[derive(Debug)]
struct VecRecordSource(std::vec::IntoIter<RunRecord>);

impl RunRecordSource for VecRecordSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunSummary {
    pub(crate) records: u64,
    pub(crate) pages: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) file_bytes: u64,
    pub(crate) first_key_digest: [u8; 32],
    pub(crate) last_key_digest: [u8; 32],
    pub(crate) payload_digest: [u8; 32],
}

#[derive(Debug)]
pub(crate) struct RunEmitter {
    spec: RunSpec,
    maximum_records: u64,
    maximum_payload_bytes: u64,
    maximum_bytes: u64,
    source: Option<Box<dyn RunRecordSource>>,
    summary: Option<RunSummary>,
}

impl RunEmitter {
    pub(crate) fn from_records(spec: RunSpec, records: Vec<RunRecord>) -> Result<Self> {
        let maximum_records = u64::try_from(records.len())
            .map_err(|_| limit("external run record count exceeds u64"))?;
        let maximum_payload_bytes = records.iter().try_fold(0_u64, |total, record| {
            total
                .checked_add(record.encoded_bytes()? as u64)
                .ok_or_else(|| limit("external run payload byte count overflow"))
        })?;
        Self::new(
            spec,
            maximum_records,
            maximum_payload_bytes,
            Box::new(VecRecordSource(records.into_iter())),
        )
    }

    pub(crate) fn new(
        spec: RunSpec,
        maximum_records: u64,
        maximum_payload_bytes: u64,
        source: Box<dyn RunRecordSource>,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        let maximum_bytes = maximum_run_bytes(maximum_records, maximum_payload_bytes)?;
        Ok(Self {
            spec,
            maximum_records,
            maximum_payload_bytes,
            maximum_bytes,
            source: Some(source),
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<&RunSummary> {
        self.summary.as_ref()
    }
}

impl ArtifactFileEmitter for RunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("external run emitter cannot be consumed twice"));
        }
        let mut source = self
            .source
            .take()
            .ok_or_else(|| corrupt("external run source is missing"))?;
        self.summary = Some(write_run(
            self.spec,
            self.maximum_records,
            self.maximum_payload_bytes,
            source.as_mut(),
            output,
        )?);
        Ok(())
    }
}

fn write_run(
    spec: RunSpec,
    maximum_records: u64,
    maximum_payload_bytes: u64,
    source: &mut dyn RunRecordSource,
    output: &mut dyn Write,
) -> Result<RunSummary> {
    write_all(output, &encode_file_header(spec)?)?;
    let mut writer = RunWriter {
        spec,
        maximum_records,
        maximum_payload_bytes,
        output,
        file_bytes: FILE_HEADER_BYTES as u64,
        records: 0,
        pages: 0,
        payload_bytes: 0,
        first_key_digest: [0; 32],
        last_key_digest: [0; 32],
        payload_hasher: blake3::Hasher::new(),
        previous_key: None,
        page: Vec::with_capacity(spec.page_payload_bytes),
        page_records: 0,
        page_first: None,
        page_last: None,
    };
    while let Some(record) = source.next_record()? {
        writer.push(record)?;
    }
    writer.finish()
}

struct RunWriter<'a> {
    spec: RunSpec,
    maximum_records: u64,
    maximum_payload_bytes: u64,
    output: &'a mut dyn Write,
    file_bytes: u64,
    records: u64,
    pages: u64,
    payload_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    payload_hasher: blake3::Hasher,
    previous_key: Option<RunKey>,
    page: Vec<u8>,
    page_records: u32,
    page_first: Option<RunKey>,
    page_last: Option<RunKey>,
}

impl RunWriter<'_> {
    fn push(&mut self, record: RunRecord) -> Result<()> {
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt("external run records are not strictly ordered"));
        }
        let encoded_bytes = record.encoded_bytes()?;
        if encoded_bytes > self.spec.maximum_record_bytes {
            return Err(limit("external run record exceeds its configured maximum"));
        }
        if !self.page.is_empty()
            && self
                .page
                .len()
                .checked_add(encoded_bytes)
                .is_none_or(|bytes| bytes > self.spec.page_payload_bytes)
        {
            self.flush_page()?;
        }
        if self.page.is_empty() {
            self.page_first = Some(record.key.clone());
            self.page
                .try_reserve(encoded_bytes)
                .map_err(|_| limit("external run page allocation failed"))?;
        }
        encode(&record, &mut self.page)?;
        self.page_records = self
            .page_records
            .checked_add(1)
            .ok_or_else(|| limit("external run page record count overflow"))?;
        self.page_last = Some(record.key.clone());
        self.previous_key = Some(record.key);
        self.records = self
            .records
            .checked_add(1)
            .filter(|records| *records <= self.maximum_records)
            .ok_or_else(|| limit("external run source exceeds its record bound"))?;
        if self.page.len() > self.spec.page_payload_bytes {
            self.flush_page()?;
        }
        Ok(())
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.page.is_empty() {
            return Ok(());
        }
        let first = self
            .page_first
            .as_ref()
            .ok_or_else(|| corrupt("external run page first key is missing"))?;
        let last = self
            .page_last
            .as_ref()
            .ok_or_else(|| corrupt("external run page last key is missing"))?;
        let next_offset = self
            .file_bytes
            .checked_add(PAGE_HEADER_BYTES as u64)
            .and_then(|value| value.checked_add(self.page.len() as u64))
            .ok_or_else(|| limit("external run page offset overflow"))?;
        let header = encode_page_header(
            self.pages,
            self.page_records,
            &self.page,
            first,
            last,
            next_offset,
        )?;
        write_all(self.output, &header)?;
        write_all(self.output, &self.page)?;
        self.payload_hasher.update(&self.page);
        if self.pages == 0 {
            self.first_key_digest = key_digest(first);
        }
        self.last_key_digest = key_digest(last);
        self.pages = self
            .pages
            .checked_add(1)
            .ok_or_else(|| limit("external run page count overflow"))?;
        self.payload_bytes = self
            .payload_bytes
            .checked_add(self.page.len() as u64)
            .filter(|bytes| *bytes <= self.maximum_payload_bytes)
            .ok_or_else(|| limit("external run payload exceeds its byte bound"))?;
        self.file_bytes = next_offset;
        self.page.clear();
        self.page_records = 0;
        self.page_first = None;
        self.page_last = None;
        Ok(())
    }

    fn finish(mut self) -> Result<RunSummary> {
        self.flush_page()?;
        let file_bytes = self
            .file_bytes
            .checked_add(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| limit("external run file byte count overflow"))?;
        let summary = RunSummary {
            records: self.records,
            pages: self.pages,
            payload_bytes: self.payload_bytes,
            file_bytes,
            first_key_digest: self.first_key_digest,
            last_key_digest: self.last_key_digest,
            payload_digest: *self.payload_hasher.finalize().as_bytes(),
        };
        write_all(self.output, &encode_footer(&summary)?)?;
        Ok(summary)
    }
}

#[derive(Debug)]
pub(crate) struct RunReader {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    expected: RunSummary,
    footer_offset: u64,
    next_page_offset: u64,
    page: Option<PageState>,
    records: u64,
    pages: u64,
    payload_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    payload_hasher: blake3::Hasher,
    previous_key: Option<RunKey>,
    exhausted: bool,
}

#[derive(Debug)]
struct PageState {
    bytes: Vec<u8>,
    offset: usize,
    expected_records: u32,
    records: u32,
    expected_first: [u8; 32],
    expected_last: [u8; 32],
    first: Option<[u8; 32]>,
    last: Option<[u8; 32]>,
}

impl RunReader {
    pub(crate) fn open(source: Arc<dyn ArtifactByteSource>, spec: RunSpec) -> Result<Self> {
        let spec = spec.validate()?;
        if source.len() < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64 {
            return Err(corrupt("external run is truncated"));
        }
        parse_file_header(&read_exact(&source, 0, FILE_HEADER_BYTES)?, spec)?;
        let footer_offset = source
            .len()
            .checked_sub(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("external run footer offset is invalid"))?;
        let expected = parse_footer(
            &read_exact(&source, footer_offset, FILE_FOOTER_BYTES)?,
            source.len(),
        )?;
        validate_empty_shape(&expected)?;
        Ok(Self {
            source,
            spec,
            expected,
            footer_offset,
            next_page_offset: FILE_HEADER_BYTES as u64,
            page: None,
            records: 0,
            pages: 0,
            payload_bytes: 0,
            first_key_digest: [0; 32],
            last_key_digest: [0; 32],
            payload_hasher: blake3::Hasher::new(),
            previous_key: None,
            exhausted: false,
        })
    }

    pub(crate) fn summary(&self) -> &RunSummary {
        &self.expected
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<RunRecord>> {
        if self.exhausted {
            return Ok(None);
        }
        loop {
            if let Some(page) = &mut self.page {
                if page.records < page.expected_records {
                    let record = decode(&page.bytes, &mut page.offset, self.spec.snapshot)?;
                    if self
                        .previous_key
                        .as_ref()
                        .is_some_and(|previous| previous >= &record.key)
                    {
                        return Err(corrupt("external run records are not strictly ordered"));
                    }
                    let digest = key_digest(&record.key);
                    page.first.get_or_insert(digest);
                    page.last = Some(digest);
                    page.records += 1;
                    self.records = self
                        .records
                        .checked_add(1)
                        .ok_or_else(|| corrupt("external run record count overflow"))?;
                    if self.records == 1 {
                        self.first_key_digest = digest;
                    }
                    self.last_key_digest = digest;
                    self.previous_key = Some(record.key.clone());
                    return Ok(Some(record));
                }
                if page.offset != page.bytes.len()
                    || page.first != Some(page.expected_first)
                    || page.last != Some(page.expected_last)
                {
                    return Err(corrupt(
                        "external run page records disagree with its header",
                    ));
                }
                self.page = None;
            }
            if self.next_page_offset == self.footer_offset {
                self.finish()?;
                self.exhausted = true;
                return Ok(None);
            }
            self.load_page()?;
        }
    }

    fn load_page(&mut self) -> Result<()> {
        if self.next_page_offset > self.footer_offset {
            return Err(corrupt("external run page chain exceeds footer"));
        }
        let raw = read_exact(&self.source, self.next_page_offset, PAGE_HEADER_BYTES)?;
        let header = parse_page_header(
            &raw,
            self.pages,
            self.next_page_offset,
            self.footer_offset,
            self.spec,
        )?;
        let payload = read_exact(
            &self.source,
            self.next_page_offset + PAGE_HEADER_BYTES as u64,
            header.payload_bytes,
        )?;
        if checksum::hash(&payload) != header.payload_crc {
            return Err(corrupt("external run page payload checksum is invalid"));
        }
        self.payload_hasher.update(&payload);
        self.payload_bytes = self
            .payload_bytes
            .checked_add(payload.len() as u64)
            .ok_or_else(|| corrupt("external run payload byte count overflow"))?;
        self.pages = self
            .pages
            .checked_add(1)
            .ok_or_else(|| corrupt("external run page count overflow"))?;
        self.next_page_offset = header.next_offset;
        self.page = Some(PageState {
            bytes: payload,
            offset: 0,
            expected_records: header.records,
            records: 0,
            expected_first: header.first,
            expected_last: header.last,
            first: None,
            last: None,
        });
        Ok(())
    }

    fn finish(&self) -> Result<()> {
        let observed = RunSummary {
            records: self.records,
            pages: self.pages,
            payload_bytes: self.payload_bytes,
            file_bytes: self.source.len(),
            first_key_digest: self.first_key_digest,
            last_key_digest: self.last_key_digest,
            payload_digest: *self.payload_hasher.clone().finalize().as_bytes(),
        };
        if observed != self.expected {
            return Err(corrupt(
                "external run footer disagrees with decoded contents",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct PageHeader {
    records: u32,
    payload_bytes: usize,
    next_offset: u64,
    payload_crc: u32,
    first: [u8; 32],
    last: [u8; 32],
}

fn encode_file_header(spec: RunSpec) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_HEADER_BYTES);
    bytes.extend_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_HEADER_BYTES as u32);
    put_u32(&mut bytes, spec.page_payload_bytes as u32);
    put_u32(&mut bytes, spec.maximum_record_bytes as u32);
    put_u64(&mut bytes, spec.snapshot.0);
    bytes.extend_from_slice(&spec.config_digest);
    put_u32(&mut bytes, 0);
    bytes.resize(FILE_HEADER_BYTES, 0);
    let crc = crc_with_zero(&bytes, FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_file_header(bytes: &[u8], spec: RunSpec) -> Result<()> {
    if bytes.len() != FILE_HEADER_BYTES || bytes[..8] != FILE_MAGIC[..] {
        return Err(corrupt("external run file header is invalid"));
    }
    if get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u32(bytes, 12)? as usize != FILE_HEADER_BYTES
        || get_u32(bytes, 16)? as usize != spec.page_payload_bytes
        || get_u32(bytes, 20)? as usize != spec.maximum_record_bytes
        || CommitSeq(get_u64(bytes, 24)?) != spec.snapshot
        || array32(bytes, 32)? != spec.config_digest
        || get_u32(bytes, FILE_HEADER_CRC_OFFSET)? != crc_with_zero(bytes, FILE_HEADER_CRC_OFFSET)?
        || bytes[68..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("external run file header contract is invalid"));
    }
    Ok(())
}

fn encode_page_header(
    page: u64,
    records: u32,
    payload: &[u8],
    first: &RunKey,
    last: &RunKey,
    next_offset: u64,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(PAGE_HEADER_BYTES);
    bytes.extend_from_slice(PAGE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, PAGE_HEADER_BYTES as u32);
    put_u64(&mut bytes, page);
    put_u32(&mut bytes, records);
    put_u32(
        &mut bytes,
        u32::try_from(payload.len()).map_err(|_| limit("external run page exceeds u32"))?,
    );
    put_u64(&mut bytes, next_offset);
    put_u32(&mut bytes, checksum::hash(payload));
    put_u32(&mut bytes, 0);
    bytes.extend_from_slice(&key_digest(first));
    bytes.extend_from_slice(&key_digest(last));
    bytes.resize(PAGE_HEADER_BYTES, 0);
    let crc = crc_with_zero(&bytes, PAGE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, PAGE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_page_header(
    bytes: &[u8],
    expected_page: u64,
    offset: u64,
    footer_offset: u64,
    spec: RunSpec,
) -> Result<PageHeader> {
    if bytes.len() != PAGE_HEADER_BYTES || bytes[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("external run page header is invalid"));
    }
    let records = get_u32(bytes, 24)?;
    let payload_bytes = get_u32(bytes, 28)? as usize;
    let next_offset = get_u64(bytes, 32)?;
    let expected_next = offset
        .checked_add(PAGE_HEADER_BYTES as u64)
        .and_then(|value| value.checked_add(payload_bytes as u64))
        .ok_or_else(|| corrupt("external run page range overflow"))?;
    if get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u32(bytes, 12)? as usize != PAGE_HEADER_BYTES
        || get_u64(bytes, 16)? != expected_page
        || records == 0
        || payload_bytes == 0
        || payload_bytes > spec.maximum_record_bytes.max(spec.page_payload_bytes)
        || next_offset != expected_next
        || next_offset > footer_offset
        || get_u32(bytes, PAGE_HEADER_CRC_OFFSET)? != crc_with_zero(bytes, PAGE_HEADER_CRC_OFFSET)?
        || bytes[112..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("external run page header contract is invalid"));
    }
    Ok(PageHeader {
        records,
        payload_bytes,
        next_offset,
        payload_crc: get_u32(bytes, 40)?,
        first: array32(bytes, 48)?,
        last: array32(bytes, 80)?,
    })
}

fn encode_footer(summary: &RunSummary) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_FOOTER_BYTES);
    bytes.extend_from_slice(FOOTER_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_FOOTER_BYTES as u32);
    put_u64(&mut bytes, summary.records);
    put_u64(&mut bytes, summary.pages);
    put_u64(&mut bytes, summary.payload_bytes);
    put_u64(&mut bytes, summary.file_bytes);
    bytes.extend_from_slice(&summary.first_key_digest);
    bytes.extend_from_slice(&summary.last_key_digest);
    bytes.extend_from_slice(&summary.payload_digest);
    put_u32(&mut bytes, 0);
    bytes.resize(FILE_FOOTER_BYTES, 0);
    let crc = crc_with_zero(&bytes, FOOTER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, FOOTER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_footer(bytes: &[u8], source_bytes: u64) -> Result<RunSummary> {
    if bytes.len() != FILE_FOOTER_BYTES || bytes[..8] != FOOTER_MAGIC[..] {
        return Err(corrupt("external run footer is invalid"));
    }
    if get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u32(bytes, 12)? as usize != FILE_FOOTER_BYTES
        || get_u64(bytes, 40)? != source_bytes
        || get_u32(bytes, FOOTER_CRC_OFFSET)? != crc_with_zero(bytes, FOOTER_CRC_OFFSET)?
        || bytes[148..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("external run footer contract is invalid"));
    }
    Ok(RunSummary {
        records: get_u64(bytes, 16)?,
        pages: get_u64(bytes, 24)?,
        payload_bytes: get_u64(bytes, 32)?,
        file_bytes: get_u64(bytes, 40)?,
        first_key_digest: array32(bytes, 48)?,
        last_key_digest: array32(bytes, 80)?,
        payload_digest: array32(bytes, 112)?,
    })
}

fn validate_empty_shape(summary: &RunSummary) -> Result<()> {
    let empty = summary.records == 0;
    if empty != (summary.pages == 0 && summary.payload_bytes == 0)
        || empty != (summary.first_key_digest == [0; 32] && summary.last_key_digest == [0; 32])
        || (empty && summary.payload_digest != *blake3::hash(&[]).as_bytes())
    {
        return Err(corrupt("external run footer empty shape is invalid"));
    }
    Ok(())
}

pub(crate) fn maximum_run_bytes(records: u64, payload_bytes: u64) -> Result<u64> {
    records
        .checked_mul(PAGE_HEADER_BYTES as u64)
        .and_then(|headers| headers.checked_add(payload_bytes))
        .and_then(|bytes| bytes.checked_add(FILE_HEADER_BYTES as u64))
        .and_then(|bytes| bytes.checked_add(FILE_FOOTER_BYTES as u64))
        .ok_or_else(|| limit("external run maximum byte count overflow"))
}

pub(crate) fn maximum_run_set_bytes(records: u64, payload_bytes: u64, files: u64) -> Result<u64> {
    records
        .checked_mul(PAGE_HEADER_BYTES as u64)
        .and_then(|headers| headers.checked_add(payload_bytes))
        .and_then(|bytes| {
            files
                .checked_mul((FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64)
                .and_then(|envelopes| bytes.checked_add(envelopes))
        })
        .ok_or_else(|| limit("external run-set maximum byte count overflow"))
}

fn read_exact(source: &Arc<dyn ArtifactByteSource>, offset: u64, bytes: usize) -> Result<Vec<u8>> {
    let end = offset
        .checked_add(bytes as u64)
        .filter(|end| *end <= source.len())
        .ok_or_else(|| corrupt("external run read range is invalid"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(bytes)
        .map_err(|_| limit("external run read allocation failed"))?;
    output.resize(bytes, 0);
    source
        .read_exact_at(offset, &mut output)
        .map_err(|error| StableError::new("PAGED_FULLTEXT_RUN_IO", error.to_string()))?;
    debug_assert_eq!(end, offset + output.len() as u64);
    Ok(output)
}

fn crc_with_zero(bytes: &[u8], offset: usize) -> Result<u32> {
    let after = offset
        .checked_add(4)
        .filter(|after| *after <= bytes.len())
        .ok_or_else(|| corrupt("external run CRC field is out of bounds"))?;
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..offset]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[after..]);
    Ok(hasher.finalize())
}

fn array32(bytes: &[u8], offset: usize) -> Result<[u8; 32]> {
    bytes
        .get(offset..offset.saturating_add(32))
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("external run digest field is truncated"))
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset.saturating_add(2))
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("external run u16 field is truncated"))
}

fn get_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset.saturating_add(4))
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("external run u32 field is truncated"))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset.saturating_add(8))
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("external run u64 field is truncated"))
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn overwrite_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<()> {
    bytes
        .get_mut(offset..offset.saturating_add(4))
        .ok_or_else(|| corrupt("external run CRC field is truncated"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("PAGED_FULLTEXT_RUN_IO", error.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_RUN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;

    use super::*;
    use crate::model::{IndexedDocument, Posting};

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

    fn spec() -> RunSpec {
        RunSpec {
            page_payload_bytes: 128,
            maximum_record_bytes: 16 * 1024,
            snapshot: CommitSeq(9),
            config_digest: *blake3::hash(b"config").as_bytes(),
        }
    }

    fn records() -> Vec<RunRecord> {
        vec![
            RunRecord::posting(
                "tenant",
                "alpha",
                Posting {
                    document_id: "doc".to_owned(),
                    source_commit: CommitSeq(7),
                    document_length: 5,
                    positions: vec![0, 2, 4],
                },
            ),
            RunRecord::document(
                "tenant",
                "doc",
                Some(IndexedDocument {
                    length: 5,
                    source_commit: CommitSeq(7),
                    terms: BTreeMap::from([("alpha".to_owned(), Vec::new())]),
                }),
                CommitSeq(7),
            ),
        ]
    }

    fn encoded() -> (Vec<u8>, RunSummary) {
        let mut emitter = RunEmitter::from_records(spec(), records()).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        (bytes, emitter.summary().unwrap().clone())
    }

    fn decoded(bytes: Vec<u8>) -> Result<Vec<RunRecord>> {
        let mut reader = RunReader::open(
            Arc::new(BytesSource(bytes)) as Arc<dyn ArtifactByteSource>,
            spec(),
        )?;
        let mut output = Vec::new();
        while let Some(record) = reader.next_record()? {
            output.push(record);
        }
        Ok(output)
    }

    #[test]
    fn empty_and_multi_page_runs_round_trip_deterministically() {
        let mut empty = RunEmitter::from_records(spec(), Vec::new()).unwrap();
        let mut empty_bytes = Vec::new();
        empty.emit(&mut empty_bytes).unwrap();
        assert!(decoded(empty_bytes).unwrap().is_empty());

        let (first, summary) = encoded();
        let (second, _) = encoded();
        assert_eq!(first, second);
        assert!(summary.pages >= 1);
        assert_eq!(decoded(first).unwrap(), records());
    }

    #[test]
    fn every_run_integrity_layer_fails_closed() {
        let (canonical, _) = encoded();
        for offset in [
            0,
            FILE_HEADER_CRC_OFFSET,
            FILE_HEADER_BYTES,
            canonical.len() - 1,
        ] {
            let mut damaged = canonical.clone();
            damaged[offset] ^= 1;
            assert_eq!(
                decoded(damaged).unwrap_err().code,
                "PAGED_FULLTEXT_RUN_CORRUPT"
            );
        }
        let payload = FILE_HEADER_BYTES + PAGE_HEADER_BYTES;
        let mut damaged = canonical.clone();
        damaged[payload] ^= 1;
        assert_eq!(
            decoded(damaged).unwrap_err().code,
            "PAGED_FULLTEXT_RUN_CORRUPT"
        );
        assert!(decoded(canonical[..canonical.len() - 1].to_vec()).is_err());
    }

    #[test]
    fn run_rejects_wrong_order_and_frozen_identity() {
        let mut reversed = records();
        reversed.reverse();
        let mut emitter = RunEmitter::from_records(spec(), reversed).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_FULLTEXT_RUN_CORRUPT"
        );
        let (bytes, _) = encoded();
        let wrong = RunSpec {
            snapshot: CommitSeq(8),
            ..spec()
        };
        assert_eq!(
            RunReader::open(Arc::new(BytesSource(bytes)), wrong)
                .unwrap_err()
                .code,
            "PAGED_FULLTEXT_RUN_CORRUPT"
        );
    }
}
