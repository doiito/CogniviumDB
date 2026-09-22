use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum, io_errors::stable_io_error as map_io_error};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_types::CommitSeq;

use super::record::RunRecord;

const FILE_MAGIC: &[u8; 8] = b"CGAGRUN2";
const PAGE_MAGIC: &[u8; 8] = b"CGAGPAG2";
const FOOTER_MAGIC: &[u8; 8] = b"CGAGEND2";
const MAJOR: u16 = 2;
const MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 128;
const PAGE_HEADER_BYTES: usize = 128;
const FILE_FOOTER_BYTES: usize = 192;
const FILE_HEADER_CRC_OFFSET: usize = 124;
const PAGE_HEADER_CRC_OFFSET: usize = 124;
const FOOTER_CRC_OFFSET: usize = 188;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunSpec {
    pub(crate) page_payload_bytes: u32,
    pub(crate) maximum_record_bytes: u32,
    pub(crate) read_extent_bytes: u32,
    pub(crate) snapshot: CommitSeq,
    pub(crate) config_digest: [u8; 32],
}

impl RunSpec {
    pub(crate) fn new(
        page_payload_bytes: u32,
        maximum_record_bytes: u32,
        snapshot: CommitSeq,
        canonical_config: &[u8],
    ) -> Result<Self> {
        Self::new_with_extent(
            page_payload_bytes,
            maximum_record_bytes,
            256 * 1024,
            snapshot,
            canonical_config,
        )
    }

    pub(crate) fn new_with_extent(
        page_payload_bytes: u32,
        maximum_record_bytes: u32,
        read_extent_bytes: u32,
        snapshot: CommitSeq,
        canonical_config: &[u8],
    ) -> Result<Self> {
        Self {
            page_payload_bytes,
            maximum_record_bytes,
            read_extent_bytes,
            snapshot,
            config_digest: *blake3::hash(canonical_config).as_bytes(),
        }
        .validate()
    }

    pub(crate) fn validate(self) -> Result<Self> {
        if !(32 * 1024..=64 * 1024).contains(&self.page_payload_bytes)
            || !self.page_payload_bytes.is_power_of_two()
            || self.maximum_record_bytes == 0
            || self.maximum_record_bytes > self.page_payload_bytes
            || !(256 * 1024..=4 * 1024 * 1024).contains(&self.read_extent_bytes)
            || !self
                .read_extent_bytes
                .is_multiple_of(self.page_payload_bytes)
            || self.config_digest == [0; 32]
        {
            return Err(limit("graph run specification is invalid"));
        }
        Ok(self)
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

pub(crate) trait RunRecordSource: std::fmt::Debug + Send {
    fn next_record(&mut self) -> Result<Option<RunRecord>>;
}

pub(crate) trait RunRecordSink {
    fn emit(&mut self, record: RunRecord) -> Result<()>;
}

#[derive(Debug)]
struct VecRecordSource(std::vec::IntoIter<RunRecord>);

impl RunRecordSource for VecRecordSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        Ok(self.0.next())
    }
}

impl RunEmitter {
    pub(crate) fn from_records(spec: RunSpec, records: Vec<RunRecord>) -> Result<Self> {
        let maximum_records = u64::try_from(records.len())
            .map_err(|_| limit("graph run record count exceeds u64"))?;
        let maximum_payload_bytes = records.iter().try_fold(0_u64, |total, record| {
            add(total, record.encoded_bytes()? as u64)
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
        let maximum_bytes = maximum_run_bytes(maximum_records, maximum_payload_bytes)?;
        Ok(Self {
            spec: spec.validate()?,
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
            return Err(contract("graph run emitter cannot be consumed twice"));
        }
        let mut source = self
            .source
            .take()
            .ok_or_else(|| contract("graph run emitter source is absent"))?;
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
    write_run_with(
        spec,
        maximum_records,
        maximum_payload_bytes,
        output,
        |sink| {
            while let Some(record) = source.next_record()? {
                sink.emit(record)?;
            }
            Ok(())
        },
    )
}

pub(crate) fn write_run_with(
    spec: RunSpec,
    maximum_records: u64,
    maximum_payload_bytes: u64,
    output: &mut dyn Write,
    produce: impl FnOnce(&mut dyn RunRecordSink) -> Result<()>,
) -> Result<RunSummary> {
    let spec = spec.validate()?;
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
        previous: None,
        page: Vec::with_capacity(spec.page_payload_bytes as usize),
        page_records: 0,
        page_first: None,
        page_last: None,
    };
    produce(&mut writer)?;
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
    previous: Option<RunRecord>,
    page: Vec<u8>,
    page_records: u32,
    page_first: Option<[u8; 32]>,
    page_last: Option<[u8; 32]>,
}

impl RunRecordSink for RunWriter<'_> {
    fn emit(&mut self, record: RunRecord) -> Result<()> {
        self.push(record)
    }
}

impl RunWriter<'_> {
    fn push(&mut self, record: RunRecord) -> Result<()> {
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous > &record)
        {
            return Err(corrupt("graph run records are not ordered"));
        }
        let encoded_bytes = record.encoded_bytes()?;
        if encoded_bytes > self.spec.maximum_record_bytes as usize {
            return Err(limit("graph run record exceeds its frozen maximum"));
        }
        if !self.page.is_empty()
            && self
                .page
                .len()
                .checked_add(encoded_bytes)
                .is_none_or(|bytes| bytes > self.spec.page_payload_bytes as usize)
        {
            self.flush_page()?;
        }
        let key_digest = digest_bytes(&record);
        if self.page.is_empty() {
            self.page_first = Some(key_digest);
        }
        record.encode(&mut self.page)?;
        self.page_last = Some(key_digest);
        self.page_records = self
            .page_records
            .checked_add(1)
            .ok_or_else(|| limit("graph run page record count overflow"))?;
        self.records = self
            .records
            .checked_add(1)
            .filter(|records| *records <= self.maximum_records)
            .ok_or_else(|| limit("graph run source exceeds its record bound"))?;
        self.previous = Some(record);
        Ok(())
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.page.is_empty() {
            return Ok(());
        }
        let first = self
            .page_first
            .ok_or_else(|| corrupt("graph run page first fence is absent"))?;
        let last = self
            .page_last
            .ok_or_else(|| corrupt("graph run page last fence is absent"))?;
        let next_offset = self
            .file_bytes
            .checked_add(PAGE_HEADER_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(self.page.len() as u64))
            .ok_or_else(|| limit("graph run page offset overflow"))?;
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
            self.first_key_digest = first;
        }
        self.last_key_digest = last;
        self.pages = add(self.pages, 1)?;
        self.payload_bytes = add(self.payload_bytes, self.page.len() as u64)?;
        if self.payload_bytes > self.maximum_payload_bytes {
            return Err(limit("graph run payload exceeds frozen bound"));
        }
        self.file_bytes = next_offset;
        self.page.clear();
        self.page_records = 0;
        self.page_first = None;
        self.page_last = None;
        Ok(())
    }

    fn finish(mut self) -> Result<RunSummary> {
        self.flush_page()?;
        let file_bytes = add(self.file_bytes, FILE_FOOTER_BYTES as u64)?;
        let summary = RunSummary {
            records: self.records,
            pages: self.pages,
            payload_bytes: self.payload_bytes,
            file_bytes,
            first_key_digest: self.first_key_digest,
            last_key_digest: self.last_key_digest,
            payload_digest: *self.payload_hasher.finalize().as_bytes(),
        };
        validate_empty(&summary)?;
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
    previous: Option<RunRecord>,
    extent_start: u64,
    extent: Vec<u8>,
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
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        expected: &RunSummary,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        if source.len() < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64 {
            return Err(corrupt("graph run is truncated"));
        }
        parse_file_header(&read_exact(&source, 0, FILE_HEADER_BYTES)?, spec)?;
        let footer_offset = source
            .len()
            .checked_sub(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("graph run footer offset is invalid"))?;
        let observed = parse_footer(
            &read_exact(&source, footer_offset, FILE_FOOTER_BYTES)?,
            source.len(),
        )?;
        if &observed != expected {
            return Err(corrupt("graph run footer differs from workspace receipt"));
        }
        validate_empty(&observed)?;
        Ok(Self {
            source,
            spec,
            expected: observed,
            footer_offset,
            next_page_offset: FILE_HEADER_BYTES as u64,
            page: None,
            records: 0,
            pages: 0,
            payload_bytes: 0,
            first_key_digest: [0; 32],
            last_key_digest: [0; 32],
            payload_hasher: blake3::Hasher::new(),
            previous: None,
            extent_start: 0,
            extent: Vec::new(),
            exhausted: false,
        })
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<RunRecord>> {
        if self.exhausted {
            return Ok(None);
        }
        loop {
            if let Some(page) = &mut self.page
                && page.records < page.expected_records
            {
                let (record, consumed) = RunRecord::decode(&page.bytes, page.offset)?;
                if consumed > self.spec.maximum_record_bytes as usize {
                    return Err(corrupt("graph run record exceeds header maximum"));
                }
                if self
                    .previous
                    .as_ref()
                    .is_some_and(|previous| previous > &record)
                {
                    return Err(corrupt("graph run reader observed order regression"));
                }
                page.offset = page
                    .offset
                    .checked_add(consumed)
                    .ok_or_else(|| corrupt("graph run page cursor overflow"))?;
                page.records += 1;
                let digest = digest_bytes(&record);
                page.first.get_or_insert(digest);
                page.last = Some(digest);
                self.records = add(self.records, 1)?;
                self.previous = Some(record.clone());
                return Ok(Some(record));
            }
            self.finish_page()?;
            if self.next_page_offset == self.footer_offset {
                self.finish_run()?;
                self.exhausted = true;
                return Ok(None);
            }
            self.load_page()?;
        }
    }

    fn load_page(&mut self) -> Result<()> {
        if self.next_page_offset > self.footer_offset {
            return Err(corrupt("graph run page crosses footer"));
        }
        let header = self.read_cached(self.next_page_offset, PAGE_HEADER_BYTES)?;
        let parsed = parse_page_header(&header, self.pages, self.next_page_offset)?;
        if parsed.payload_bytes > self.spec.page_payload_bytes
            || parsed.next_offset > self.footer_offset
        {
            return Err(corrupt("graph run page payload crosses footer"));
        }
        let bytes = self.read_cached(
            add(self.next_page_offset, PAGE_HEADER_BYTES as u64)?,
            parsed.payload_bytes as usize,
        )?;
        if checksum::hash(&bytes) != parsed.encoded_crc
            || checksum::hash(&bytes) != parsed.decoded_crc
        {
            return Err(corrupt("graph run page payload CRC differs"));
        }
        self.payload_hasher.update(&bytes);
        self.payload_bytes = add(self.payload_bytes, bytes.len() as u64)?;
        self.next_page_offset = parsed.next_offset;
        self.page = Some(PageState {
            bytes,
            offset: 0,
            expected_records: parsed.records,
            records: 0,
            expected_first: parsed.first,
            expected_last: parsed.last,
            first: None,
            last: None,
        });
        self.pages = add(self.pages, 1)?;
        Ok(())
    }

    fn read_cached(&mut self, offset: u64, bytes: usize) -> Result<Vec<u8>> {
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("graph run extent range overflow"))?;
        let cached_end = self
            .extent_start
            .checked_add(self.extent.len() as u64)
            .ok_or_else(|| corrupt("graph run cached extent overflow"))?;
        if offset < self.extent_start || end > cached_end {
            if end > self.footer_offset {
                return Err(corrupt("graph run extent crosses footer"));
            }
            let available = self
                .footer_offset
                .checked_sub(offset)
                .ok_or_else(|| corrupt("graph run extent offset is invalid"))?;
            let read_bytes = available.min(u64::from(self.spec.read_extent_bytes));
            let read_bytes = usize::try_from(read_bytes)
                .map_err(|_| limit("graph run extent exceeds address space"))?;
            self.extent = read_exact(&self.source, offset, read_bytes)?;
            self.extent_start = offset;
        }
        let start = usize::try_from(
            offset
                .checked_sub(self.extent_start)
                .ok_or_else(|| corrupt("graph run cached extent start underflow"))?,
        )
        .map_err(|_| corrupt("graph run cached extent start exceeds address space"))?;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| corrupt("graph run cached extent end overflow"))?;
        self.extent
            .get(start..end)
            .map(<[u8]>::to_vec)
            .ok_or_else(|| corrupt("graph run cached extent is truncated"))
    }

    fn finish_page(&mut self) -> Result<()> {
        let Some(page) = self.page.take() else {
            return Ok(());
        };
        if page.records != page.expected_records
            || page.offset != page.bytes.len()
            || page.first != Some(page.expected_first)
            || page.last != Some(page.expected_last)
        {
            return Err(corrupt("graph run page record proof differs"));
        }
        if self.pages == 1 {
            self.first_key_digest = page.expected_first;
        }
        self.last_key_digest = page.expected_last;
        Ok(())
    }

    fn finish_run(&self) -> Result<()> {
        if self.records != self.expected.records
            || self.pages != self.expected.pages
            || self.payload_bytes != self.expected.payload_bytes
            || self.first_key_digest != self.expected.first_key_digest
            || self.last_key_digest != self.expected.last_key_digest
            || *self.payload_hasher.clone().finalize().as_bytes() != self.expected.payload_digest
        {
            return Err(corrupt("graph run accumulated proof differs"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct PageHeader {
    records: u32,
    payload_bytes: u32,
    next_offset: u64,
    first: [u8; 32],
    last: [u8; 32],
    decoded_crc: u32,
    encoded_crc: u32,
}

fn encode_file_header(spec: RunSpec) -> Result<[u8; FILE_HEADER_BYTES]> {
    let mut bytes = [0_u8; FILE_HEADER_BYTES];
    bytes[..8].copy_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, 8, MAJOR)?;
    put_u16(&mut bytes, 10, MINOR)?;
    put_u32(&mut bytes, 12, FILE_HEADER_BYTES as u32)?;
    put_u32(&mut bytes, 16, spec.page_payload_bytes)?;
    put_u32(&mut bytes, 20, spec.maximum_record_bytes)?;
    put_u64(&mut bytes, 24, spec.snapshot.0)?;
    bytes[32..64].copy_from_slice(&spec.config_digest);
    put_u32(&mut bytes, 64, spec.read_extent_bytes)?;
    seal_crc(&mut bytes, FILE_HEADER_CRC_OFFSET)?;
    Ok(bytes)
}

fn parse_file_header(bytes: &[u8], spec: RunSpec) -> Result<()> {
    verify_crc(bytes, FILE_HEADER_CRC_OFFSET)?;
    if bytes.len() != FILE_HEADER_BYTES
        || bytes.get(..8) != Some(FILE_MAGIC.as_slice())
        || read_u16(bytes, 8)? != MAJOR
        || read_u16(bytes, 10)? != MINOR
        || read_u32(bytes, 12)? != FILE_HEADER_BYTES as u32
        || read_u32(bytes, 16)? != spec.page_payload_bytes
        || read_u32(bytes, 20)? != spec.maximum_record_bytes
        || read_u64(bytes, 24)? != spec.snapshot.0
        || bytes.get(32..64) != Some(spec.config_digest.as_slice())
        || read_u32(bytes, 64)? != spec.read_extent_bytes
        || bytes[68..FILE_HEADER_CRC_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("graph run header identity differs"));
    }
    Ok(())
}

fn encode_page_header(
    ordinal: u64,
    records: u32,
    payload: &[u8],
    first: [u8; 32],
    last: [u8; 32],
    next_offset: u64,
) -> Result<[u8; PAGE_HEADER_BYTES]> {
    if records == 0 || payload.is_empty() {
        return Err(contract("graph run page declaration is invalid"));
    }
    let payload_bytes =
        u32::try_from(payload.len()).map_err(|_| limit("graph run page payload exceeds u32"))?;
    let mut bytes = [0_u8; PAGE_HEADER_BYTES];
    bytes[..8].copy_from_slice(PAGE_MAGIC);
    put_u64(&mut bytes, 8, ordinal)?;
    put_u32(&mut bytes, 16, records)?;
    put_u32(&mut bytes, 20, payload_bytes)?;
    put_u32(&mut bytes, 24, payload_bytes)?;
    put_u64(&mut bytes, 32, next_offset)?;
    bytes[40..72].copy_from_slice(&first);
    bytes[72..104].copy_from_slice(&last);
    let crc = checksum::hash(payload);
    put_u32(&mut bytes, 104, crc)?;
    put_u32(&mut bytes, 108, crc)?;
    seal_crc(&mut bytes, PAGE_HEADER_CRC_OFFSET)?;
    Ok(bytes)
}

fn parse_page_header(bytes: &[u8], ordinal: u64, offset: u64) -> Result<PageHeader> {
    verify_crc(bytes, PAGE_HEADER_CRC_OFFSET)?;
    let records = read_u32(bytes, 16)?;
    let decoded = read_u32(bytes, 20)?;
    let encoded = read_u32(bytes, 24)?;
    let next_offset = read_u64(bytes, 32)?;
    let first = array32(bytes, 40)?;
    let last = array32(bytes, 72)?;
    let expected_next = offset
        .checked_add(PAGE_HEADER_BYTES as u64)
        .and_then(|value| value.checked_add(u64::from(encoded)))
        .ok_or_else(|| corrupt("graph run page next offset overflow"))?;
    if bytes.len() != PAGE_HEADER_BYTES
        || bytes.get(..8) != Some(PAGE_MAGIC.as_slice())
        || read_u64(bytes, 8)? != ordinal
        || records == 0
        || encoded == 0
        || decoded != encoded
        || next_offset != expected_next
        || bytes[28..32].iter().any(|byte| *byte != 0)
        || bytes[112..PAGE_HEADER_CRC_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("graph run page header is invalid"));
    }
    Ok(PageHeader {
        records,
        payload_bytes: encoded,
        next_offset,
        first,
        last,
        decoded_crc: read_u32(bytes, 104)?,
        encoded_crc: read_u32(bytes, 108)?,
    })
}

fn encode_footer(summary: &RunSummary) -> Result<[u8; FILE_FOOTER_BYTES]> {
    let mut bytes = [0_u8; FILE_FOOTER_BYTES];
    bytes[..8].copy_from_slice(FOOTER_MAGIC);
    put_u16(&mut bytes, 8, MAJOR)?;
    put_u16(&mut bytes, 10, MINOR)?;
    put_u32(&mut bytes, 12, FILE_FOOTER_BYTES as u32)?;
    put_u64(&mut bytes, 16, summary.records)?;
    put_u64(&mut bytes, 24, summary.pages)?;
    put_u64(&mut bytes, 32, summary.payload_bytes)?;
    put_u64(&mut bytes, 40, summary.file_bytes)?;
    bytes[48..80].copy_from_slice(&summary.first_key_digest);
    bytes[80..112].copy_from_slice(&summary.last_key_digest);
    bytes[112..144].copy_from_slice(&summary.payload_digest);
    seal_crc(&mut bytes, FOOTER_CRC_OFFSET)?;
    Ok(bytes)
}

fn parse_footer(bytes: &[u8], file_bytes: u64) -> Result<RunSummary> {
    verify_crc(bytes, FOOTER_CRC_OFFSET)?;
    if bytes.len() != FILE_FOOTER_BYTES
        || bytes.get(..8) != Some(FOOTER_MAGIC.as_slice())
        || read_u16(bytes, 8)? != MAJOR
        || read_u16(bytes, 10)? != MINOR
        || read_u32(bytes, 12)? != FILE_FOOTER_BYTES as u32
        || read_u64(bytes, 40)? != file_bytes
        || bytes[144..FOOTER_CRC_OFFSET].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("graph run footer identity differs"));
    }
    Ok(RunSummary {
        records: read_u64(bytes, 16)?,
        pages: read_u64(bytes, 24)?,
        payload_bytes: read_u64(bytes, 32)?,
        file_bytes,
        first_key_digest: array32(bytes, 48)?,
        last_key_digest: array32(bytes, 80)?,
        payload_digest: array32(bytes, 112)?,
    })
}

fn validate_empty(summary: &RunSummary) -> Result<()> {
    let empty = summary.records == 0;
    if empty
        != (summary.pages == 0
            && summary.payload_bytes == 0
            && summary.first_key_digest == [0; 32]
            && summary.last_key_digest == [0; 32]
            && summary.payload_digest == *blake3::hash(&[]).as_bytes())
        || summary.file_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
    {
        return Err(corrupt("graph run empty shape is inconsistent"));
    }
    Ok(())
}

pub(crate) fn maximum_run_bytes(records: u64, payload_bytes: u64) -> Result<u64> {
    let pages = records;
    add(
        add(FILE_HEADER_BYTES as u64, FILE_FOOTER_BYTES as u64)?,
        add(payload_bytes, mul(pages, PAGE_HEADER_BYTES as u64)?)?,
    )
}

fn digest_bytes(record: &RunRecord) -> [u8; 32] {
    record.key_digest_bytes()
}

fn seal_crc(bytes: &mut [u8], offset: usize) -> Result<()> {
    let crc = checksum::hash(
        bytes
            .get(..offset)
            .ok_or_else(|| contract("graph run CRC offset is invalid"))?,
    );
    put_u32(bytes, offset, crc)
}

fn verify_crc(bytes: &[u8], offset: usize) -> Result<()> {
    let expected = read_u32(bytes, offset)?;
    if checksum::hash(
        bytes
            .get(..offset)
            .ok_or_else(|| corrupt("graph run CRC offset is invalid"))?,
    ) != expected
    {
        return Err(corrupt("graph run header CRC differs"));
    }
    Ok(())
}

fn read_exact(source: &Arc<dyn ArtifactByteSource>, offset: u64, bytes: usize) -> Result<Vec<u8>> {
    let mut output = vec![0; bytes];
    source
        .read_exact_at(offset, &mut output)
        .map_err(|error| map_io_error("GRAPH_ANALYTICS_EXTERNAL_IO", error))?;
    Ok(output)
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| map_io_error("GRAPH_ANALYTICS_EXTERNAL_IO", error))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) -> Result<()> {
    bytes
        .get_mut(offset..offset + 2)
        .ok_or_else(|| contract("graph run u16 offset is invalid"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<()> {
    bytes
        .get_mut(offset..offset + 4)
        .ok_or_else(|| contract("graph run u32 offset is invalid"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) -> Result<()> {
    bytes
        .get_mut(offset..offset + 8)
        .ok_or_else(|| contract("graph run u64 offset is invalid"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or_else(|| corrupt("graph run u16 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("graph run u16 width differs"))?,
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| corrupt("graph run u32 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("graph run u32 width differs"))?,
    ))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .get(offset..offset + 8)
            .ok_or_else(|| corrupt("graph run u64 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("graph run u64 width differs"))?,
    ))
}

fn array32(bytes: &[u8], offset: usize) -> Result<[u8; 32]> {
    bytes
        .get(offset..offset + 32)
        .ok_or_else(|| corrupt("graph run digest is truncated"))?
        .try_into()
        .map_err(|_| corrupt("graph run digest width differs"))
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph run byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph run byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::super::record::{RecordKind, RunRecord};
    use super::*;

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
    struct CountingSource {
        bytes: Vec<u8>,
        calls: Arc<AtomicU64>,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 24 * 1024, CommitSeq(17), b"canonical-config").unwrap()
    }

    fn records(count: usize) -> Vec<RunRecord> {
        (0..count)
            .map(|index| RunRecord::endpoint("tenant", &format!("vertex-{index:06}")))
            .collect::<Result<Vec<_>>>()
            .unwrap()
    }

    fn emit(records: Vec<RunRecord>) -> (Vec<u8>, RunSummary) {
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let summary = emitter.summary().unwrap().clone();
        assert_eq!(bytes.len() as u64, summary.file_bytes);
        (bytes, summary)
    }

    #[test]
    fn empty_and_multi_page_runs_round_trip() {
        for count in [0, 1, 2_000] {
            let expected = records(count);
            let (bytes, summary) = emit(expected.clone());
            let mut reader =
                RunReader::open(Arc::new(BytesSource(bytes)), spec(), &summary).unwrap();
            let mut observed = Vec::new();
            while let Some(record) = reader.next_record().unwrap() {
                observed.push(record);
            }
            assert_eq!(observed, expected);
            assert!(reader.next_record().unwrap().is_none());
        }
    }

    #[test]
    fn identity_order_and_every_integrity_layer_fail_closed() {
        let (bytes, summary) = emit(records(100));
        let mut wrong = spec();
        wrong.snapshot = CommitSeq(18);
        assert!(RunReader::open(Arc::new(BytesSource(bytes.clone())), wrong, &summary).is_err());

        for offset in [
            0,
            FILE_HEADER_CRC_OFFSET,
            FILE_HEADER_BYTES + 4,
            bytes.len() - 1,
        ] {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            let result = RunReader::open(Arc::new(BytesSource(damaged)), spec(), &summary)
                .and_then(|mut reader| {
                    while reader.next_record()?.is_some() {}
                    Ok(())
                });
            assert!(result.is_err(), "offset {offset}");
        }

        let descending = vec![
            RunRecord::endpoint("tenant", "z").unwrap(),
            RunRecord::endpoint("tenant", "a").unwrap(),
        ];
        let mut emitter = RunEmitter::from_records(spec(), descending).unwrap();
        assert!(emitter.emit(&mut Vec::new()).is_err());

        let mixed = vec![
            RunRecord::edge(RecordKind::EdgeBySource, "tenant", "a", "b", "claim", "rel").unwrap(),
            RunRecord::endpoint("tenant", "a").unwrap(),
        ];
        let mut emitter = RunEmitter::from_records(spec(), mixed).unwrap();
        assert!(emitter.emit(&mut Vec::new()).is_err());
    }

    #[test]
    fn maximum_size_dominates_every_page_split() {
        for count in 0..200 {
            let (bytes, _) = emit(records(count));
            let payload = records(count)
                .iter()
                .map(|record| record.encoded_bytes().unwrap() as u64)
                .sum();
            assert!(bytes.len() as u64 <= maximum_run_bytes(count as u64, payload).unwrap());
        }
    }

    #[test]
    fn hdd_extent_prefetch_keeps_page_validation_but_coalesces_backend_reads() {
        let expected = records(12_000);
        let (bytes, summary) = emit(expected.clone());
        assert!(summary.pages > 10);
        let calls = Arc::new(AtomicU64::new(0));
        let source = Arc::new(CountingSource {
            bytes,
            calls: calls.clone(),
        });
        let mut reader = RunReader::open(source, spec(), &summary).unwrap();
        let mut observed = 0;
        while reader.next_record().unwrap().is_some() {
            observed += 1;
        }
        assert_eq!(observed, expected.len());
        let page_section = summary.file_bytes - FILE_HEADER_BYTES as u64 - FILE_FOOTER_BYTES as u64;
        let expected_extents = page_section.div_ceil(u64::from(spec().read_extent_bytes));
        assert!(calls.load(Ordering::Relaxed) <= expected_extents + 3);
        assert!(calls.load(Ordering::Relaxed) < summary.pages);
    }
}
