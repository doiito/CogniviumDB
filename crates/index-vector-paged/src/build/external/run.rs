use std::fmt::Debug;
use std::io::Write;
use std::sync::Arc;

#[cfg(test)]
use cognivium_common::Digest;
use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactFileEmitter, VectorMetric, VectorMetricSpec, VectorNormalization,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::authority_plan::{AuthorityPlan, AuthorityPlanAccumulator};
use crate::config::MAX_STRING_BYTES;
use crate::model::DocumentKey;

const FILE_MAGIC: &[u8; 8] = b"CVPVRUN1";
const PAGE_MAGIC: &[u8; 8] = b"CVPVPAG1";
const FOOTER_MAGIC: &[u8; 8] = b"CVPVEND1";
const MAJOR: u16 = 1;
const MINOR: u16 = 2;
const FILE_HEADER_BYTES: usize = 96;
const PAGE_PREFIX_BYTES: usize = 160;
const FILE_FOOTER_BYTES: usize = 128;
const RECORD_PREFIX_BYTES: usize = 28;
const FILE_HEADER_CRC_OFFSET: usize = 72;
const PAGE_HEADER_CRC_OFFSET: usize = 100;
const FOOTER_CRC_OFFSET: usize = 112;
const VECTOR_FLAG: u16 = 1;
const TOMBSTONE_FLAG: u16 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunSpec {
    pub(crate) dimension: u32,
    pub(crate) metric: VectorMetric,
    pub(crate) curvature_bits: u64,
    pub(crate) normalization: VectorNormalization,
    pub(crate) page_payload_bytes: usize,
    pub(crate) snapshot: CommitSeq,
    pub(crate) config_digest: [u8; 32],
}

impl RunSpec {
    fn metric_spec(self) -> Result<VectorMetricSpec> {
        VectorMetricSpec::new(self.metric, f64::from_bits(self.curvature_bits))
            .map_err(|error| limit(error.message))
    }

    pub(crate) fn validate(self) -> Result<Self> {
        let minimum = maximum_record_bytes(self.dimension)?;
        if self.dimension == 0
            || self.dimension > 65_536
            || self.page_payload_bytes < minimum
            || self.page_payload_bytes > u32::MAX as usize
            || self.metric_spec().is_err()
            || cognivium_index_api::validate_normalization(self.metric_spec()?, self.normalization)
                .is_err()
        {
            return Err(limit("external run specification is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunRecord {
    pub(crate) key: DocumentKey,
    pub(crate) commit: CommitSeq,
    pub(crate) input_ordinal: u64,
    pub(crate) vector: Option<Vec<f32>>,
}

impl RunRecord {
    #[cfg(test)]
    pub(crate) fn vector(
        tenant: &TenantId,
        resource: &ResourceId,
        commit: CommitSeq,
        input_ordinal: u64,
        vector: Vec<f32>,
    ) -> Self {
        Self {
            key: DocumentKey::new(tenant.as_str(), resource.as_str()),
            commit,
            input_ordinal,
            vector: Some(vector),
        }
    }

    #[cfg(test)]
    pub(crate) fn tombstone(
        tenant: &TenantId,
        resource: &ResourceId,
        commit: CommitSeq,
        input_ordinal: u64,
    ) -> Self {
        Self {
            key: DocumentKey::new(tenant.as_str(), resource.as_str()),
            commit,
            input_ordinal,
            vector: None,
        }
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
}

#[derive(Debug)]
pub(crate) struct RunEmitter {
    spec: RunSpec,
    maximum_records: u64,
    maximum_bytes: u64,
    source: Option<Box<dyn RunRecordSource>>,
    summary: Option<RunSummary>,
    data_planner: Option<AuthorityPlanAccumulator>,
    data_plan: Option<AuthorityPlan>,
}

impl RunEmitter {
    #[cfg(test)]
    pub(crate) fn from_records(spec: RunSpec, records: Vec<RunRecord>) -> Result<Self> {
        let maximum_records = u64::try_from(records.len())
            .map_err(|_| limit("external run record count exceeds u64"))?;
        Self::new(
            spec,
            maximum_records,
            Box::new(VecRecordSource(records.into_iter())),
        )
    }

    pub(crate) fn from_records_bounded(
        spec: RunSpec,
        records: Vec<RunRecord>,
        maximum_bytes: u64,
    ) -> Result<Self> {
        let maximum_records = u64::try_from(records.len())
            .map_err(|_| limit("external run record count exceeds u64"))?;
        Self::new_bounded(
            spec,
            maximum_records,
            maximum_bytes,
            Box::new(VecRecordSource(records.into_iter())),
        )
    }

    #[cfg(test)]
    pub(crate) fn new(
        spec: RunSpec,
        maximum_records: u64,
        source: Box<dyn RunRecordSource>,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        Ok(Self {
            spec,
            maximum_records,
            maximum_bytes: maximum_run_bytes(spec, maximum_records)?,
            source: Some(source),
            summary: None,
            data_planner: None,
            data_plan: None,
        })
    }

    pub(crate) fn new_bounded(
        spec: RunSpec,
        maximum_records: u64,
        maximum_bytes: u64,
        source: Box<dyn RunRecordSource>,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        if maximum_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64 {
            return Err(limit("external run byte bound is too small"));
        }
        Ok(Self {
            spec,
            maximum_records,
            maximum_bytes,
            source: Some(source),
            summary: None,
            data_planner: None,
            data_plan: None,
        })
    }

    pub(crate) fn new_bounded_with_data_plan(
        spec: RunSpec,
        maximum_records: u64,
        maximum_bytes: u64,
        source: Box<dyn RunRecordSource>,
        config: &crate::PagedVectorConfig,
    ) -> Result<Self> {
        let mut emitter = Self::new_bounded(spec, maximum_records, maximum_bytes, source)?;
        emitter.data_planner = Some(AuthorityPlanAccumulator::new(config));
        Ok(emitter)
    }

    pub(crate) fn summary(&self) -> Option<&RunSummary> {
        self.summary.as_ref()
    }

    pub(crate) fn data_plan(&self) -> Option<AuthorityPlan> {
        self.data_plan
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
            source.as_mut(),
            self.data_planner.as_mut(),
            output,
        )?);
        if let Some(planner) = self.data_planner.take() {
            self.data_plan = Some(planner.finish()?);
        }
        Ok(())
    }
}

fn write_run(
    spec: RunSpec,
    maximum_records: u64,
    source: &mut dyn RunRecordSource,
    mut data_planner: Option<&mut AuthorityPlanAccumulator>,
    output: &mut dyn Write,
) -> Result<RunSummary> {
    let header = encode_file_header(spec)?;
    write_all(output, &header)?;
    let mut writer = RunWriter {
        spec,
        maximum_records,
        output,
        file_bytes: FILE_HEADER_BYTES as u64,
        records: 0,
        pages: 0,
        payload_bytes: 0,
        first_key_digest: [0; 32],
        last_key_digest: [0; 32],
        previous_key: None,
        page: Vec::with_capacity(spec.page_payload_bytes),
        page_records: 0,
        page_first: None,
        page_last: None,
        page_min_commit: u64::MAX,
        page_max_commit: 0,
    };
    while let Some(record) = source.next_record()? {
        if let Some(planner) = data_planner.as_deref_mut() {
            if record.vector.is_none() {
                return Err(corrupt(
                    "final data planning cannot observe a tombstone record",
                ));
            }
            planner.push(&record.key)?;
        }
        writer.push(record)?;
    }
    writer.finish()
}

struct RunWriter<'a> {
    spec: RunSpec,
    maximum_records: u64,
    output: &'a mut dyn Write,
    file_bytes: u64,
    records: u64,
    pages: u64,
    payload_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    previous_key: Option<DocumentKey>,
    page: Vec<u8>,
    page_records: u32,
    page_first: Option<DocumentKey>,
    page_last: Option<DocumentKey>,
    page_min_commit: u64,
    page_max_commit: u64,
}

impl RunWriter<'_> {
    fn push(&mut self, record: RunRecord) -> Result<()> {
        validate_record(self.spec, &record)?;
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt("external run records are not strictly ordered"));
        }
        let encoded_bytes = encoded_record_bytes(self.spec, &record)?;
        if !self.page.is_empty()
            && self
                .page
                .len()
                .checked_add(encoded_bytes)
                .is_none_or(|bytes| bytes > self.spec.page_payload_bytes)
        {
            self.flush_page()?;
        }
        if encoded_bytes > self.spec.page_payload_bytes {
            return Err(limit("external run record exceeds page payload limit"));
        }
        if self.page.is_empty() {
            self.page_first = Some(record.key.clone());
        }
        encode_record(&mut self.page, self.spec, &record)?;
        self.page_records = self
            .page_records
            .checked_add(1)
            .ok_or_else(|| limit("external run page record count overflow"))?;
        self.page_min_commit = self.page_min_commit.min(record.commit.0);
        self.page_max_commit = self.page_max_commit.max(record.commit.0);
        self.page_last = Some(record.key.clone());
        self.previous_key = Some(record.key);
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("external run record count overflow"))?;
        if self.records > self.maximum_records {
            return Err(limit("external run source exceeds its record bound"));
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
        let header_bytes = page_header_bytes(first, last)?;
        let next_offset = self
            .file_bytes
            .checked_add(header_bytes as u64)
            .and_then(|bytes| bytes.checked_add(self.page.len() as u64))
            .ok_or_else(|| limit("external run page offset overflow"))?;
        let header = encode_page_header(
            self.pages,
            self.page_records,
            &self.page,
            first,
            last,
            self.page_min_commit,
            self.page_max_commit,
            next_offset,
        )?;
        write_all(self.output, &header)?;
        write_all(self.output, &self.page)?;
        let first_digest = key_digest(first);
        let last_digest = key_digest(last);
        if self.pages == 0 {
            self.first_key_digest = first_digest;
        }
        self.last_key_digest = last_digest;
        self.pages = self
            .pages
            .checked_add(1)
            .ok_or_else(|| limit("external run page count overflow"))?;
        self.payload_bytes = self
            .payload_bytes
            .checked_add(self.page.len() as u64)
            .ok_or_else(|| limit("external run payload byte count overflow"))?;
        self.file_bytes = next_offset;
        self.page.clear();
        self.page_records = 0;
        self.page_first = None;
        self.page_last = None;
        self.page_min_commit = u64::MAX;
        self.page_max_commit = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<RunSummary> {
        self.flush_page()?;
        let final_bytes = self
            .file_bytes
            .checked_add(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| limit("external run file byte count overflow"))?;
        let summary = RunSummary {
            records: self.records,
            pages: self.pages,
            payload_bytes: self.payload_bytes,
            file_bytes: final_bytes,
            first_key_digest: self.first_key_digest,
            last_key_digest: self.last_key_digest,
        };
        let footer = encode_footer(&summary)?;
        write_all(self.output, &footer)?;
        Ok(summary)
    }
}

#[derive(Debug)]
pub(crate) struct RunReader {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    footer: RunSummary,
    footer_offset: u64,
    next_page_offset: u64,
    page: Option<PageState>,
    records: u64,
    pages: u64,
    payload_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    previous_key: Option<DocumentKey>,
    exhausted: bool,
}

#[derive(Debug)]
struct PageState {
    payload: Vec<u8>,
    offset: usize,
    expected_records: u32,
    records: u32,
    expected_first: DocumentKey,
    expected_last: DocumentKey,
    first: Option<DocumentKey>,
    last: Option<DocumentKey>,
    expected_min_commit: u64,
    expected_max_commit: u64,
    min_commit: u64,
    max_commit: u64,
}

impl RunReader {
    pub(crate) fn open(source: Arc<dyn ArtifactByteSource>, spec: RunSpec) -> Result<Self> {
        let spec = spec.validate()?;
        let minimum = FILE_HEADER_BYTES
            .checked_add(FILE_FOOTER_BYTES)
            .ok_or_else(|| limit("external run minimum size overflow"))?
            as u64;
        if source.len() < minimum {
            return Err(corrupt("external run is truncated"));
        }
        let header = read_exact(&source, 0, FILE_HEADER_BYTES)?;
        parse_file_header(&header, spec)?;
        let footer_offset = source
            .len()
            .checked_sub(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("external run footer offset is invalid"))?;
        let footer_bytes = read_exact(&source, footer_offset, FILE_FOOTER_BYTES)?;
        let footer = parse_footer(&footer_bytes, source.len())?;
        if (footer.records == 0) != (footer.pages == 0 && footer.payload_bytes == 0)
            || (footer.records == 0
                && (footer.first_key_digest != [0; 32] || footer.last_key_digest != [0; 32]))
            || (footer.records != 0
                && (footer.pages == 0
                    || footer.first_key_digest == [0; 32]
                    || footer.last_key_digest == [0; 32]))
        {
            return Err(corrupt("external run footer shape is invalid"));
        }
        Ok(Self {
            source,
            spec,
            footer,
            footer_offset,
            next_page_offset: FILE_HEADER_BYTES as u64,
            page: None,
            records: 0,
            pages: 0,
            payload_bytes: 0,
            first_key_digest: [0; 32],
            last_key_digest: [0; 32],
            previous_key: None,
            exhausted: false,
        })
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<RunRecord>> {
        if self.exhausted {
            return Ok(None);
        }
        loop {
            if self.page.is_some() {
                let has_record = {
                    let page = self.page.as_ref().expect("page exists");
                    page.offset < page.payload.len()
                };
                if has_record {
                    return self.decode_next_record().map(Some);
                }
                self.finish_page()?;
                continue;
            }
            if self.next_page_offset == self.footer_offset {
                self.finish_file()?;
                self.exhausted = true;
                return Ok(None);
            }
            self.load_page()?;
        }
    }

    fn load_page(&mut self) -> Result<()> {
        if self.next_page_offset >= self.footer_offset {
            return Err(corrupt("external run page offset crosses footer"));
        }
        let prefix = read_exact(&self.source, self.next_page_offset, PAGE_PREFIX_BYTES)?;
        let shape = parse_page_prefix(
            &prefix,
            self.pages,
            self.next_page_offset,
            self.footer_offset,
        )?;
        if shape.payload_bytes > self.spec.page_payload_bytes {
            return Err(corrupt(
                "external run page exceeds configured payload limit",
            ));
        }
        let header_tail_bytes = shape
            .header_bytes
            .checked_sub(PAGE_PREFIX_BYTES)
            .ok_or_else(|| corrupt("external run page header is shorter than its prefix"))?;
        let extent_bytes = header_tail_bytes
            .checked_add(shape.payload_bytes)
            .ok_or_else(|| corrupt("external run page extent length overflow"))?;
        let extent_offset = self
            .next_page_offset
            .checked_add(PAGE_PREFIX_BYTES as u64)
            .ok_or_else(|| corrupt("external run page extent offset overflow"))?;
        let mut extent = read_exact(&self.source, extent_offset, extent_bytes)?;
        let payload = extent.split_off(header_tail_bytes);
        let mut header = prefix;
        header.extend_from_slice(&extent);
        if crc_with_zero(&header, PAGE_HEADER_CRC_OFFSET)? != shape.header_crc {
            return Err(corrupt("external run page header checksum is invalid"));
        }
        let fences = parse_page_fences(&header, &shape)?;
        if key_digest(&fences.0) != shape.first_digest
            || key_digest(&fences.1) != shape.last_digest
            || fences.0 > fences.1
        {
            return Err(corrupt("external run page key fence is invalid"));
        }
        if checksum::hash(&payload) != shape.payload_crc {
            return Err(corrupt("external run page payload checksum is invalid"));
        }
        self.next_page_offset = shape.next_offset;
        self.pages = self
            .pages
            .checked_add(1)
            .ok_or_else(|| corrupt("external run page count overflow"))?;
        self.payload_bytes = self
            .payload_bytes
            .checked_add(shape.payload_bytes as u64)
            .ok_or_else(|| corrupt("external run payload byte count overflow"))?;
        self.page = Some(PageState {
            payload,
            offset: 0,
            expected_records: shape.record_count,
            records: 0,
            expected_first: fences.0,
            expected_last: fences.1,
            first: None,
            last: None,
            expected_min_commit: shape.min_commit,
            expected_max_commit: shape.max_commit,
            min_commit: u64::MAX,
            max_commit: 0,
        });
        Ok(())
    }

    fn decode_next_record(&mut self) -> Result<RunRecord> {
        let page = self.page.as_mut().expect("page exists");
        if page.records >= page.expected_records {
            return Err(corrupt("external run page contains trailing records"));
        }
        let record = decode_record(&page.payload, &mut page.offset, self.spec)?;
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt("external run record order is invalid"));
        }
        page.first.get_or_insert_with(|| record.key.clone());
        page.last = Some(record.key.clone());
        page.min_commit = page.min_commit.min(record.commit.0);
        page.max_commit = page.max_commit.max(record.commit.0);
        page.records += 1;
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| corrupt("external run record count overflow"))?;
        let digest = key_digest(&record.key);
        if self.records == 1 {
            self.first_key_digest = digest;
        }
        self.last_key_digest = digest;
        self.previous_key = Some(record.key.clone());
        Ok(record)
    }

    fn finish_page(&mut self) -> Result<()> {
        let page = self.page.take().expect("page exists");
        if page.offset != page.payload.len()
            || page.records != page.expected_records
            || page.first.as_ref() != Some(&page.expected_first)
            || page.last.as_ref() != Some(&page.expected_last)
            || page.min_commit != page.expected_min_commit
            || page.max_commit != page.expected_max_commit
        {
            return Err(corrupt("external run page summary is inconsistent"));
        }
        Ok(())
    }

    fn finish_file(&self) -> Result<()> {
        if self.records != self.footer.records
            || self.pages != self.footer.pages
            || self.payload_bytes != self.footer.payload_bytes
            || self.first_key_digest != self.footer.first_key_digest
            || self.last_key_digest != self.footer.last_key_digest
        {
            return Err(corrupt("external run footer summary is inconsistent"));
        }
        Ok(())
    }
}

impl RunRecordSource for RunReader {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        Self::next_record(self)
    }
}

#[derive(Debug)]
struct PageShape {
    header_bytes: usize,
    payload_bytes: usize,
    record_count: u32,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    first_tenant_len: usize,
    first_resource_len: usize,
    last_tenant_len: usize,
    last_resource_len: usize,
    payload_crc: u32,
    header_crc: u32,
    next_offset: u64,
    min_commit: u64,
    max_commit: u64,
}

fn encode_file_header(spec: RunSpec) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_HEADER_BYTES);
    bytes.extend_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_HEADER_BYTES as u32);
    put_u32(&mut bytes, encode_metric(spec.metric));
    put_u32(&mut bytes, spec.dimension);
    put_u32(
        &mut bytes,
        u32::try_from(spec.page_payload_bytes)
            .map_err(|_| limit("external run page bytes exceed u32"))?,
    );
    put_u32(&mut bytes, MAX_STRING_BYTES as u32);
    put_u64(&mut bytes, spec.snapshot.0);
    bytes.extend_from_slice(&spec.config_digest);
    put_u32(&mut bytes, 0);
    put_u64(&mut bytes, spec.curvature_bits);
    bytes.push(encode_normalization(spec.normalization));
    bytes.resize(FILE_HEADER_BYTES, 0);
    let crc = crc_with_zero(&bytes, FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_file_header(bytes: &[u8], spec: RunSpec) -> Result<()> {
    if bytes.len() != FILE_HEADER_BYTES
        || &bytes[..8] != FILE_MAGIC
        || get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u32(bytes, 12)? != FILE_HEADER_BYTES as u32
        || get_u32(bytes, 16)? != encode_metric(spec.metric)
        || get_u32(bytes, 20)? != spec.dimension
        || get_u32(bytes, 24)? as usize != spec.page_payload_bytes
        || get_u32(bytes, 28)? != MAX_STRING_BYTES as u32
        || get_u64(bytes, 32)? != spec.snapshot.0
        || bytes[40..72] != spec.config_digest
        || get_u64(bytes, 76)? != spec.curvature_bits
        || bytes[84] != encode_normalization(spec.normalization)
        || bytes[85..].iter().any(|byte| *byte != 0)
        || crc_with_zero(bytes, FILE_HEADER_CRC_OFFSET)? != get_u32(bytes, 72)?
    {
        return Err(corrupt("external run file header is invalid"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn encode_page_header(
    ordinal: u64,
    record_count: u32,
    payload: &[u8],
    first: &DocumentKey,
    last: &DocumentKey,
    min_commit: u64,
    max_commit: u64,
    next_offset: u64,
) -> Result<Vec<u8>> {
    let header_bytes = page_header_bytes(first, last)?;
    let mut bytes = Vec::with_capacity(header_bytes);
    bytes.extend_from_slice(PAGE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, header_bytes as u32);
    put_u32(&mut bytes, record_count);
    put_u32(
        &mut bytes,
        u32::try_from(payload.len()).map_err(|_| limit("external run payload exceeds u32"))?,
    );
    bytes.extend_from_slice(&key_digest(first));
    bytes.extend_from_slice(&key_digest(last));
    for length in [
        first.tenant.len(),
        first.id.len(),
        last.tenant.len(),
        last.id.len(),
    ] {
        put_u16(
            &mut bytes,
            u16::try_from(length).map_err(|_| limit("external run key exceeds u16"))?,
        );
    }
    put_u32(&mut bytes, checksum::hash(payload));
    put_u32(&mut bytes, 0);
    put_u64(&mut bytes, ordinal);
    put_u64(&mut bytes, next_offset);
    put_u64(&mut bytes, min_commit);
    put_u64(&mut bytes, max_commit);
    bytes.resize(PAGE_PREFIX_BYTES, 0);
    bytes.extend_from_slice(first.tenant.as_bytes());
    bytes.extend_from_slice(first.id.as_bytes());
    bytes.extend_from_slice(last.tenant.as_bytes());
    bytes.extend_from_slice(last.id.as_bytes());
    let crc = crc_with_zero(&bytes, PAGE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, PAGE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_page_prefix(
    bytes: &[u8],
    ordinal: u64,
    offset: u64,
    footer_offset: u64,
) -> Result<PageShape> {
    if bytes.len() != PAGE_PREFIX_BYTES
        || &bytes[..8] != PAGE_MAGIC
        || get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u64(bytes, 104)? != ordinal
        || bytes[136..PAGE_PREFIX_BYTES].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("external run page prefix is invalid"));
    }
    let shape = PageShape {
        header_bytes: get_u32(bytes, 12)? as usize,
        record_count: get_u32(bytes, 16)?,
        payload_bytes: get_u32(bytes, 20)? as usize,
        first_digest: array32(bytes, 24)?,
        last_digest: array32(bytes, 56)?,
        first_tenant_len: get_u16(bytes, 88)? as usize,
        first_resource_len: get_u16(bytes, 90)? as usize,
        last_tenant_len: get_u16(bytes, 92)? as usize,
        last_resource_len: get_u16(bytes, 94)? as usize,
        payload_crc: get_u32(bytes, 96)?,
        header_crc: get_u32(bytes, 100)?,
        next_offset: get_u64(bytes, 112)?,
        min_commit: get_u64(bytes, 120)?,
        max_commit: get_u64(bytes, 128)?,
    };
    let fence_bytes = shape
        .first_tenant_len
        .checked_add(shape.first_resource_len)
        .and_then(|value| value.checked_add(shape.last_tenant_len))
        .and_then(|value| value.checked_add(shape.last_resource_len))
        .ok_or_else(|| corrupt("external run fence length overflow"))?;
    let expected_header = PAGE_PREFIX_BYTES
        .checked_add(fence_bytes)
        .ok_or_else(|| corrupt("external run header length overflow"))?;
    let expected_next = offset
        .checked_add(shape.header_bytes as u64)
        .and_then(|value| value.checked_add(shape.payload_bytes as u64))
        .ok_or_else(|| corrupt("external run next offset overflow"))?;
    if shape.header_bytes != expected_header
        || shape.record_count == 0
        || shape.payload_bytes == 0
        || shape.first_tenant_len == 0
        || shape.first_resource_len == 0
        || shape.last_tenant_len == 0
        || shape.last_resource_len == 0
        || shape.first_tenant_len > MAX_STRING_BYTES
        || shape.first_resource_len > MAX_STRING_BYTES
        || shape.last_tenant_len > MAX_STRING_BYTES
        || shape.last_resource_len > MAX_STRING_BYTES
        || shape.min_commit > shape.max_commit
        || shape.next_offset != expected_next
        || expected_next > footer_offset
    {
        return Err(corrupt("external run page shape is invalid"));
    }
    Ok(shape)
}

fn parse_page_fences(bytes: &[u8], shape: &PageShape) -> Result<(DocumentKey, DocumentKey)> {
    let mut offset = PAGE_PREFIX_BYTES;
    let first_tenant = take_string(bytes, &mut offset, shape.first_tenant_len)?;
    let first_resource = take_string(bytes, &mut offset, shape.first_resource_len)?;
    let last_tenant = take_string(bytes, &mut offset, shape.last_tenant_len)?;
    let last_resource = take_string(bytes, &mut offset, shape.last_resource_len)?;
    if offset != bytes.len() {
        return Err(corrupt("external run page fence has trailing bytes"));
    }
    let first = parsed_key(first_tenant, first_resource)?;
    let last = parsed_key(last_tenant, last_resource)?;
    Ok((first, last))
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
    put_u32(&mut bytes, 0);
    bytes.resize(FILE_FOOTER_BYTES, 0);
    let crc = crc_with_zero(&bytes, FOOTER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, FOOTER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_footer(bytes: &[u8], file_bytes: u64) -> Result<RunSummary> {
    if bytes.len() != FILE_FOOTER_BYTES
        || &bytes[..8] != FOOTER_MAGIC
        || get_u16(bytes, 8)? != MAJOR
        || get_u16(bytes, 10)? != MINOR
        || get_u32(bytes, 12)? != FILE_FOOTER_BYTES as u32
        || get_u64(bytes, 40)? != file_bytes
        || bytes[116..].iter().any(|byte| *byte != 0)
        || crc_with_zero(bytes, FOOTER_CRC_OFFSET)? != get_u32(bytes, FOOTER_CRC_OFFSET)?
    {
        return Err(corrupt("external run footer is invalid"));
    }
    Ok(RunSummary {
        records: get_u64(bytes, 16)?,
        pages: get_u64(bytes, 24)?,
        payload_bytes: get_u64(bytes, 32)?,
        file_bytes,
        first_key_digest: array32(bytes, 48)?,
        last_key_digest: array32(bytes, 80)?,
    })
}

fn encode_record(output: &mut Vec<u8>, spec: RunSpec, record: &RunRecord) -> Result<()> {
    let bytes = encoded_record_bytes(spec, record)?;
    put_u32(
        output,
        u32::try_from(bytes).map_err(|_| limit("external run record exceeds u32"))?,
    );
    put_u16(
        output,
        if record.vector.is_some() {
            VECTOR_FLAG
        } else {
            TOMBSTONE_FLAG
        },
    );
    put_u16(output, 0);
    put_u16(output, record.key.tenant.len() as u16);
    put_u16(output, record.key.id.len() as u16);
    put_u64(output, record.commit.0);
    put_u64(output, record.input_ordinal);
    output.extend_from_slice(record.key.tenant.as_bytes());
    output.extend_from_slice(record.key.id.as_bytes());
    if let Some(vector) = &record.vector {
        for value in vector {
            put_u32(output, value.to_bits());
        }
    }
    Ok(())
}

fn decode_record(bytes: &[u8], offset: &mut usize, spec: RunSpec) -> Result<RunRecord> {
    let start = *offset;
    let record_bytes = get_u32(bytes, start)? as usize;
    let end = start
        .checked_add(record_bytes)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("external run record length is invalid"))?;
    if record_bytes < RECORD_PREFIX_BYTES {
        return Err(corrupt("external run record is truncated"));
    }
    let flags = get_u16(bytes, start + 4)?;
    let reserved = get_u16(bytes, start + 6)?;
    let tenant_len = get_u16(bytes, start + 8)? as usize;
    let resource_len = get_u16(bytes, start + 10)? as usize;
    let commit = CommitSeq(get_u64(bytes, start + 12)?);
    let input_ordinal = get_u64(bytes, start + 20)?;
    if reserved != 0
        || !matches!(flags, VECTOR_FLAG | TOMBSTONE_FLAG)
        || tenant_len == 0
        || resource_len == 0
        || tenant_len > MAX_STRING_BYTES
        || resource_len > MAX_STRING_BYTES
        || commit > spec.snapshot
    {
        return Err(corrupt("external run record header is invalid"));
    }
    let mut cursor = start + RECORD_PREFIX_BYTES;
    let tenant = take_string(
        bytes.get(..end).unwrap_or_default(),
        &mut cursor,
        tenant_len,
    )?;
    let resource = take_string(
        bytes.get(..end).unwrap_or_default(),
        &mut cursor,
        resource_len,
    )?;
    let key = parsed_key(tenant, resource)?;
    let vector = if flags == VECTOR_FLAG {
        let vector_bytes = usize::try_from(spec.dimension)
            .ok()
            .and_then(|value| value.checked_mul(4))
            .ok_or_else(|| corrupt("external run vector byte count overflow"))?;
        if cursor.checked_add(vector_bytes) != Some(end) {
            return Err(corrupt("external run vector length is invalid"));
        }
        let mut vector = Vec::with_capacity(spec.dimension as usize);
        while cursor < end {
            let value = f32::from_bits(get_u32(bytes, cursor)?);
            if !value.is_finite() {
                return Err(corrupt("external run vector contains a non-finite value"));
            }
            vector.push(value);
            cursor += 4;
        }
        validate_vector(spec, &vector)?;
        Some(vector)
    } else {
        if cursor != end {
            return Err(corrupt("external run tombstone has trailing bytes"));
        }
        None
    };
    *offset = end;
    Ok(RunRecord {
        key,
        commit,
        input_ordinal,
        vector,
    })
}

fn validate_record(spec: RunSpec, record: &RunRecord) -> Result<()> {
    validate_key(&record.key)?;
    if record.commit > spec.snapshot {
        return Err(corrupt("external run record exceeds source snapshot"));
    }
    if let Some(vector) = &record.vector {
        validate_vector(spec, vector)?;
    }
    Ok(())
}

fn validate_key(key: &DocumentKey) -> Result<()> {
    if key.tenant.is_empty()
        || key.id.is_empty()
        || key.tenant.len() > MAX_STRING_BYTES
        || key.id.len() > MAX_STRING_BYTES
        || key.tenant_digest != *blake3::hash(key.tenant.as_bytes()).as_bytes()
        || TenantId::parse(key.tenant.clone()).is_err()
        || ResourceId::parse(key.id.clone()).is_err()
    {
        return Err(corrupt("external run key is invalid"));
    }
    Ok(())
}

fn parsed_key(tenant: String, resource: String) -> Result<DocumentKey> {
    let key = DocumentKey::new(tenant, resource);
    validate_key(&key)?;
    Ok(key)
}

fn validate_vector(spec: RunSpec, vector: &[f32]) -> Result<()> {
    if vector.len() != spec.dimension as usize || vector.iter().any(|value| !value.is_finite()) {
        return Err(corrupt("external run vector is invalid"));
    }
    cognivium_index_api::validate_persisted_vector(spec.metric_spec()?, spec.normalization, vector)
        .map_err(|error| corrupt(error.message))
}

fn encoded_record_bytes(spec: RunSpec, record: &RunRecord) -> Result<usize> {
    let vector = if record.vector.is_some() {
        (spec.dimension as usize)
            .checked_mul(4)
            .ok_or_else(|| limit("external run vector byte count overflow"))?
    } else {
        0
    };
    RECORD_PREFIX_BYTES
        .checked_add(record.key.tenant.len())
        .and_then(|value| value.checked_add(record.key.id.len()))
        .and_then(|value| value.checked_add(vector))
        .ok_or_else(|| limit("external run record byte count overflow"))
}

pub(crate) fn maximum_record_bytes(dimension: u32) -> Result<usize> {
    RECORD_PREFIX_BYTES
        .checked_add(MAX_STRING_BYTES * 2)
        .and_then(|value| value.checked_add(dimension as usize * 4))
        .ok_or_else(|| limit("external run maximum record bytes overflow"))
}

pub(crate) fn maximum_run_bytes(spec: RunSpec, records: u64) -> Result<u64> {
    let record = maximum_record_bytes(spec.dimension)? as u64;
    let page_header = (PAGE_PREFIX_BYTES + MAX_STRING_BYTES * 4) as u64;
    records
        .checked_mul(
            record
                .checked_add(page_header)
                .ok_or_else(|| limit("external run per-record maximum byte count overflow"))?,
        )
        .and_then(|bytes| bytes.checked_add(FILE_HEADER_BYTES as u64))
        .and_then(|bytes| bytes.checked_add(FILE_FOOTER_BYTES as u64))
        .ok_or_else(|| limit("external run maximum file bytes overflow"))
}

pub(crate) fn maximum_profiled_run_bytes(
    records: u64,
    payload_bytes: u64,
    maximum_tenant_bytes: u32,
    maximum_resource_id_bytes: u32,
) -> Result<u64> {
    if records == 0 {
        if payload_bytes != 0 || maximum_tenant_bytes != 0 || maximum_resource_id_bytes != 0 {
            return Err(limit("empty profiled run shape contains record bytes"));
        }
        return Ok((FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64);
    }
    if payload_bytes < records || maximum_tenant_bytes == 0 || maximum_resource_id_bytes == 0 {
        return Err(limit("profiled run shape is invalid"));
    }
    let maximum_key_bytes = u64::from(maximum_tenant_bytes)
        .checked_add(u64::from(maximum_resource_id_bytes))
        .ok_or_else(|| limit("profiled run maximum key bytes overflow"))?;
    let maximum_page_header = (PAGE_PREFIX_BYTES as u64)
        .checked_add(
            maximum_key_bytes
                .checked_mul(2)
                .ok_or_else(|| limit("profiled run page fence bytes overflow"))?,
        )
        .ok_or_else(|| limit("profiled run page header bytes overflow"))?;
    payload_bytes
        .checked_add(
            records
                .checked_mul(maximum_page_header)
                .ok_or_else(|| limit("profiled run page bytes overflow"))?,
        )
        .and_then(|bytes| bytes.checked_add((FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64))
        .ok_or_else(|| limit("profiled run maximum file bytes overflow"))
}

fn page_header_bytes(first: &DocumentKey, last: &DocumentKey) -> Result<usize> {
    PAGE_PREFIX_BYTES
        .checked_add(first.tenant.len())
        .and_then(|value| value.checked_add(first.id.len()))
        .and_then(|value| value.checked_add(last.tenant.len()))
        .and_then(|value| value.checked_add(last.id.len()))
        .ok_or_else(|| limit("external run page header byte count overflow"))
}

fn key_digest(key: &DocumentKey) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.paged-vector.run-key.v1\0");
    hasher.update(&key.tenant_digest);
    hasher.update(&(key.tenant.len() as u64).to_le_bytes());
    hasher.update(key.tenant.as_bytes());
    hasher.update(&(key.id.len() as u64).to_le_bytes());
    hasher.update(key.id.as_bytes());
    *hasher.finalize().as_bytes()
}

fn encode_metric(metric: VectorMetric) -> u32 {
    match metric {
        VectorMetric::Cosine => 1,
        VectorMetric::L2 => 2,
        VectorMetric::Poincare => 3,
        VectorMetric::Lorentz => 4,
        VectorMetric::L2Squared => 5,
        VectorMetric::InnerProduct => 6,
    }
}

fn encode_normalization(value: VectorNormalization) -> u8 {
    match value {
        VectorNormalization::None => 0,
        VectorNormalization::OnWrite => 1,
        VectorNormalization::QueryTime => 2,
        VectorNormalization::OnWriteAndQuery => 3,
    }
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
        .map_err(|error| StableError::new("PAGED_VECTOR_RUN_IO", error.to_string()))?;
    debug_assert_eq!(end, offset + output.len() as u64);
    Ok(output)
}

fn take_string(bytes: &[u8], offset: &mut usize, length: usize) -> Result<String> {
    let end = offset
        .checked_add(length)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("external run string range is invalid"))?;
    let value = std::str::from_utf8(&bytes[*offset..end])
        .map_err(|_| corrupt("external run string is not UTF-8"))?
        .to_owned();
    *offset = end;
    Ok(value)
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
        .get(offset..offset + 32)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("external run digest field is truncated"))
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset + 2)
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("external run u16 field is truncated"))
}

fn get_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("external run u32 field is truncated"))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("external run u64 field is truncated"))
}

fn put_u16(bytes: &mut Vec<u8>, value: u16) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn overwrite_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<()> {
    let target = bytes
        .get_mut(offset..offset + 4)
        .ok_or_else(|| corrupt("external run CRC field is truncated"))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("PAGED_VECTOR_RUN_IO", error.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_RUN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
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
        calls: AtomicU64,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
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

    fn spec() -> RunSpec {
        let dimension = 4;
        RunSpec {
            dimension,
            metric: VectorMetric::Cosine,
            curvature_bits: 1.0_f64.to_bits(),
            normalization: VectorNormalization::None,
            page_payload_bytes: maximum_record_bytes(dimension).unwrap(),
            snapshot: CommitSeq(9),
            config_digest: *blake3::hash(b"config").as_bytes(),
        }
    }

    fn record(tenant: &str, resource: &str, commit: u64, ordinal: u64) -> RunRecord {
        RunRecord::vector(
            &TenantId::parse(tenant).unwrap(),
            &ResourceId::parse(resource).unwrap(),
            CommitSeq(commit),
            ordinal,
            vec![1.0, 2.0, 3.0, 4.0],
        )
    }

    fn encode(records: Vec<RunRecord>) -> (Vec<u8>, RunSummary) {
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        (bytes, emitter.summary().unwrap().clone())
    }

    fn decode(bytes: Vec<u8>) -> Result<Vec<RunRecord>> {
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(bytes));
        let mut reader = RunReader::open(source, spec())?;
        let mut records = Vec::new();
        while let Some(record) = reader.next_record()? {
            records.push(record);
        }
        Ok(records)
    }

    #[test]
    fn empty_vector_and_tombstone_runs_round_trip_canonically() {
        let (empty, summary) = encode(Vec::new());
        assert_eq!(summary.records, 0);
        assert_eq!(summary.pages, 0);
        assert_eq!(empty.len(), FILE_HEADER_BYTES + FILE_FOOTER_BYTES);
        assert!(decode(empty).unwrap().is_empty());

        let tenant = TenantId::parse("tenant").unwrap();
        let resource = ResourceId::parse("deleted").unwrap();
        let records = vec![
            RunRecord::tombstone(&tenant, &resource, CommitSeq(8), 0),
            record("tenant", "vector", 9, 1),
        ];
        let (first, summary) = encode(records.clone());
        let (second, _) = encode(records.clone());
        assert_eq!(first, second);
        assert_eq!(summary.records, 2);
        assert_eq!(decode(first).unwrap(), records);
    }

    #[test]
    fn multiple_pages_and_maximum_ids_preserve_exact_fences() {
        let maximum = "a".repeat(MAX_STRING_BYTES);
        let records = vec![
            record("a", "a", 7, 0),
            record("a", "b", 8, 1),
            record(&maximum, &maximum, 9, 2),
        ];
        let (bytes, summary) = encode(records.clone());
        assert!(summary.pages >= 2);
        assert_eq!(decode(bytes).unwrap(), records);
    }

    #[test]
    fn wrong_order_shape_and_vectors_fail_before_valid_output() {
        let reversed = vec![record("tenant", "b", 8, 0), record("tenant", "a", 9, 1)];
        let mut emitter = RunEmitter::from_records(spec(), reversed).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_VECTOR_RUN_CORRUPT"
        );

        let mut future = record("tenant", "future", 10, 0);
        let mut emitter = RunEmitter::from_records(spec(), vec![future.clone()]).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_VECTOR_RUN_CORRUPT"
        );
        future.commit = CommitSeq(9);
        future.vector = Some(vec![0.0; 4]);
        let mut emitter = RunEmitter::from_records(spec(), vec![future]).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_VECTOR_RUN_CORRUPT"
        );
    }

    #[test]
    fn every_integrity_layer_rejects_corruption() {
        let (canonical, _) = encode(vec![record("tenant", "resource", 9, 0)]);
        for offset in [
            0,
            FILE_HEADER_CRC_OFFSET,
            FILE_HEADER_BYTES,
            canonical.len() - 1,
        ] {
            let mut damaged = canonical.clone();
            damaged[offset] ^= 1;
            assert_eq!(
                decode(damaged).unwrap_err().code,
                "PAGED_VECTOR_RUN_CORRUPT"
            );
        }

        let page_header_bytes = get_u32(&canonical, FILE_HEADER_BYTES + 12).unwrap() as usize;
        let payload = FILE_HEADER_BYTES + page_header_bytes;
        let mut damaged = canonical.clone();
        damaged[payload] ^= 1;
        assert_eq!(
            decode(damaged).unwrap_err().code,
            "PAGED_VECTOR_RUN_CORRUPT"
        );

        for length in [0, canonical.len() - 1] {
            assert!(decode(canonical[..length].to_vec()).is_err());
        }
    }

    #[test]
    fn reader_rejects_wrong_snapshot_config_metric_and_page_contract() {
        let (bytes, _) = encode(vec![record("tenant", "resource", 9, 0)]);
        let source = || Arc::new(BytesSource(bytes.clone())) as Arc<dyn ArtifactByteSource>;
        for wrong in [
            RunSpec {
                snapshot: CommitSeq(8),
                ..spec()
            },
            RunSpec {
                config_digest: [7; 32],
                ..spec()
            },
            RunSpec {
                metric: VectorMetric::L2,
                ..spec()
            },
            RunSpec {
                page_payload_bytes: spec().page_payload_bytes + 1,
                ..spec()
            },
        ] {
            assert_eq!(
                RunReader::open(source(), wrong).unwrap_err().code,
                "PAGED_VECTOR_RUN_CORRUPT"
            );
        }
    }

    #[test]
    fn emitter_record_bound_and_single_use_are_enforced() {
        let records = vec![record("tenant", "a", 8, 0), record("tenant", "b", 9, 1)];
        let mut emitter =
            RunEmitter::new(spec(), 1, Box::new(VecRecordSource(records.into_iter()))).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_VECTOR_LIMIT"
        );

        let mut emitter = RunEmitter::from_records(spec(), Vec::new()).unwrap();
        emitter.emit(&mut Vec::new()).unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "PAGED_VECTOR_RUN_CORRUPT"
        );
    }

    #[test]
    fn reader_uses_two_positioned_calls_per_page_after_header_and_footer() {
        let records = vec![
            record("tenant", "a", 7, 0),
            record("tenant", "b", 8, 1),
            record("tenant", "c", 9, 2),
        ];
        let (bytes, summary) = encode(records);
        let source = Arc::new(CountingSource {
            bytes,
            calls: AtomicU64::new(0),
        });
        let mut reader = RunReader::open(source.clone(), spec()).unwrap();
        while reader.next_record().unwrap().is_some() {}
        assert_eq!(source.calls.load(Ordering::Relaxed), 2 + summary.pages * 2);
    }

    #[test]
    fn fixed_digest_is_architecture_stable() {
        let (bytes, _) = encode(vec![
            record("tenant-a", "resource-a", 7, 0),
            record("tenant-b", "resource-b", 9, u64::MAX),
        ]);
        assert_eq!(
            Digest::blake3(&bytes).value,
            "4a30c4d823f0a2fc80e2fa51e7e9281fa94d258f29613a42f2d04d12be67546e"
        );
    }
}
