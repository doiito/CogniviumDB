use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, checksum};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecKey, PageCodecRuntime};
use serde::{Deserialize, Serialize};

use crate::RetentionRecordSource;

use super::bytes::{Reader, overwrite_u32, put_u16, put_u32, put_u64};
use super::page::record_wire_bytes;
use super::{PageLimits, RetentionRecord, RetentionTable, corrupt, encode_page, limit};

const MAGIC: &[u8; 8] = b"CGRDAT01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 112;
const RESERVED_BYTES: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataConfig {
    pub table: RetentionTable,
    pub generation: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub target_decoded_page_bytes: usize,
    pub codec: PageCodecKey,
    pub page_limits: PageLimits,
    pub maximum_pages: u64,
    pub maximum_records: u64,
    pub maximum_file_bytes: u64,
}

impl DataConfig {
    pub(crate) fn file_bound_for_pages(self, pages: u64) -> u64 {
        (HEADER_BYTES as u64)
            .saturating_add(pages.saturating_mul(self.page_limits.maximum_wire_bytes()))
            .min(self.maximum_file_bytes)
    }

    pub fn validate(self) -> Result<()> {
        self.page_limits.validate()?;
        if self.generation == 0
            || self.base_seq > self.delta_seq
            || self.target_decoded_page_bytes == 0
            || self.target_decoded_page_bytes > self.page_limits.maximum_decoded_bytes
            || self.codec.id == 0
            || self.codec.version == 0
            || self.maximum_pages == 0
            || self.maximum_records == 0
            || self.maximum_file_bytes < HEADER_BYTES as u64
        {
            return Err(limit("retention data configuration is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataPlan {
    pub page_count: u64,
    pub record_count: u64,
    pub file_bytes: u64,
    pub payload_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataPageLocator {
    pub first_key: Vec<u8>,
    pub last_key: Vec<u8>,
    pub offset: u64,
    pub bytes: u32,
    pub ordinal: u64,
    pub record_count: u32,
    pub page_crc: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataHeader {
    pub table: RetentionTable,
    pub generation: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub page_count: u64,
    pub record_count: u64,
    pub target_decoded_page_bytes: u32,
    pub codec: PageCodecKey,
    pub data_start: u64,
    pub file_bytes: u64,
    pub payload_digest: [u8; 32],
}

pub fn plan_data(
    source: &dyn RetentionRecordSource,
    config: DataConfig,
    codecs: &PageCodecRuntime,
    locator: impl FnMut(DataPageLocator) -> Result<()>,
) -> Result<DataPlan> {
    stream_data(source, config, codecs, None, locator)
}

#[derive(Debug)]
pub struct DataStreamEmitter {
    source: Arc<dyn RetentionRecordSource>,
    config: DataConfig,
    codecs: PageCodecRuntime,
    plan: DataPlan,
    emitted: bool,
}

impl DataStreamEmitter {
    pub fn new(
        source: Arc<dyn RetentionRecordSource>,
        config: DataConfig,
        codecs: PageCodecRuntime,
        plan: DataPlan,
    ) -> Result<Self> {
        config.validate()?;
        validate_plan(&plan, config)?;
        Ok(Self {
            source,
            config,
            codecs,
            plan,
            emitted: false,
        })
    }
}

impl ArtifactFileEmitter for DataStreamEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("retention data emitter cannot be consumed twice"));
        }
        let header = encode_header(self.config, &self.plan)?;
        write_all(output, &header)?;
        let actual = stream_data(
            self.source.as_ref(),
            self.config,
            &self.codecs,
            Some(output),
            |_| Ok(()),
        )?;
        if actual != self.plan {
            return Err(corrupt(
                "retention data source changed after its layout pass",
            ));
        }
        self.emitted = true;
        Ok(())
    }
}

pub fn inspect_data_header(bytes: &[u8]) -> Result<DataHeader> {
    if bytes.len() != HEADER_BYTES {
        return Err(corrupt("retention data header width is invalid"));
    }
    let mut canonical = bytes.to_vec();
    let stored_crc = u32::from_be_bytes(
        bytes[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4]
            .try_into()
            .map_err(|_| corrupt("retention data header CRC width is invalid"))?,
    );
    overwrite_u32(&mut canonical, HEADER_CRC_OFFSET, 0)?;
    if checksum::hash(&canonical) != stored_crc {
        return Err(corrupt("retention data header CRC mismatch"));
    }
    let mut reader = Reader::new(bytes);
    if reader.take(8)? != MAGIC || reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(corrupt("retention data header identity is invalid"));
    }
    let table = RetentionTable::decode(reader.u8()?)?;
    if reader.take(3)? != [0; 3] {
        return Err(corrupt("retention data header flags are non-zero"));
    }
    let generation = reader.u64()?;
    let base_seq = reader.u64()?;
    let delta_seq = reader.u64()?;
    let page_count = reader.u64()?;
    let record_count = reader.u64()?;
    let target_decoded_page_bytes = reader.u32()?;
    let codec = PageCodecKey::new(reader.u16()?, reader.u16()?);
    let data_start = reader.u64()?;
    let file_bytes = reader.u64()?;
    let payload_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("retention data digest width is invalid"))?;
    if reader.u32()? != stored_crc || reader.take(RESERVED_BYTES)? != [0; RESERVED_BYTES] {
        return Err(corrupt("retention data header trailer is invalid"));
    }
    reader.finish()?;
    if generation == 0
        || base_seq > delta_seq
        || (page_count == 0) != (record_count == 0)
        || target_decoded_page_bytes == 0
        || codec.id == 0
        || codec.version == 0
        || data_start != HEADER_BYTES as u64
        || file_bytes < data_start
    {
        return Err(corrupt("retention data header contract is invalid"));
    }
    Ok(DataHeader {
        table,
        generation,
        base_seq,
        delta_seq,
        page_count,
        record_count,
        target_decoded_page_bytes,
        codec,
        data_start,
        file_bytes,
        payload_digest,
    })
}

fn stream_data(
    source: &dyn RetentionRecordSource,
    config: DataConfig,
    codecs: &PageCodecRuntime,
    mut output: Option<&mut dyn Write>,
    mut locator: impl FnMut(DataPageLocator) -> Result<()>,
) -> Result<DataPlan> {
    config.validate()?;
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());
    encoders.prepare(config.codec, config.page_limits.maximum_decoded_bytes)?;
    let mut cursor = source.open()?;
    let mut state = StreamState::new();
    let mut page = Vec::new();
    let mut page_bytes = 0_usize;
    while let Some(record) = cursor.next_record()? {
        if record.table() != config.table {
            return Err(corrupt("retention data source mixes table kinds"));
        }
        let key = record.encode_key()?;
        if state
            .previous_key
            .as_ref()
            .is_some_and(|value| key <= *value)
        {
            return Err(corrupt(
                "retention data source keys are duplicated or out of order",
            ));
        }
        let wire_bytes = record_wire_bytes(&record)?;
        if wire_bytes > config.page_limits.maximum_decoded_bytes {
            return Err(limit("one retention record exceeds the maximum page"));
        }
        if !page.is_empty()
            && (page.len() == config.page_limits.maximum_records
                || page_bytes
                    .checked_add(wire_bytes)
                    .is_none_or(|bytes| bytes > config.target_decoded_page_bytes))
        {
            flush_page(
                &mut state,
                &mut page,
                config,
                &mut encoders,
                &mut output,
                &mut locator,
            )?;
            page_bytes = 0;
        }
        page_bytes = page_bytes
            .checked_add(wire_bytes)
            .ok_or_else(|| limit("retention page plan byte count overflow"))?;
        state.previous_key = Some(key);
        page.push(record);
    }
    flush_page(
        &mut state,
        &mut page,
        config,
        &mut encoders,
        &mut output,
        &mut locator,
    )?;
    state.finish(config)
}

#[derive(Debug)]
struct StreamState {
    offset: u64,
    page_count: u64,
    record_count: u64,
    payload_hasher: blake3::Hasher,
    previous_key: Option<Vec<u8>>,
}

impl StreamState {
    fn new() -> Self {
        Self {
            offset: HEADER_BYTES as u64,
            page_count: 0,
            record_count: 0,
            payload_hasher: blake3::Hasher::new(),
            previous_key: None,
        }
    }

    fn finish(self, config: DataConfig) -> Result<DataPlan> {
        if self.page_count > config.maximum_pages
            || self.record_count > config.maximum_records
            || self.offset > config.maximum_file_bytes
        {
            return Err(limit("retention data output exceeds configured shape"));
        }
        Ok(DataPlan {
            page_count: self.page_count,
            record_count: self.record_count,
            file_bytes: self.offset,
            payload_digest: *self.payload_hasher.finalize().as_bytes(),
        })
    }
}

fn flush_page(
    state: &mut StreamState,
    records: &mut Vec<RetentionRecord>,
    config: DataConfig,
    encoders: &mut PageCodecEncoderPool,
    output: &mut Option<&mut dyn Write>,
    locator: &mut impl FnMut(DataPageLocator) -> Result<()>,
) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let ordinal = state
        .page_count
        .checked_add(1)
        .ok_or_else(|| limit("retention page ordinal overflow"))?;
    if ordinal > config.maximum_pages {
        return Err(limit("retention data page count exceeds its hard limit"));
    }
    let page = encode_page(
        config.table,
        ordinal,
        records,
        config.codec,
        config.page_limits,
        encoders,
    )?;
    let first_key = records
        .first()
        .ok_or_else(|| corrupt("retention page lost its first record"))?
        .encode_key()?;
    let last_key = records
        .last()
        .ok_or_else(|| corrupt("retention page lost its last record"))?
        .encode_key()?;
    let bytes =
        u32::try_from(page.len()).map_err(|_| limit("retention encoded page exceeds u32"))?;
    let count = u32::try_from(records.len())
        .map_err(|_| limit("retention page record count exceeds u32"))?;
    let next_offset = state
        .offset
        .checked_add(u64::from(bytes))
        .ok_or_else(|| limit("retention data file offset overflow"))?;
    let next_records = state
        .record_count
        .checked_add(u64::from(count))
        .ok_or_else(|| limit("retention data record count overflow"))?;
    if next_offset > config.maximum_file_bytes || next_records > config.maximum_records {
        return Err(limit("retention data output exceeds configured shape"));
    }
    locator(DataPageLocator {
        first_key,
        last_key,
        offset: state.offset,
        bytes,
        ordinal,
        record_count: count,
        page_crc: checksum::hash(&page),
    })?;
    if let Some(writer) = output.as_deref_mut() {
        write_all(writer, &page)?;
    }
    state.payload_hasher.update(&page);
    state.offset = next_offset;
    state.page_count = ordinal;
    state.record_count = next_records;
    records.clear();
    Ok(())
}

fn encode_header(config: DataConfig, plan: &DataPlan) -> Result<[u8; HEADER_BYTES]> {
    validate_plan(plan, config)?;
    let mut output = Vec::with_capacity(HEADER_BYTES);
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    output.push(config.table as u8);
    output.extend_from_slice(&[0; 3]);
    put_u64(&mut output, config.generation);
    put_u64(&mut output, config.base_seq);
    put_u64(&mut output, config.delta_seq);
    put_u64(&mut output, plan.page_count);
    put_u64(&mut output, plan.record_count);
    put_u32(
        &mut output,
        u32::try_from(config.target_decoded_page_bytes)
            .map_err(|_| limit("retention page target exceeds u32"))?,
    );
    put_u16(&mut output, config.codec.id);
    put_u16(&mut output, config.codec.version);
    put_u64(&mut output, HEADER_BYTES as u64);
    put_u64(&mut output, plan.file_bytes);
    output.extend_from_slice(&plan.payload_digest);
    put_u32(&mut output, 0);
    output.extend_from_slice(&[0; RESERVED_BYTES]);
    if output.len() != HEADER_BYTES {
        return Err(corrupt("retention data header width is inconsistent"));
    }
    let crc = checksum::hash(&output);
    overwrite_u32(&mut output, HEADER_CRC_OFFSET, crc)?;
    output
        .try_into()
        .map_err(|_| corrupt("retention data header array width is inconsistent"))
}

fn validate_plan(plan: &DataPlan, config: DataConfig) -> Result<()> {
    if (plan.page_count == 0) != (plan.record_count == 0)
        || plan.page_count > config.maximum_pages
        || plan.record_count > config.maximum_records
        || plan.file_bytes < HEADER_BYTES as u64
        || plan.file_bytes > config.maximum_file_bytes
        || (plan.page_count == 0 && plan.file_bytes != HEADER_BYTES as u64)
    {
        return Err(limit("retention data plan is invalid"));
    }
    Ok(())
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(|error| {
        cognivium_common::io_errors::stable_io_error("PAGED_RETENTION_STREAM_IO", error)
    })
}

#[cfg(test)]
mod io_error_tests {
    #[test]
    fn preserves_typed_io_errors() {
        crate::test_io_errors::assert_write_failures("PAGED_RETENTION_STREAM_IO", |output| {
            super::write_all(output, b"abcd")
        });
    }
}
