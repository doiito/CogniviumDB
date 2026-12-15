use std::io::Write;
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError, checksum};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_page_codec::PageCodecRuntime;

use crate::RetentionRecordSource;
use crate::format::{DataConfig, DataPageLocator, DataPlan, plan_data};

use super::locator_scratch_format::{
    BLOCK_HEADER_BYTES, BlockHeader, FILE_FOOTER_BYTES, FILE_HEADER_BYTES, LocatorScratchConfig,
    LocatorScratchPlan, ScratchFooter, decode_block_header, decode_footer, decode_header,
    encode_block_header, encode_footer, encode_header, encode_locator, plan_locator_scratch,
};

#[derive(Debug)]
pub struct LocatorScratchEmitter {
    source: Arc<dyn RetentionRecordSource>,
    data_config: DataConfig,
    data_plan: DataPlan,
    codecs: PageCodecRuntime,
    config: LocatorScratchConfig,
    plan: LocatorScratchPlan,
    _memory: MemoryReservation,
    emitted: bool,
}

impl LocatorScratchEmitter {
    pub fn new(
        source: Arc<dyn RetentionRecordSource>,
        data_config: DataConfig,
        data_plan: DataPlan,
        codecs: PageCodecRuntime,
        config: LocatorScratchConfig,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        data_config.validate()?;
        let plan = plan_locator_scratch(&data_plan, config)?;
        if data_config.table != config.table
            || data_config.generation != config.generation
            || data_config.base_seq != config.base_seq
            || data_config.delta_seq != config.delta_seq
        {
            return Err(corrupt(
                "retention locator scratch and data identities disagree",
            ));
        }
        let reservation = memory.reserve(config.maximum_block_bytes)?;
        Ok(Self {
            source,
            data_config,
            data_plan,
            codecs,
            config,
            plan,
            _memory: reservation,
            emitted: false,
        })
    }
}

impl ArtifactFileEmitter for LocatorScratchEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.maximum_file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("retention locator scratch emitter is single-use"));
        }
        self.emitted = true;
        let header = encode_header(self.config)?;
        if decode_header(&header)?.config != self.config {
            return Err(corrupt("retention locator scratch header is not canonical"));
        }
        write(output, &header)?;
        let mut writer = BlockWriter::new(output, self.config);
        let actual = plan_data(
            self.source.as_ref(),
            self.data_config,
            &self.codecs,
            |locator| writer.push(locator),
        )?;
        if actual != self.data_plan {
            return Err(corrupt(
                "retention data source changed before locator scratch emission",
            ));
        }
        writer.finish(&self.data_plan, self.plan.maximum_file_bytes)
    }
}

struct BlockWriter<'a> {
    output: &'a mut dyn Write,
    config: LocatorScratchConfig,
    payload: Vec<u8>,
    block_count: u64,
    page_count: u64,
    record_count: u64,
    block_entries: u32,
    first_page_ordinal: u64,
    file_bytes: u64,
    digest: blake3::Hasher,
}

impl<'a> BlockWriter<'a> {
    fn new(output: &'a mut dyn Write, config: LocatorScratchConfig) -> Self {
        Self {
            output,
            config,
            payload: Vec::with_capacity(config.maximum_block_bytes - BLOCK_HEADER_BYTES),
            block_count: 0,
            page_count: 0,
            record_count: 0,
            block_entries: 0,
            first_page_ordinal: 0,
            file_bytes: FILE_HEADER_BYTES as u64,
            digest: blake3::Hasher::new(),
        }
    }

    fn push(&mut self, locator: DataPageLocator) -> Result<()> {
        let encoded = encode_locator(&locator)?;
        let next_bytes = BLOCK_HEADER_BYTES
            .checked_add(self.payload.len())
            .and_then(|bytes| bytes.checked_add(encoded.len()))
            .ok_or_else(|| limit("retention locator scratch block size overflow"))?;
        if self.block_entries != 0
            && (next_bytes > self.config.target_block_bytes
                || self.block_entries >= self.config.maximum_locators_per_block)
        {
            self.flush()?;
        }
        if BLOCK_HEADER_BYTES + encoded.len() > self.config.maximum_block_bytes {
            return Err(limit(
                "retention locator scratch entry exceeds maximum block bytes",
            ));
        }
        if self.block_entries == 0 {
            self.first_page_ordinal = locator.ordinal;
        }
        self.digest.update(&encoded);
        self.payload.extend_from_slice(&encoded);
        self.block_entries = self
            .block_entries
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch block entry overflow"))?;
        self.page_count = self
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch page count overflow"))?;
        self.record_count = self
            .record_count
            .checked_add(u64::from(locator.record_count))
            .ok_or_else(|| limit("retention locator scratch record count overflow"))?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.block_entries == 0 {
            return Ok(());
        }
        self.block_count = self
            .block_count
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch block count overflow"))?;
        let payload_bytes = u32::try_from(self.payload.len())
            .map_err(|_| limit("retention locator scratch payload exceeds u32"))?;
        let header = BlockHeader {
            table: self.config.table,
            ordinal: self.block_count,
            first_page_ordinal: self.first_page_ordinal,
            entry_count: self.block_entries,
            payload_bytes,
            block_bytes: payload_bytes + BLOCK_HEADER_BYTES as u32,
            payload_crc: checksum::hash(&self.payload),
        };
        let encoded = encode_block_header(header)?;
        if decode_block_header(&encoded)? != header {
            return Err(corrupt("retention locator scratch block is not canonical"));
        }
        write(self.output, &encoded)?;
        write(self.output, &self.payload)?;
        self.file_bytes = self
            .file_bytes
            .checked_add(u64::from(header.block_bytes))
            .ok_or_else(|| limit("retention locator scratch file size overflow"))?;
        self.payload.clear();
        self.block_entries = 0;
        self.first_page_ordinal = 0;
        Ok(())
    }

    fn finish(mut self, data: &DataPlan, maximum: u64) -> Result<()> {
        self.flush()?;
        let scratch_file_bytes = self
            .file_bytes
            .checked_add(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| limit("retention locator scratch footer size overflow"))?;
        if self.page_count != data.page_count
            || self.record_count != data.record_count
            || scratch_file_bytes > maximum
        {
            return Err(corrupt(
                "retention locator scratch totals disagree with the data plan",
            ));
        }
        let footer = ScratchFooter {
            block_count: self.block_count,
            page_count: self.page_count,
            record_count: self.record_count,
            data_file_bytes: data.file_bytes,
            scratch_file_bytes,
            data_payload_digest: data.payload_digest,
            locator_digest: *self.digest.finalize().as_bytes(),
        };
        let encoded = encode_footer(footer)?;
        if decode_footer(&encoded)? != footer {
            return Err(corrupt("retention locator scratch footer is not canonical"));
        }
        write(self.output, &encoded)
    }
}

fn write(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| cognivium_common::io_errors::stable_io_error("ARTIFACT_WRITE", error))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_SCRATCH_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_SCRATCH_LIMIT", message)
}

#[cfg(test)]
mod io_error_tests {
    #[test]
    fn preserves_typed_io_errors() {
        crate::test_io_errors::assert_write_failures("ARTIFACT_WRITE", |output| {
            super::write(output, b"abcd")
        });
    }
}
