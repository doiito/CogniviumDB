use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;

use crate::format::{DataPageLocator, DataPlan};
use crate::{DataPageLocatorCursor, DataPageLocatorSource};

use super::locator_scratch_format::{
    BLOCK_HEADER_BYTES, BlockHeader, FILE_FOOTER_BYTES, FILE_HEADER_BYTES, LocatorScratchConfig,
    ScratchFooter, decode_block_header, decode_footer, decode_header, decode_locator,
    plan_locator_scratch,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocatorScratchReadLimits {
    pub maximum_read_calls: u64,
    pub maximum_read_bytes: u64,
}

impl LocatorScratchReadLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_read_calls < 2
            || self.maximum_read_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
        {
            return Err(limit("retention locator scratch read limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocatorScratchReadReceipt {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub blocks: u64,
    pub locators: u64,
    pub crc_bytes: u64,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocatorScratchSourceUsage {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub blocks: u64,
    pub locators: u64,
    pub crc_bytes: u64,
    pub completed_cursors: u64,
}

#[derive(Debug, Default)]
struct SourceCounters {
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    blocks: AtomicU64,
    locators: AtomicU64,
    crc_bytes: AtomicU64,
    completed_cursors: AtomicU64,
}

impl SourceCounters {
    fn usage(&self) -> LocatorScratchSourceUsage {
        LocatorScratchSourceUsage {
            read_calls: self.read_calls.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            blocks: self.blocks.load(Ordering::Relaxed),
            locators: self.locators.load(Ordering::Relaxed),
            crc_bytes: self.crc_bytes.load(Ordering::Relaxed),
            completed_cursors: self.completed_cursors.load(Ordering::Relaxed),
        }
    }

    fn add(counter: &AtomicU64, value: u64) {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_add(value))
        });
    }
}

#[derive(Debug)]
pub struct LocatorScratchSource {
    source: Arc<dyn ArtifactByteSource>,
    config: LocatorScratchConfig,
    data: DataPlan,
    footer: ScratchFooter,
    memory: SharedMemoryBudget,
    cursor_memory_bytes: usize,
    limits: LocatorScratchReadLimits,
    counters: Arc<SourceCounters>,
}

impl LocatorScratchSource {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        expected: LocatorScratchConfig,
        data: DataPlan,
        memory: SharedMemoryBudget,
        limits: LocatorScratchReadLimits,
    ) -> Result<Self> {
        expected.validate()?;
        limits.validate()?;
        let plan = plan_locator_scratch(&data, expected)?;
        let length = source.len();
        if length < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
            || length > expected.maximum_file_bytes
        {
            return Err(corrupt(
                "retention locator scratch source length is invalid",
            ));
        }
        let mut header = [0; FILE_HEADER_BYTES];
        read_at(source.as_ref(), 0, &mut header)?;
        let observed = decode_header(&header)?.config;
        let mut footer_bytes = [0; FILE_FOOTER_BYTES];
        read_at(
            source.as_ref(),
            length - FILE_FOOTER_BYTES as u64,
            &mut footer_bytes,
        )?;
        let footer = decode_footer(&footer_bytes)?;
        if observed != expected
            || footer.scratch_file_bytes != length
            || footer.page_count != data.page_count
            || footer.record_count != data.record_count
            || footer.data_file_bytes != data.file_bytes
            || footer.data_payload_digest != data.payload_digest
            || (footer.block_count == 0) != (footer.page_count == 0)
        {
            return Err(corrupt(
                "retention locator scratch source disagrees with its expected plan",
            ));
        }
        Ok(Self {
            source,
            config: expected,
            data,
            footer,
            memory,
            cursor_memory_bytes: plan.cursor_memory_bytes,
            limits,
            counters: Arc::new(SourceCounters {
                read_calls: AtomicU64::new(2),
                read_bytes: AtomicU64::new((FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64),
                ..SourceCounters::default()
            }),
        })
    }

    pub fn usage(&self) -> LocatorScratchSourceUsage {
        self.counters.usage()
    }

    pub fn open_cursor(&self) -> Result<LocatorScratchCursor> {
        let memory = self.memory.reserve(self.cursor_memory_bytes)?;
        Ok(LocatorScratchCursor {
            source: self.source.clone(),
            config: self.config,
            data: self.data.clone(),
            footer: self.footer,
            limits: self.limits,
            counters: self.counters.clone(),
            receipt: LocatorScratchReadReceipt::default(),
            _memory: memory,
            file_offset: FILE_HEADER_BYTES as u64,
            payload: Vec::with_capacity(self.config.maximum_block_bytes - BLOCK_HEADER_BYTES),
            payload_offset: 0,
            block: None,
            block_entries_read: 0,
            expected_block: 1,
            expected_page: 1,
            expected_data_offset: FILE_HEADER_BYTES as u64,
            record_count: 0,
            previous_last_key: None,
            digest: blake3::Hasher::new(),
        })
    }
}

impl DataPageLocatorSource for LocatorScratchSource {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>> {
        Ok(Box::new(self.open_cursor()?))
    }
}

#[derive(Debug)]
pub struct LocatorScratchCursor {
    source: Arc<dyn ArtifactByteSource>,
    config: LocatorScratchConfig,
    data: DataPlan,
    footer: ScratchFooter,
    limits: LocatorScratchReadLimits,
    receipt: LocatorScratchReadReceipt,
    counters: Arc<SourceCounters>,
    _memory: MemoryReservation,
    file_offset: u64,
    payload: Vec<u8>,
    payload_offset: usize,
    block: Option<BlockHeader>,
    block_entries_read: u32,
    expected_block: u64,
    expected_page: u64,
    expected_data_offset: u64,
    record_count: u64,
    previous_last_key: Option<Vec<u8>>,
    digest: blake3::Hasher,
}

impl LocatorScratchCursor {
    pub const fn receipt(&self) -> LocatorScratchReadReceipt {
        self.receipt
    }

    fn next(&mut self) -> Result<Option<DataPageLocator>> {
        if self.receipt.complete {
            return Ok(None);
        }
        if self.block.is_none() || self.block_is_consumed()? {
            if self.file_offset == self.footer_offset() {
                self.finish()?;
                return Ok(None);
            }
            self.load_block()?;
        }
        let header = self
            .block
            .ok_or_else(|| corrupt("retention locator scratch block is missing"))?;
        let start = self.payload_offset;
        let (locator, next) = decode_locator(&self.payload, start)?;
        if locator.ordinal != self.expected_page
            || locator.offset != self.expected_data_offset
            || self
                .previous_last_key
                .as_ref()
                .is_some_and(|key| *key >= locator.first_key)
        {
            return Err(corrupt(
                "retention locator scratch global locator continuity is invalid",
            ));
        }
        self.digest.update(&self.payload[start..next]);
        self.payload_offset = next;
        self.block_entries_read = self
            .block_entries_read
            .checked_add(1)
            .ok_or_else(|| corrupt("retention locator scratch block entry count overflow"))?;
        if self.block_entries_read > header.entry_count {
            return Err(corrupt(
                "retention locator scratch block has excess entries",
            ));
        }
        self.expected_page = self
            .expected_page
            .checked_add(1)
            .ok_or_else(|| corrupt("retention locator scratch page ordinal overflow"))?;
        self.expected_data_offset = locator
            .offset
            .checked_add(u64::from(locator.bytes))
            .ok_or_else(|| corrupt("retention locator scratch data offset overflow"))?;
        self.record_count = self
            .record_count
            .checked_add(u64::from(locator.record_count))
            .ok_or_else(|| corrupt("retention locator scratch record count overflow"))?;
        self.previous_last_key = Some(locator.last_key.clone());
        self.receipt.locators = self
            .receipt
            .locators
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch receipt overflow"))?;
        SourceCounters::add(&self.counters.locators, 1);
        Ok(Some(locator))
    }

    fn block_is_consumed(&mut self) -> Result<bool> {
        let Some(header) = self.block else {
            return Ok(true);
        };
        if self.block_entries_read == header.entry_count {
            if self.payload_offset != self.payload.len() {
                return Err(corrupt(
                    "retention locator scratch block has trailing payload bytes",
                ));
            }
            self.block = None;
            return Ok(true);
        }
        if self.payload_offset == self.payload.len() {
            return Err(corrupt(
                "retention locator scratch block has fewer entries than declared",
            ));
        }
        Ok(false)
    }

    fn load_block(&mut self) -> Result<()> {
        let footer = self.footer_offset();
        let header_end = self
            .file_offset
            .checked_add(BLOCK_HEADER_BYTES as u64)
            .ok_or_else(|| corrupt("retention locator scratch block header overflow"))?;
        if header_end > footer {
            return Err(corrupt(
                "retention locator scratch block header overlaps footer",
            ));
        }
        let mut encoded = [0; BLOCK_HEADER_BYTES];
        self.read(self.file_offset, &mut encoded)?;
        let header = decode_block_header(&encoded)?;
        let payload_bytes = usize::try_from(header.payload_bytes)
            .map_err(|_| corrupt("retention locator scratch payload does not fit platform"))?;
        let block_end = self
            .file_offset
            .checked_add(u64::from(header.block_bytes))
            .ok_or_else(|| corrupt("retention locator scratch block range overflow"))?;
        if header.table != self.config.table
            || header.ordinal != self.expected_block
            || header.first_page_ordinal != self.expected_page
            || header.entry_count > self.config.maximum_locators_per_block
            || header.block_bytes as usize > self.config.maximum_block_bytes
            || block_end > footer
        {
            return Err(corrupt(
                "retention locator scratch block contract is invalid",
            ));
        }
        let mut payload = std::mem::take(&mut self.payload);
        payload.clear();
        payload.resize(payload_bytes, 0);
        self.read(self.file_offset + BLOCK_HEADER_BYTES as u64, &mut payload)?;
        if checksum::hash(&payload) != header.payload_crc {
            return Err(corrupt(
                "retention locator scratch block payload CRC mismatch",
            ));
        }
        self.payload = payload;
        self.receipt.crc_bytes = self
            .receipt
            .crc_bytes
            .checked_add(header.block_bytes as u64)
            .ok_or_else(|| limit("retention locator scratch CRC receipt overflow"))?;
        self.receipt.blocks = self
            .receipt
            .blocks
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch block receipt overflow"))?;
        SourceCounters::add(&self.counters.blocks, 1);
        SourceCounters::add(&self.counters.crc_bytes, u64::from(header.block_bytes));
        self.expected_block = self
            .expected_block
            .checked_add(1)
            .ok_or_else(|| corrupt("retention locator scratch block ordinal overflow"))?;
        self.file_offset = block_end;
        self.payload_offset = 0;
        self.block_entries_read = 0;
        self.block = Some(header);
        Ok(())
    }

    fn read(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
        let bytes = output.len() as u64;
        let calls = self
            .receipt
            .read_calls
            .checked_add(1)
            .ok_or_else(|| limit("retention locator scratch read call overflow"))?;
        let total = self
            .receipt
            .read_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("retention locator scratch read bytes overflow"))?;
        if calls > self.limits.maximum_read_calls || total > self.limits.maximum_read_bytes {
            return Err(limit(
                "retention locator scratch provider read limit exceeded",
            ));
        }
        read_at(self.source.as_ref(), offset, output)?;
        self.receipt.read_calls = calls;
        self.receipt.read_bytes = total;
        SourceCounters::add(&self.counters.read_calls, 1);
        SourceCounters::add(&self.counters.read_bytes, bytes);
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        let observed_digest = *self.digest.clone().finalize().as_bytes();
        if self.expected_block.checked_sub(1) != Some(self.footer.block_count)
            || self.expected_page.checked_sub(1) != Some(self.data.page_count)
            || self.receipt.locators != self.data.page_count
            || self.record_count != self.data.record_count
            || self.expected_data_offset != self.data.file_bytes
            || observed_digest != self.footer.locator_digest
        {
            return Err(corrupt(
                "retention locator scratch complete stream proof is invalid",
            ));
        }
        self.receipt.complete = true;
        SourceCounters::add(&self.counters.completed_cursors, 1);
        Ok(())
    }

    fn footer_offset(&self) -> u64 {
        self.footer.scratch_file_bytes - FILE_FOOTER_BYTES as u64
    }
}

impl DataPageLocatorCursor for LocatorScratchCursor {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>> {
        self.next()
    }
}

fn read_at(source: &dyn ArtifactByteSource, offset: u64, output: &mut [u8]) -> Result<()> {
    source
        .read_exact_at(offset, output)
        .map_err(|error| cognivium_common::io_errors::stable_io_error("ARTIFACT_RANGE_IO", error))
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
        crate::test_io_errors::assert_read_failures(|source| {
            super::read_at(source, 0, &mut [0; 128])
        });
    }
}
