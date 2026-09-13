use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use super::{
    DataConfig, DataHeader, DataPageLocator, DecodedPage, corrupt, decode_page,
    inspect_data_header, limit,
};

const HEADER_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataReadLimits {
    pub maximum_read_calls: u64,
    pub maximum_read_bytes: u64,
}

impl DataReadLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_read_calls == 0 || self.maximum_read_bytes < HEADER_BYTES as u64 {
            return Err(limit("retention data read limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataReadReceipt {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub verified_pages: u64,
}

#[derive(Debug)]
pub struct DataReadSession {
    limits: DataReadLimits,
    receipt: DataReadReceipt,
    decoders: PageCodecDecoderPool,
}

impl DataReadSession {
    pub fn new(
        limits: DataReadLimits,
        codecs: PageCodecRuntime,
        config: DataConfig,
    ) -> Result<Self> {
        config.validate()?;
        limits.validate()?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs);
        decoders.prepare(config.codec, config.page_limits.maximum_decoded_bytes)?;
        Ok(Self {
            limits,
            receipt: DataReadReceipt::default(),
            decoders,
        })
    }

    pub const fn receipt(&self) -> DataReadReceipt {
        self.receipt
    }

    fn admit(&mut self, bytes: u64, budget: &mut ResourceBudget) -> Result<()> {
        budget.ensure_io(bytes)?;
        let calls = self
            .receipt
            .read_calls
            .checked_add(1)
            .ok_or_else(|| limit("retention data read call count overflow"))?;
        let total = self
            .receipt
            .read_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("retention data read byte count overflow"))?;
        if calls > self.limits.maximum_read_calls || total > self.limits.maximum_read_bytes {
            return Err(StableError::new(
                "PAGED_RETENTION_READ_LIMIT",
                "retention data provider read budget exceeded",
            ));
        }
        budget.consume_io(bytes)?;
        self.receipt.read_calls = calls;
        self.receipt.read_bytes = total;
        Ok(())
    }
}

#[derive(Debug)]
pub struct DataIndex {
    source: Arc<dyn ArtifactByteSource>,
    header: DataHeader,
    config: DataConfig,
}

impl DataIndex {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        expected: DataConfig,
        budget: &mut ResourceBudget,
        reads: &mut DataReadSession,
    ) -> Result<Self> {
        expected.validate()?;
        let bytes = read_range(source.as_ref(), 0, HEADER_BYTES, budget, reads)?;
        let header = inspect_data_header(&bytes)?;
        if header.table != expected.table
            || header.generation != expected.generation
            || header.base_seq != expected.base_seq
            || header.delta_seq != expected.delta_seq
            || header.target_decoded_page_bytes as usize != expected.target_decoded_page_bytes
            || header.codec != expected.codec
            || header.page_count > expected.maximum_pages
            || header.record_count > expected.maximum_records
            || header.file_bytes > expected.maximum_file_bytes
            || header.file_bytes != source.len()
        {
            return Err(corrupt(
                "retention data source disagrees with its expected identity",
            ));
        }
        Ok(Self {
            source,
            header,
            config: expected,
        })
    }

    pub const fn header(&self) -> &DataHeader {
        &self.header
    }

    pub fn read_page(
        &self,
        locator: &DataPageLocator,
        budget: &mut ResourceBudget,
        reads: &mut DataReadSession,
    ) -> Result<DecodedPage> {
        self.read_page_inner(locator, budget, reads, |_| {})
    }

    pub(super) fn read_page_for_scrub(
        &self,
        locator: &DataPageLocator,
        budget: &mut ResourceBudget,
        reads: &mut DataReadSession,
        observer: impl FnOnce(&[u8]),
    ) -> Result<DecodedPage> {
        self.read_page_inner(locator, budget, reads, observer)
    }

    fn read_page_inner(
        &self,
        locator: &DataPageLocator,
        budget: &mut ResourceBudget,
        reads: &mut DataReadSession,
        observer: impl FnOnce(&[u8]),
    ) -> Result<DecodedPage> {
        let end = locator
            .offset
            .checked_add(u64::from(locator.bytes))
            .ok_or_else(|| corrupt("retention data page range overflow"))?;
        if locator.offset < self.header.data_start
            || end > self.header.file_bytes
            || locator.bytes == 0
            || locator.ordinal == 0
            || locator.ordinal > self.header.page_count
            || locator.record_count == 0
        {
            return Err(corrupt("retention data page locator is invalid"));
        }
        let bytes = read_range(
            self.source.as_ref(),
            locator.offset,
            locator.bytes as usize,
            budget,
            reads,
        )?;
        if checksum::hash(&bytes) != locator.page_crc {
            return Err(corrupt("retention data page locator CRC mismatch"));
        }
        observer(&bytes);
        let page = decode_page(
            &bytes,
            self.header.table,
            locator.ordinal,
            self.config.page_limits,
            &mut reads.decoders,
        )?;
        let first = page
            .records
            .first()
            .ok_or_else(|| corrupt("retention data page has no first record"))?
            .encode_key()?;
        let last = page
            .records
            .last()
            .ok_or_else(|| corrupt("retention data page has no last record"))?
            .encode_key()?;
        if page.records.len() != locator.record_count as usize
            || first != locator.first_key
            || last != locator.last_key
        {
            return Err(corrupt(
                "retention data page does not match its tree locator",
            ));
        }
        reads.receipt.verified_pages = reads
            .receipt
            .verified_pages
            .checked_add(1)
            .ok_or_else(|| limit("retention verified page count overflow"))?;
        Ok(page)
    }
}

fn read_range(
    source: &dyn ArtifactByteSource,
    offset: u64,
    bytes: usize,
    budget: &mut ResourceBudget,
    reads: &mut DataReadSession,
) -> Result<Vec<u8>> {
    let bytes_u64 = u64::try_from(bytes).map_err(|_| limit("retention data read exceeds u64"))?;
    let end = offset
        .checked_add(bytes_u64)
        .ok_or_else(|| corrupt("retention data read range overflow"))?;
    if bytes == 0 || (offset < HEADER_BYTES as u64 && offset != 0) || end > source.len() {
        return Err(corrupt("retention data read range is invalid"));
    }
    reads.admit(bytes_u64, budget)?;
    let mut output = vec![0; bytes];
    source
        .read_exact_at(offset, &mut output)
        .map_err(|error| StableError::new("ARTIFACT_RANGE_IO", error.to_string()))?;
    Ok(output)
}
