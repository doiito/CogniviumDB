use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};
use cognivium_types::TenantId;

use super::stream::{finish_layout_digest, new_layout_hasher, update_layout_hasher};
use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_DATA_PAGE_FIXED_HEADER_BYTES,
    PartitionDataBuildPlan, PartitionDataDecodedPage, PartitionDataKey, PartitionDataPagePosition,
    PartitionDataReadPlan, PartitionDataVerificationReport, corrupt, decode_partition_data_page,
    inspect_partition_data_file_header, limit,
};

/// One physically contiguous `(tenant, partition)` range derived from a
/// semantically decoded partition-data file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDataPhysicalRange {
    pub tenant: TenantId,
    pub partition_ordinal: u32,
    pub record_count: u64,
    pub data_offset: u64,
    pub data_bytes: u64,
    pub page_count: u32,
    pub first_page_crc32: u32,
}

/// Bounded sequential cursor used by cross-file composition. It retains at
/// most one decoded look-ahead page and independently reproves the complete
/// data-file semantics before exposing its final verification report.
#[derive(Debug)]
pub struct PartitionDataRangeCursor {
    source: Arc<dyn ArtifactByteSource>,
    plan: PartitionDataReadPlan,
    expected_decoded_payload_bytes: Option<u64>,
    decoders: PageCodecDecoderPool,
    pending: Option<PartitionDataDecodedPage>,
    offset: u64,
    record_ordinal: u64,
    page_count: u64,
    decoded_payload_bytes: u64,
    tenant_count: u64,
    partition_count: u64,
    previous_key: Option<PartitionDataKey>,
    file_hasher: blake3::Hasher,
    pages_hasher: blake3::Hasher,
    layout_hasher: Option<blake3::Hasher>,
    report: Option<PartitionDataVerificationReport>,
}

impl PartitionDataRangeCursor {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        plan.validate_with_runtime(&codecs)?;
        let read_plan = PartitionDataReadPlan::open(source.clone(), &codecs)?;
        if read_plan.identity != plan.identity || read_plan.summary != plan.summary {
            return Err(corrupt(
                "partition data range read plan disagrees with its build plan",
            ));
        }
        Self::from_read_plan(
            source,
            read_plan,
            codecs,
            Some(plan.shape.decoded_payload_bytes),
        )
    }

    pub fn open_self_describing(
        source: Arc<dyn ArtifactByteSource>,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        let plan = PartitionDataReadPlan::open(source.clone(), &codecs)?;
        Self::from_read_plan(source, plan, codecs, None)
    }

    pub(crate) fn from_read_plan(
        source: Arc<dyn ArtifactByteSource>,
        plan: PartitionDataReadPlan,
        codecs: PageCodecRuntime,
        expected_decoded_payload_bytes: Option<u64>,
    ) -> Result<Self> {
        let mut header = [0_u8; PARTITION_DATA_FILE_HEADER_BYTES];
        source.read_exact_at(0, &mut header).map_err(source_io)?;
        if inspect_partition_data_file_header(&header, plan.identity)? != plan.summary {
            return Err(corrupt(
                "partition data range header disagrees with its frozen plan",
            ));
        }
        let mut file_hasher = blake3::Hasher::new();
        file_hasher.update(&header);
        Ok(Self {
            source,
            plan,
            expected_decoded_payload_bytes,
            decoders: PageCodecDecoderPool::with_runtime(codecs),
            pending: None,
            offset: PARTITION_DATA_FILE_HEADER_BYTES as u64,
            record_ordinal: 0,
            page_count: 0,
            decoded_payload_bytes: 0,
            tenant_count: 0,
            partition_count: 0,
            previous_key: None,
            file_hasher,
            pages_hasher: blake3::Hasher::new(),
            layout_hasher: Some(new_layout_hasher()),
            report: None,
        })
    }

    pub fn next_range(&mut self) -> Result<Option<PartitionDataPhysicalRange>> {
        self.next_range_with(&mut |_| Ok(()))
    }

    pub fn next_range_with(
        &mut self,
        visitor: &mut dyn FnMut(&super::PartitionDataRecord) -> Result<()>,
    ) -> Result<Option<PartitionDataPhysicalRange>> {
        if self.report.is_some() {
            return Ok(None);
        }
        let Some(first_page) = self.take_page()? else {
            self.finish()?;
            return Ok(None);
        };
        let first_record = first_page
            .records
            .first()
            .ok_or_else(|| corrupt("partition data range page is empty"))?;
        let tenant = first_record.key.tenant.clone();
        let partition_ordinal = first_record.key.partition_ordinal;
        let data_offset = first_page.summary.page_offset;
        let first_page_crc32 = first_page.summary.header_crc32;
        let mut record_count = u64::from(first_page.summary.record_count);
        let mut page_count = 1_u32;
        let mut end = first_page.summary.next_page_offset;
        for record in &first_page.records {
            visitor(record)?;
        }

        while let Some(page) = self.read_page()? {
            let first = page
                .records
                .first()
                .ok_or_else(|| corrupt("partition data range look-ahead page is empty"))?;
            if first.key.tenant != tenant || first.key.partition_ordinal != partition_ordinal {
                self.pending = Some(page);
                break;
            }
            for record in &page.records {
                visitor(record)?;
            }
            if page.summary.page_offset != end {
                return Err(corrupt(
                    "partition data range pages are not physically contiguous",
                ));
            }
            record_count = record_count
                .checked_add(u64::from(page.summary.record_count))
                .ok_or_else(|| limit("partition data range record count overflows"))?;
            page_count = page_count
                .checked_add(1)
                .ok_or_else(|| limit("partition data range page count overflows"))?;
            end = page.summary.next_page_offset;
        }
        let data_bytes = end
            .checked_sub(data_offset)
            .ok_or_else(|| corrupt("partition data range byte count underflows"))?;
        Ok(Some(PartitionDataPhysicalRange {
            tenant,
            partition_ordinal,
            record_count,
            data_offset,
            data_bytes,
            page_count,
            first_page_crc32,
        }))
    }

    pub fn report(&self) -> Result<PartitionDataVerificationReport> {
        self.report
            .ok_or_else(|| corrupt("partition data range cursor is not exhausted"))
    }

    fn take_page(&mut self) -> Result<Option<PartitionDataDecodedPage>> {
        if self.pending.is_some() {
            return Ok(self.pending.take());
        }
        self.read_page()
    }

    fn read_page(&mut self) -> Result<Option<PartitionDataDecodedPage>> {
        if self.offset == self.source.len() {
            return Ok(None);
        }
        let remaining = self
            .source
            .len()
            .checked_sub(self.offset)
            .ok_or_else(|| corrupt("partition data range offset exceeds EOF"))?;
        if remaining < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64 {
            return Err(corrupt(
                "partition data range source has a truncated page prefix",
            ));
        }
        let mut prefix = [0_u8; PARTITION_DATA_PAGE_FIXED_HEADER_BYTES];
        self.source
            .read_exact_at(self.offset, &mut prefix)
            .map_err(source_io)?;
        let page_bytes = u32::from_le_bytes(prefix[16..20].try_into().unwrap()) as usize;
        if page_bytes < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
            || page_bytes > self.plan.identity.page.maximum_page_bytes as usize
            || page_bytes as u64 > remaining
        {
            return Err(corrupt(
                "partition data range page length is outside the source",
            ));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(page_bytes)
            .map_err(|_| limit("partition data range page allocation failed"))?;
        bytes.resize(page_bytes, 0);
        bytes[..PARTITION_DATA_PAGE_FIXED_HEADER_BYTES].copy_from_slice(&prefix);
        self.source
            .read_exact_at(
                self.offset
                    .checked_add(PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64)
                    .ok_or_else(|| limit("partition data range payload offset overflows"))?,
                &mut bytes[PARTITION_DATA_PAGE_FIXED_HEADER_BYTES..],
            )
            .map_err(source_io)?;
        let decoded = decode_partition_data_page(
            &bytes,
            self.plan.identity.page,
            PartitionDataPagePosition {
                page_offset: self.offset,
                first_record_ordinal: self.record_ordinal,
            },
            &mut self.decoders,
        )?;
        self.file_hasher.update(&bytes);
        self.pages_hasher.update(&bytes);
        self.page_count = self
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("partition data range page count overflows"))?;
        self.decoded_payload_bytes = self
            .decoded_payload_bytes
            .checked_add(u64::from(decoded.summary.decoded_payload_bytes))
            .ok_or_else(|| limit("partition data range decoded bytes overflow"))?;
        for record in &decoded.records {
            if let Some(previous) = &self.previous_key {
                if previous >= &record.key {
                    return Err(corrupt(
                        "partition data range records are not globally ordered",
                    ));
                }
                if previous.tenant != record.key.tenant {
                    self.tenant_count = self
                        .tenant_count
                        .checked_add(1)
                        .ok_or_else(|| limit("partition data range tenant count overflows"))?;
                    self.partition_count = self
                        .partition_count
                        .checked_add(1)
                        .ok_or_else(|| limit("partition data range partition count overflows"))?;
                } else if previous.partition_ordinal != record.key.partition_ordinal {
                    self.partition_count = self
                        .partition_count
                        .checked_add(1)
                        .ok_or_else(|| limit("partition data range partition count overflows"))?;
                }
            } else {
                self.tenant_count = 1;
                self.partition_count = 1;
            }
            update_layout_hasher(
                self.layout_hasher
                    .as_mut()
                    .ok_or_else(|| corrupt("partition data range layout hasher is finished"))?,
                record,
            );
            self.record_ordinal = self
                .record_ordinal
                .checked_add(1)
                .ok_or_else(|| limit("partition data range record count overflows"))?;
            self.previous_key = Some(record.key.clone());
        }
        self.offset = decoded.summary.next_page_offset;
        Ok(Some(decoded))
    }

    fn finish(&mut self) -> Result<()> {
        let layout = finish_layout_digest(
            self.layout_hasher
                .take()
                .ok_or_else(|| corrupt("partition data range cursor finished twice"))?,
            self.record_ordinal,
        );
        let pages = *self.pages_hasher.finalize().as_bytes();
        if self.offset != self.source.len()
            || self.record_ordinal != self.plan.summary.record_count
            || self.page_count != self.plan.summary.page_count
            || self.tenant_count != self.plan.summary.tenant_count
            || self.partition_count != self.plan.summary.nonempty_partition_count
            || self
                .expected_decoded_payload_bytes
                .is_some_and(|expected| self.decoded_payload_bytes != expected)
            || pages != self.plan.summary.pages_digest
            || layout != self.plan.identity.locality_layout_digest
        {
            return Err(corrupt(
                "partition data range cursor disagrees with its frozen plan",
            ));
        }
        self.report = Some(PartitionDataVerificationReport {
            checked_bytes: self.offset,
            checked_pages: self.page_count,
            checked_records: self.record_ordinal,
            decoded_payload_bytes: self.decoded_payload_bytes,
            file_digest: *self.file_hasher.finalize().as_bytes(),
        });
        Ok(())
    }
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_RANGE_IO", error.to_string())
}
