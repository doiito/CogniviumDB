use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};
use cognivium_types::TenantId;

use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_DATA_PAGE_FIXED_HEADER_BYTES,
    PartitionDataBuildPlan, PartitionDataPagePosition, PartitionDataReadPlan, PartitionDataRecord,
    corrupt, decode_partition_data_page, limit,
};

/// An exact, physically contiguous `(tenant, partition)` extent obtained from
/// the partition directory. The values are representation-specific: callers
/// select either the FP32 or quantized fields from the directory record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataQueryExtent {
    pub record_count: u64,
    pub data_offset: u64,
    pub data_bytes: u64,
    pub page_count: u32,
    pub first_page_crc32: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionDataExtentReadReport {
    pub checked_bytes: u64,
    pub checked_pages: u32,
    pub checked_records: u64,
}

/// Random-entry, sequential-within-range reader for partition query scans.
///
/// The reader never retains an entire partition. It performs one fixed-prefix
/// read and one remainder read per page, so its live payload is bounded by the
/// frozen maximum page size even when a partition is much larger than memory.
#[derive(Debug)]
pub struct PartitionDataExtentReader {
    source: Arc<dyn ArtifactByteSource>,
    plan: PartitionDataReadPlan,
    codecs: PageCodecRuntime,
}

impl PartitionDataExtentReader {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        plan.validate_with_runtime(&codecs)?;
        let read_plan = PartitionDataReadPlan::open(source.clone(), &codecs)?;
        if read_plan.identity != plan.identity || read_plan.summary != plan.summary {
            return Err(corrupt(
                "partition data read plan disagrees with its build plan",
            ));
        }
        Ok(Self {
            source,
            plan: read_plan,
            codecs,
        })
    }

    pub fn open_self_describing(
        source: Arc<dyn ArtifactByteSource>,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        let plan = PartitionDataReadPlan::open(source.clone(), &codecs)?;
        Ok(Self {
            source,
            plan,
            codecs,
        })
    }

    /// Conservative, architecture-stable upper bound for one range scan.
    /// The build plan already accounts for a maximum decoded page, owned
    /// records, codec workspace and allocator slack, and therefore safely
    /// dominates the read-side page lifetime.
    pub fn scan_memory(&self) -> Result<IndexMemoryEstimate> {
        self.plan.memory.validate()
    }

    pub const fn plan(&self) -> &PartitionDataReadPlan {
        &self.plan
    }

    pub fn scan(
        &self,
        tenant: &TenantId,
        partition_ordinal: u32,
        extent: PartitionDataQueryExtent,
        budget: &mut ResourceBudget,
        mut visitor: impl FnMut(&PartitionDataRecord, &mut ResourceBudget) -> Result<()>,
    ) -> Result<PartitionDataExtentReadReport> {
        validate_extent(
            extent,
            partition_ordinal,
            self.source.len(),
            self.plan.identity.page.partition_count,
        )?;
        let candidate_count = usize::try_from(extent.record_count)
            .map_err(|_| limit("partition data extent record count exceeds address space"))?;

        // Both complete budgets are checked before the first payload read. A
        // caller must discard visitor state on any later integrity/provider
        // error; no success receipt is produced for a partial range.
        budget.ensure_io(extent.data_bytes)?;
        budget.consume_candidates(candidate_count)?;

        let end = extent
            .data_offset
            .checked_add(extent.data_bytes)
            .ok_or_else(|| corrupt("partition data extent end overflows"))?;
        let mut offset = extent.data_offset;
        let mut next_record_ordinal = None::<u64>;
        let mut checked_pages = 0_u32;
        let mut checked_records = 0_u64;
        let mut decoders = PageCodecDecoderPool::with_runtime(self.codecs.clone());

        while offset < end {
            if checked_pages >= extent.page_count {
                return Err(corrupt(
                    "partition data extent contains more pages than its directory range",
                ));
            }
            let remaining = end
                .checked_sub(offset)
                .ok_or_else(|| corrupt("partition data extent offset exceeds its end"))?;
            if remaining < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64 {
                return Err(corrupt("partition data extent has a truncated page prefix"));
            }
            budget.consume_io(PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64)?;
            let mut prefix = [0_u8; PARTITION_DATA_PAGE_FIXED_HEADER_BYTES];
            self.source
                .read_exact_at(offset, &mut prefix)
                .map_err(source_io)?;
            let page_bytes = u32::from_le_bytes(prefix[16..20].try_into().unwrap()) as usize;
            let first_record_ordinal = u64::from_le_bytes(prefix[56..64].try_into().unwrap());
            if page_bytes < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
                || page_bytes > self.plan.identity.page.maximum_page_bytes as usize
                || page_bytes as u64 > remaining
                || next_record_ordinal.is_some_and(|expected| expected != first_record_ordinal)
            {
                return Err(corrupt(
                    "partition data extent page size or record ordinal is invalid",
                ));
            }
            let mut page = Vec::new();
            page.try_reserve_exact(page_bytes)
                .map_err(|_| limit("partition data extent page allocation failed"))?;
            page.resize(page_bytes, 0);
            page[..PARTITION_DATA_PAGE_FIXED_HEADER_BYTES].copy_from_slice(&prefix);
            let remainder = page_bytes - PARTITION_DATA_PAGE_FIXED_HEADER_BYTES;
            if remainder != 0 {
                budget.consume_io(remainder as u64)?;
                self.source
                    .read_exact_at(
                        offset
                            .checked_add(PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64)
                            .ok_or_else(|| {
                                corrupt("partition data extent payload offset overflows")
                            })?,
                        &mut page[PARTITION_DATA_PAGE_FIXED_HEADER_BYTES..],
                    )
                    .map_err(source_io)?;
            }
            let decoded = decode_partition_data_page(
                &page,
                self.plan.identity.page,
                PartitionDataPagePosition {
                    page_offset: offset,
                    first_record_ordinal,
                },
                &mut decoders,
            )?;
            if checked_pages == 0 && decoded.summary.header_crc32 != extent.first_page_crc32 {
                return Err(corrupt(
                    "partition data extent first-page checksum disagrees with the directory",
                ));
            }
            for record in &decoded.records {
                if &record.key.tenant != tenant || record.key.partition_ordinal != partition_ordinal
                {
                    return Err(corrupt(
                        "partition data extent record escapes its tenant or partition",
                    ));
                }
                visitor(record, budget)?;
            }
            checked_records = checked_records
                .checked_add(u64::from(decoded.summary.record_count))
                .ok_or_else(|| limit("partition data extent record count overflows"))?;
            checked_pages = checked_pages
                .checked_add(1)
                .ok_or_else(|| limit("partition data extent page count overflows"))?;
            next_record_ordinal = Some(
                first_record_ordinal
                    .checked_add(u64::from(decoded.summary.record_count))
                    .ok_or_else(|| limit("partition data extent record ordinal overflows"))?,
            );
            offset = decoded.summary.next_page_offset;
        }
        if offset != end
            || checked_pages != extent.page_count
            || checked_records != extent.record_count
        {
            return Err(corrupt(
                "partition data extent totals disagree with the directory range",
            ));
        }
        Ok(PartitionDataExtentReadReport {
            checked_bytes: extent.data_bytes,
            checked_pages,
            checked_records,
        })
    }
}

fn validate_extent(
    extent: PartitionDataQueryExtent,
    partition_ordinal: u32,
    source_bytes: u64,
    partition_count: u32,
) -> Result<()> {
    let end = extent
        .data_offset
        .checked_add(extent.data_bytes)
        .ok_or_else(|| corrupt("partition data extent end overflows"))?;
    if partition_ordinal >= partition_count
        || extent.record_count == 0
        || extent.data_offset < PARTITION_DATA_FILE_HEADER_BYTES as u64
        || extent.data_bytes == 0
        || extent.page_count == 0
        || end > source_bytes
    {
        return Err(corrupt("partition data query extent is invalid"));
    }
    Ok(())
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_SOURCE_IO", error.to_string())
}
