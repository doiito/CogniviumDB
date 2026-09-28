use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use crate::partition_data::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_DATA_PAGE_FIXED_HEADER_BYTES,
    PartitionDataPagePosition, PartitionDataReadPlan, decode_partition_data_page,
};
use crate::point_route::PointRouteRecord;

use super::{corrupt, limit};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointRouteDataScrubReport {
    pub checked_routes: u64,
    pub fp32_page_reads: u64,
    pub fp32_page_bytes: u64,
}

#[derive(Debug)]
pub(super) struct PointRouteDataVerifier {
    source: Arc<dyn ArtifactByteSource>,
    fp32: PartitionDataReadPlan,
    decoders: PageCodecDecoderPool,
    capacity: usize,
    batch: Vec<PointRouteRecord>,
    report: PointRouteDataScrubReport,
}

impl PointRouteDataVerifier {
    pub fn new_self_describing(
        source: Arc<dyn ArtifactByteSource>,
        codecs: PageCodecRuntime,
        capacity: usize,
    ) -> Result<Self> {
        let fp32 = PartitionDataReadPlan::open(source.clone(), &codecs)?;
        Self::from_read_plan(source, fp32, codecs, capacity)
    }

    fn from_read_plan(
        source: Arc<dyn ArtifactByteSource>,
        fp32: PartitionDataReadPlan,
        codecs: PageCodecRuntime,
        capacity: usize,
    ) -> Result<Self> {
        if capacity == 0 || source.len() != fp32.final_bytes {
            return Err(corrupt("point-route FP32 verifier input is invalid"));
        }
        let mut batch = Vec::new();
        batch
            .try_reserve_exact(capacity)
            .map_err(|_| limit("point-route scrub batch allocation failed"))?;
        Ok(Self {
            source,
            fp32,
            decoders: PageCodecDecoderPool::with_runtime(codecs),
            capacity,
            batch,
            report: PointRouteDataScrubReport::default(),
        })
    }

    pub fn push(&mut self, record: &PointRouteRecord, budget: &mut ResourceBudget) -> Result<()> {
        self.batch.push(record.clone());
        if self.batch.len() == self.capacity {
            self.flush(budget)?;
        }
        Ok(())
    }

    pub fn finish(mut self, budget: &mut ResourceBudget) -> Result<PointRouteDataScrubReport> {
        self.flush(budget)?;
        Ok(self.report)
    }

    fn flush(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        self.batch.sort_unstable_by_key(|record| {
            (
                record.locator.fp32_page_offset,
                record.locator.record_ordinal,
            )
        });
        let mut start = 0_usize;
        while start < self.batch.len() {
            let offset = self.batch[start].locator.fp32_page_offset;
            let mut end = start + 1;
            while end < self.batch.len() && self.batch[end].locator.fp32_page_offset == offset {
                end += 1;
            }
            self.verify_page_group(start, end, budget)?;
            start = end;
        }
        self.batch.clear();
        Ok(())
    }

    fn verify_page_group(
        &mut self,
        start: usize,
        end: usize,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let first = &self.batch[start];
        let locator = first.locator.validate(
            PARTITION_DATA_FILE_HEADER_BYTES as u64,
            self.fp32.final_bytes,
        )?;
        if self.batch[start + 1..end].iter().any(|record| {
            record.locator.fp32_page_bytes != locator.fp32_page_bytes
                || record.locator.page_header_crc32 != locator.page_header_crc32
        }) {
            return Err(corrupt("point-route locators disagree about one FP32 page"));
        }
        let page_bytes = locator.fp32_page_bytes as usize;
        if page_bytes < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
            || page_bytes > self.fp32.identity.page.maximum_page_bytes as usize
        {
            return Err(corrupt("point-route FP32 page length is invalid"));
        }
        let mut page = Vec::new();
        page.try_reserve_exact(page_bytes)
            .map_err(|_| limit("point-route FP32 page allocation failed"))?;
        page.resize(page_bytes, 0);
        budget.consume_io(locator.fp32_page_bytes as u64)?;
        self.source
            .read_exact_at(locator.fp32_page_offset, &mut page)
            .map_err(|error| super::source_io("point-route FP32 page", error))?;
        let first_record_ordinal = u64::from_le_bytes(
            page[56..64]
                .try_into()
                .map_err(|_| corrupt("point-route FP32 page ordinal is truncated"))?,
        );
        let decoded = decode_partition_data_page(
            &page,
            self.fp32.identity.page,
            PartitionDataPagePosition {
                page_offset: locator.fp32_page_offset,
                first_record_ordinal,
            },
            &mut self.decoders,
        )?;
        if decoded.summary.page_bytes != locator.fp32_page_bytes
            || decoded.summary.header_crc32 != locator.page_header_crc32
        {
            return Err(corrupt(
                "point-route locator disagrees with its decoded FP32 page",
            ));
        }
        for route in &self.batch[start..end] {
            let record = decoded
                .records
                .get(route.locator.record_ordinal as usize)
                .ok_or_else(|| corrupt("point-route record ordinal exceeds its FP32 page"))?;
            if route.locator.partition_ordinal != record.key.partition_ordinal
                || route.key.tenant != record.key.tenant
                || route.key.resource_id != record.key.resource_id
            {
                return Err(corrupt(
                    "point-route key or partition does not identify its FP32 record",
                ));
            }
        }
        self.report.checked_routes = self
            .report
            .checked_routes
            .checked_add((end - start) as u64)
            .ok_or_else(|| limit("point-route checked count overflows"))?;
        self.report.fp32_page_reads = self
            .report
            .fp32_page_reads
            .checked_add(1)
            .ok_or_else(|| limit("point-route page read count overflows"))?;
        self.report.fp32_page_bytes = self
            .report
            .fp32_page_bytes
            .checked_add(locator.fp32_page_bytes as u64)
            .ok_or_else(|| limit("point-route page read bytes overflow"))?;
        Ok(())
    }
}
