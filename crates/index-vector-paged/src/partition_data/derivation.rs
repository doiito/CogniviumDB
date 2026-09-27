use std::fmt::Debug;

use cognivium_common::Result;

use crate::point_route::{PointLocator, PointRouteKey, PointRoutePipelineShape, PointRouteRecord};

use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataBuildPlan, PartitionDataObservationSummary,
    PartitionDataPageObservation, PartitionDataPageObserver, PartitionDataRepresentation, contract,
    corrupt,
};

/// Push-based boundary used by the final FP32 writer. Production sinks may
/// spool into governed storage; they must not assume records arrive in point
/// route key order.
pub trait PointRouteDerivationSink: Debug {
    fn push(&mut self, record: PointRouteRecord) -> Result<()>;
    fn finish(&mut self, shape: PointRoutePipelineShape) -> Result<()>;
}

/// Converts exact final FP32 page observations into point-route records
/// without retaining page records or vector payloads.
#[derive(Debug)]
pub struct Fp32PointRouteObserver<'a> {
    sink: &'a mut dyn PointRouteDerivationSink,
    plan: PartitionDataBuildPlan,
    shape: PointRoutePipelineShape,
    next_page_offset: u64,
    finished: bool,
}

impl<'a> Fp32PointRouteObserver<'a> {
    pub fn new(
        sink: &'a mut dyn PointRouteDerivationSink,
        plan: PartitionDataBuildPlan,
    ) -> Result<Self> {
        plan.config.page.validate()?;
        plan.identity.validate()?;
        if plan.config.page.representation != PartitionDataRepresentation::Fp32Authority
            || plan.identity.page != plan.config.page
            || plan.shape.record_count != plan.summary.record_count
            || plan.shape.page_count != plan.summary.page_count
            || plan.final_bytes != plan.summary.file_bytes
        {
            return Err(contract(
                "point-route observer requires a canonical FP32 data plan",
            ));
        }
        Ok(Self {
            sink,
            plan,
            shape: PointRoutePipelineShape::default(),
            next_page_offset: PARTITION_DATA_FILE_HEADER_BYTES as u64,
            finished: false,
        })
    }

    pub const fn shape(&self) -> PointRoutePipelineShape {
        self.shape
    }
}

impl PartitionDataPageObserver for Fp32PointRouteObserver<'_> {
    fn observe_page(&mut self, observation: PartitionDataPageObservation<'_>) -> Result<()> {
        if self.finished {
            return Err(contract("point-route observer was already finished"));
        }
        let observation = observation.validate()?;
        if observation.identity != self.plan.config.page
            || observation.summary.page_offset != self.next_page_offset
            || observation.summary.first_record_ordinal != self.shape.record_count
        {
            return Err(corrupt(
                "point-route observation disagrees with the FP32 plan or page chain",
            ));
        }
        for (ordinal, record) in observation.records.iter().enumerate() {
            let derived = derive_point_route_record(
                record,
                observation.summary,
                ordinal,
                self.plan.final_bytes,
            )?;
            self.shape.observe(&derived)?;
            self.sink.push(derived)?;
        }
        self.next_page_offset = observation.summary.next_page_offset;
        Ok(())
    }

    fn finish(&mut self, summary: PartitionDataObservationSummary) -> Result<()> {
        if self.finished {
            return Err(contract("point-route observer cannot finish twice"));
        }
        self.finished = true;
        if summary.record_count != self.plan.shape.record_count
            || summary.page_count != self.plan.shape.page_count
            || summary.tenant_count != self.plan.shape.tenant_count
            || summary.nonempty_partition_count != self.plan.shape.nonempty_partition_count
            || summary.page_region_bytes != self.plan.shape.page_region_bytes
            || summary.locality_layout_digest != self.plan.identity.locality_layout_digest
            || summary.pages_digest != self.plan.summary.pages_digest
            || self.next_page_offset != self.plan.final_bytes
            || self.shape.record_count != summary.record_count
        {
            return Err(corrupt(
                "point-route derivation disagrees with the completed FP32 data file",
            ));
        }
        self.sink.finish(self.shape)
    }
}

pub(super) fn derive_point_route_record(
    record: &super::PartitionDataRecord,
    page: super::PartitionDataPageSummary,
    ordinal: usize,
    fp32_file_bytes: u64,
) -> Result<PointRouteRecord> {
    let locator = PointLocator {
        partition_ordinal: record.key.partition_ordinal,
        fp32_page_offset: page.page_offset,
        fp32_page_bytes: page.page_bytes,
        record_ordinal: u32::try_from(ordinal)
            .map_err(|_| corrupt("point-route page ordinal exceeds u32"))?,
        page_header_crc32: page.header_crc32,
    }
    .validate(PARTITION_DATA_FILE_HEADER_BYTES as u64, fp32_file_bytes)?;
    Ok(PointRouteRecord {
        key: PointRouteKey::new(record.key.tenant.clone(), record.key.resource_id.clone()),
        locator,
    })
}
