use cognivium_common::Result;
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use crate::partition_data::{
    PartitionDataBuildPlan, PartitionDataRangeCursor, PartitionDataReadPlan,
    PartitionDataVerificationReport,
};
use crate::partition_directory::{PartitionDirectoryKey, PartitionDirectoryRecord, PartitionRange};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PairedPartitionRangeVerification {
    pub fp32: PartitionDataVerificationReport,
    pub quantized: PartitionDataVerificationReport,
    pub partition_count: u64,
    pub record_count: u64,
}

pub trait PartitionDirectoryRecordSource: std::fmt::Debug {
    fn next_record(&mut self) -> Result<Option<PartitionDirectoryRecord>>;
}

#[derive(Debug)]
pub struct PairedPartitionRangeSource {
    fp32: PartitionDataRangeCursor,
    quantized: PartitionDataRangeCursor,
    partition_count: u64,
    record_count: u64,
    verification: Option<PairedPartitionRangeVerification>,
}

impl PairedPartitionRangeSource {
    pub fn open(
        fp32: std::sync::Arc<dyn ArtifactByteSource>,
        fp32_plan: PartitionDataBuildPlan,
        quantized: std::sync::Arc<dyn ArtifactByteSource>,
        quantized_plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        Ok(Self {
            fp32: PartitionDataRangeCursor::open(fp32, fp32_plan, codecs.clone())?,
            quantized: PartitionDataRangeCursor::open(quantized, quantized_plan, codecs)?,
            partition_count: 0,
            record_count: 0,
            verification: None,
        })
    }

    pub fn open_self_describing(
        fp32: std::sync::Arc<dyn ArtifactByteSource>,
        quantized: std::sync::Arc<dyn ArtifactByteSource>,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        Ok(Self {
            fp32: PartitionDataRangeCursor::open_self_describing(fp32, codecs.clone())?,
            quantized: PartitionDataRangeCursor::open_self_describing(quantized, codecs)?,
            partition_count: 0,
            record_count: 0,
            verification: None,
        })
    }

    pub fn open_read_plans(
        fp32: std::sync::Arc<dyn ArtifactByteSource>,
        fp32_plan: PartitionDataReadPlan,
        quantized: std::sync::Arc<dyn ArtifactByteSource>,
        quantized_plan: PartitionDataReadPlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        Ok(Self {
            fp32: PartitionDataRangeCursor::from_read_plan(fp32, fp32_plan, codecs.clone(), None)?,
            quantized: PartitionDataRangeCursor::from_read_plan(
                quantized,
                quantized_plan,
                codecs,
                None,
            )?,
            partition_count: 0,
            record_count: 0,
            verification: None,
        })
    }

    pub fn verification(&self) -> Result<PairedPartitionRangeVerification> {
        self.verification
            .ok_or_else(|| super::corrupt("paired partition range source is not exhausted"))
    }

    pub fn next_record_with(
        &mut self,
        fp32_visitor: &mut dyn FnMut(&crate::partition_data::PartitionDataRecord) -> Result<()>,
    ) -> Result<Option<PartitionDirectoryRecord>> {
        if self.verification.is_some() {
            return Ok(None);
        }
        let fp32 = self.fp32.next_range_with(fp32_visitor)?;
        let quantized = self.quantized.next_range()?;
        self.join_ranges(fp32, quantized)
    }

    fn join_ranges(
        &mut self,
        fp32: Option<crate::partition_data::PartitionDataPhysicalRange>,
        quantized: Option<crate::partition_data::PartitionDataPhysicalRange>,
    ) -> Result<Option<PartitionDirectoryRecord>> {
        match (fp32, quantized) {
            (Some(fp32), Some(quantized)) => {
                if fp32.tenant != quantized.tenant
                    || fp32.partition_ordinal != quantized.partition_ordinal
                    || fp32.record_count != quantized.record_count
                {
                    return Err(super::corrupt(
                        "FP32 and quantized physical partition ranges disagree",
                    ));
                }
                self.partition_count = self
                    .partition_count
                    .checked_add(1)
                    .ok_or_else(|| super::limit("paired partition count overflows"))?;
                self.record_count = self
                    .record_count
                    .checked_add(fp32.record_count)
                    .ok_or_else(|| super::limit("paired partition record count overflows"))?;
                Ok(Some(PartitionDirectoryRecord {
                    key: PartitionDirectoryKey::new(fp32.tenant, fp32.partition_ordinal),
                    range: PartitionRange {
                        record_count: fp32.record_count,
                        fp32_offset: fp32.data_offset,
                        fp32_bytes: fp32.data_bytes,
                        fp32_page_count: fp32.page_count,
                        fp32_first_page_crc32: fp32.first_page_crc32,
                        quant_offset: quantized.data_offset,
                        quant_bytes: quantized.data_bytes,
                        quant_page_count: quantized.page_count,
                        quant_first_page_crc32: quantized.first_page_crc32,
                    },
                }))
            }
            (None, None) => {
                let fp32 = self.fp32.report()?;
                let quantized = self.quantized.report()?;
                if fp32.checked_records != quantized.checked_records
                    || fp32.checked_records != self.record_count
                {
                    return Err(super::corrupt(
                        "paired partition range totals disagree after exhaustion",
                    ));
                }
                self.verification = Some(PairedPartitionRangeVerification {
                    fp32,
                    quantized,
                    partition_count: self.partition_count,
                    record_count: self.record_count,
                });
                Ok(None)
            }
            _ => Err(super::corrupt(
                "FP32 and quantized partition range streams have different lengths",
            )),
        }
    }
}

impl PartitionDirectoryRecordSource for PairedPartitionRangeSource {
    fn next_record(&mut self) -> Result<Option<PartitionDirectoryRecord>> {
        let fp32 = self.fp32.next_range()?;
        let quantized = self.quantized.next_range()?;
        self.join_ranges(fp32, quantized)
    }
}
