use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::segmented_quantization::{
    PreparedSegmentedQuantizedQuery, SegmentedVectorQuantizationModel,
};
use cognivium_types::{ScoredId, TenantId};

use crate::partition_data::PartitionDataExtentReader;
use crate::partition_directory::{PartitionDirectoryKey, PartitionRange};
use crate::topk::StableTopK;

use super::{corrupt, quantized_extent};

#[derive(Debug)]
pub(super) struct CandidateScan {
    pub values: Vec<ScoredId>,
    pub scanned_records: u64,
    pub scanned_pages: usize,
    pub scanned_extents: usize,
    pub scanned_bytes: u64,
}

pub(super) fn scan(
    reader: &PartitionDataExtentReader,
    model: &dyn SegmentedVectorQuantizationModel,
    query: &PreparedSegmentedQuantizedQuery,
    tenant: &TenantId,
    ranges: &[(PartitionDirectoryKey, PartitionRange)],
    candidate_limit: usize,
    budget: &mut ResourceBudget,
) -> Result<CandidateScan> {
    let fixed = model
        .fixed_width_codes()
        .ok_or_else(|| corrupt("partition query model lost its fixed-width code port"))?;
    let mut top = StableTopK::new(candidate_limit);
    let mut scanned_records = 0_u64;
    let mut scanned_pages = 0_usize;
    let mut scanned_extents = 0_usize;
    let mut scanned_bytes = 0_u64;
    for (key, range) in ranges {
        if &key.tenant != tenant {
            return Err(corrupt("partition query range crosses its tenant"));
        }
        let extent = quantized_extent(*range);
        // `scan` reserves the full record work from the shared request budget.
        // The provider receives a same-deadline local budget representing that
        // prepaid work so its mandatory per-code accounting is not charged twice.
        let prepaid = usize::try_from(extent.record_count)
            .map_err(|_| super::limit("partition query range exceeds address space"))?;
        let mut provider_budget = ResourceBudget::new(prepaid, 0, budget.deadline());
        let report = reader.scan(
            tenant,
            key.partition_ordinal,
            extent,
            budget,
            |record, _| {
                let estimate =
                    fixed.estimate_code(query, &record.representation, &mut provider_budget)?;
                top.insert(record.key.resource_id.clone(), -estimate.estimate);
                Ok(())
            },
        )?;
        if provider_budget.remaining_candidates() != 0 {
            return Err(corrupt(
                "partition query provider did not account for every fixed-width code",
            ));
        }
        scanned_records = scanned_records
            .checked_add(report.checked_records)
            .ok_or_else(|| super::limit("partition query scanned record count overflows"))?;
        scanned_pages = scanned_pages
            .checked_add(report.checked_pages as usize)
            .ok_or_else(|| super::limit("partition query scanned page count overflows"))?;
        scanned_extents = scanned_extents
            .checked_add(1)
            .ok_or_else(|| super::limit("partition query scanned extent count overflows"))?;
        scanned_bytes = scanned_bytes
            .checked_add(report.checked_bytes)
            .ok_or_else(|| super::limit("partition query scanned byte count overflows"))?;
    }
    Ok(CandidateScan {
        values: top.finish(),
        scanned_records,
        scanned_pages,
        scanned_extents,
        scanned_bytes,
    })
}
