use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{Index, IndexIntegrityDepth, IndexScrubReport};

use crate::{PagedVectorIndex, corrupt};

pub(crate) fn scrub(
    index: &PagedVectorIndex,
    budget: &mut ResourceBudget,
) -> Result<IndexScrubReport> {
    index.verify()?;
    let base = index.partitioned_base()?;
    let scratch = usize::try_from(base.scrub_memory(&index.resources)?)
        .map_err(|_| corrupt("partition scrub memory exceeds address space"))?;
    let _memory = index.resources.query_memory.reserve(scratch)?;
    let report = base.scrub(&index.resources, budget)?;
    Ok(IndexScrubReport {
        depth: IndexIntegrityDepth::FullArtifact,
        checked_files: report.artifact.checked_files,
        checked_entries: report.data.record_count,
        checked_pages: report
            .data
            .fp32
            .checked_pages
            .checked_add(report.data.quantized.checked_pages)
            .ok_or_else(|| corrupt("partition scrub page count overflows"))?,
        checked_bytes: report.checked_bytes,
    })
}
