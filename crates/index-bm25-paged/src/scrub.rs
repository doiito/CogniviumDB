use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{Index, IndexIntegrityDepth, IndexScrubReport, scrub_range_artifact};

use crate::binding::EntryBinding;
use crate::{BaseStorage, PagedFullTextIndex, corrupt, memory};

const HASH_BUFFER_BYTES: usize = 256 * 1024;

pub(crate) fn scrub(
    index: &PagedFullTextIndex,
    budget: &mut ResourceBudget,
) -> Result<IndexScrubReport> {
    index.verify()?;
    let BaseStorage::Paged {
        directory,
        data,
        artifact,
    } = &index.base
    else {
        let statistics = index.statistics()?;
        return Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::Structural,
            checked_files: 0,
            checked_entries: statistics.entries,
            checked_pages: 0,
            checked_bytes: 0,
        });
    };

    let _memory = index
        .resources
        .query_memory
        .reserve(memory::scrub_scratch(&index.config)?)?;
    let artifact_report =
        scrub_range_artifact(artifact, budget, HASH_BUFFER_BYTES).map_err(map_artifact_error)?;
    let mut directory_binding = EntryBinding::new();
    let directory_report = directory.scrub(budget, &index.resources.metrics, |entry| {
        directory_binding.push(entry)
    })?;
    let data_report = data.scrub(
        budget,
        &index.resources.page_codecs,
        &index.resources.metrics,
        index.base_watermark.base_seq,
    )?;
    if directory_binding != data_report.binding
        || directory_binding.count() != directory_report.checked_entries
        || data_report.document_count != data.document_count()
        || data_report.term_count != data.term_count()
        || checked_entry_count(
            data_report.document_count,
            data_report.term_count,
            data_report.tenant_count,
        )? != directory.entry_count()
        || data_report.document_count != index.base_document_count
    {
        return Err(corrupt(
            "full-text directory and data semantic bindings disagree",
        ));
    }
    let checked_bytes = artifact_report
        .checked_bytes
        .checked_add(directory_report.checked_bytes)
        .and_then(|bytes| bytes.checked_add(data_report.checked_bytes))
        .ok_or_else(|| corrupt("full-text scrub checked byte count overflows"))?;
    Ok(IndexScrubReport {
        depth: IndexIntegrityDepth::FullArtifact,
        checked_files: artifact_report.checked_files,
        checked_entries: data_report.document_count,
        checked_pages: data_report.checked_pages,
        checked_bytes,
    })
}

fn checked_entry_count(documents: u64, terms: u64, tenants: u64) -> Result<u64> {
    documents
        .checked_add(terms)
        .and_then(|count| count.checked_add(tenants))
        .ok_or_else(|| corrupt("full-text scrub entry count overflows"))
}

fn map_artifact_error(error: cognivium_common::StableError) -> cognivium_common::StableError {
    if error.code == "ARTIFACT_SCRUB_CORRUPT" {
        corrupt(error.message)
    } else {
        error
    }
}
