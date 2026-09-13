use std::mem::size_of;

use cognivium_common::Result;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::{ArtifactRetentionCandidate, RetentionDependency};

use crate::build::{RetentionGenerationBuildConfig, RetentionTableBuildConfig};
use crate::format::{
    DataPageLocator, MAX_KEY_BYTES, MAX_STRING_BYTES, RetentionRecord, RouteEntry,
};

use super::config::{PagedRetentionProviderConfig, limit};

const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();
const RECORD_STRING_ALLOCATIONS: usize = 3;
const PROVIDER_FIXED_OWNERSHIP: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagedRetentionMemoryPlan {
    pub retained_bytes: u64,
    pub open_peak_bytes: u64,
    pub operation_peak_bytes: u64,
    pub due_operation_peak_bytes: u64,
    pub dependency_operation_peak_bytes: u64,
    pub verify_operation_peak_bytes: u64,
    pub(super) open_owned_peak_bytes: usize,
    pub(super) retained_owned_bytes: usize,
    pub(super) due_owned_peak_bytes: usize,
    pub(super) dependency_owned_peak_bytes: usize,
    pub(super) verify_owned_peak_bytes: usize,
}

pub fn plan_paged_retention_memory(
    config: PagedRetentionProviderConfig,
    codecs: &PageCodecRuntime,
) -> Result<PagedRetentionMemoryPlan> {
    config.validate()?;
    let tables = tables(config.generation);
    let retained_owned_bytes = add(
        sum_tables(tables, root_owned_bound)?,
        PROVIDER_FIXED_OWNERSHIP,
        "provider fixed ownership",
    )?;
    let maximum_node_bytes = tables
        .iter()
        .map(|table| table.tree.node_limits.maximum_node_bytes)
        .max()
        .ok_or_else(|| limit("paged retention generation has no tables"))?;
    let open_owned_peak_bytes = add(
        retained_owned_bytes,
        add(maximum_node_bytes, 256, "open header transition")?,
        "open owned peak",
    )?;
    let open_codec_bytes = codec_bytes_for(&tables, codecs)?;

    let range_owned = tables.iter().try_fold(0_usize, |maximum, table| {
        Ok::<_, cognivium_common::StableError>(
            maximum.max(range_owned_bound(*table, config.queries.range)?),
        )
    })?;
    let verify_range_owned = tables.iter().try_fold(0_usize, |maximum, table| {
        Ok::<_, cognivium_common::StableError>(maximum.max(range_owned_bound(
            *table,
            config.verification.relationships.range,
        )?))
    })?;
    let due_results = result_bound::<ArtifactRetentionCandidate>(
        config.queries.maximum_due_results,
        3,
        "due result",
    )?;
    let due_owned_peak_bytes = add(range_owned, due_results, "due operation")?;
    let dependency_results = result_bound::<RetentionDependency>(
        config.queries.maximum_dependencies,
        3,
        "dependency result",
    )?;
    let dependency_owned_peak_bytes = add(
        range_owned,
        mul(dependency_results, 2, "dependency validation copy")?,
        "dependency operation",
    )?;

    let relationship_roots = mul(retained_owned_bytes, 2, "verification root transition")?;
    let level_proofs = tables.iter().try_fold(0_usize, |maximum, table| {
        let levels = mul(
            usize::from(table.tree.maximum_levels),
            add(
                size_of::<usize>() * 12,
                mul(MAX_KEY_BYTES, 2, "level fence keys")?,
                "level proof",
            )?,
            "level proof directory",
        )?;
        Ok::<_, cognivium_common::StableError>(maximum.max(levels))
    })?;
    let verify_owned_peak_bytes = add(
        add(
            relationship_roots,
            verify_range_owned,
            "verification relationship readers",
        )?,
        level_proofs,
        "verification operation",
    )?;

    let due_codec = codec_bytes_for(&[config.generation.schedule], codecs)?;
    let dependency_codec = codec_bytes_for(
        &[
            config.generation.chunk,
            config.generation.evidence,
            config.generation.claim,
        ],
        codecs,
    )?;
    let verify_codec = codec_bytes_for(&tables, codecs)?;
    let verify_external = add(
        verify_codec,
        config.verification.artifact_hash_buffer_bytes,
        "verification codec and hash memory",
    )?;
    let due_operation_peak_bytes = add(due_owned_peak_bytes, due_codec, "due aggregate memory")?;
    let dependency_operation_peak_bytes = add(
        dependency_owned_peak_bytes,
        dependency_codec,
        "dependency aggregate memory",
    )?;
    let verify_operation_peak_bytes = add(
        verify_owned_peak_bytes,
        verify_external,
        "verification aggregate memory",
    )?;
    let operation_peak = [
        due_operation_peak_bytes,
        dependency_operation_peak_bytes,
        verify_operation_peak_bytes,
    ]
    .into_iter()
    .max()
    .ok_or_else(|| limit("paged retention operation plan is empty"))?;

    Ok(PagedRetentionMemoryPlan {
        retained_bytes: to_u64(retained_owned_bytes, "retained memory")?,
        open_peak_bytes: to_u64(
            add(
                open_owned_peak_bytes,
                open_codec_bytes,
                "open aggregate memory",
            )?,
            "open peak memory",
        )?,
        operation_peak_bytes: to_u64(operation_peak, "operation peak memory")?,
        due_operation_peak_bytes: to_u64(due_operation_peak_bytes, "due operation memory")?,
        dependency_operation_peak_bytes: to_u64(
            dependency_operation_peak_bytes,
            "dependency operation memory",
        )?,
        verify_operation_peak_bytes: to_u64(
            verify_operation_peak_bytes,
            "verification operation memory",
        )?,
        open_owned_peak_bytes,
        retained_owned_bytes,
        due_owned_peak_bytes,
        dependency_owned_peak_bytes,
        verify_owned_peak_bytes,
    })
}

fn range_owned_bound(
    table: RetentionTableBuildConfig,
    range: crate::query::RetentionRangeLimits,
) -> Result<usize> {
    let pages = usize::from(range.maximum_coalesced_pages);
    let declared_records = mul(
        pages,
        table.data.page_limits.maximum_records,
        "coalesced record count",
    )?;
    let records = declared_records.min(
        usize::try_from(range.maximum_records)
            .map_err(|_| limit("range record limit exceeds address space"))?,
    );
    let record_directories = mul(
        mul(records, size_of::<RetentionRecord>(), "record directory")?,
        2,
        "record move directory",
    )?;
    let record_allocations = mul(
        mul(records, RECORD_STRING_ALLOCATIONS, "record string count")?,
        ALLOCATION_OVERHEAD,
        "record allocation overhead",
    )?;
    let decoded_ownership = add(
        mul(
            pages,
            table.data.page_limits.maximum_decoded_bytes,
            "decoded page ownership",
        )?,
        table.data.page_limits.maximum_decoded_bytes,
        "active decoded wire",
    )?;
    let locator_entry = add(
        size_of::<DataPageLocator>(),
        add(
            mul(MAX_KEY_BYTES, 2, "locator keys")?,
            mul(ALLOCATION_OVERHEAD, 2, "locator key allocations")?,
            "locator owned keys",
        )?,
        "locator entry",
    )?;
    let locators = mul(pages, locator_entry, "locator directory")?;
    let node = root_owned_bound(&table)?;
    let tree_transition = add(
        mul(node, 2, "tree adjacent decoded nodes")?,
        table.tree.node_limits.maximum_node_bytes,
        "tree encoded transition",
    )?;
    [
        usize::try_from(range.maximum_coalesced_bytes)
            .map_err(|_| limit("coalesced byte limit exceeds address space"))?,
        decoded_ownership,
        record_directories,
        record_allocations,
        locators,
        tree_transition,
        mul(MAX_KEY_BYTES, 2, "range temporary keys")?,
        1024,
    ]
    .into_iter()
    .try_fold(0_usize, |total, value| add(total, value, "range operation"))
}

fn root_owned_bound(table: &RetentionTableBuildConfig) -> Result<usize> {
    let entries = table.tree.node_limits.maximum_entries;
    let entry_directory = mul(entries, size_of::<RouteEntry>(), "root entry directory")?;
    let key_allocations = mul(
        mul(entries, 2, "root key allocations")?,
        ALLOCATION_OVERHEAD,
        "root allocation overhead",
    )?;
    [
        entry_directory,
        table.tree.node_limits.maximum_node_bytes,
        key_allocations,
        ALLOCATION_OVERHEAD,
    ]
    .into_iter()
    .try_fold(0_usize, |total, value| add(total, value, "root ownership"))
}

fn result_bound<T>(count: usize, strings: usize, label: &'static str) -> Result<usize> {
    let inline = mul(count, size_of::<T>(), label)?;
    let heap_per_item = add(
        mul(strings, MAX_STRING_BYTES, "result string bytes")?,
        mul(strings, ALLOCATION_OVERHEAD, "result string allocations")?,
        "result heap item",
    )?;
    add(inline, mul(count, heap_per_item, label)?, label)
}

fn codec_bytes_for(
    tables: &[RetentionTableBuildConfig],
    codecs: &PageCodecRuntime,
) -> Result<usize> {
    tables.iter().try_fold(0_usize, |total, table| {
        add(total, codec_memory(*table, codecs)?, "codec sessions")
    })
}

fn codec_memory(table: RetentionTableBuildConfig, codecs: &PageCodecRuntime) -> Result<usize> {
    codecs
        .codec(table.data.codec)
        .ok_or_else(|| limit("paged retention codec is unavailable"))?
        .decoder_session_memory_bound(table.data.page_limits.maximum_decoded_bytes)
}

fn tables(config: RetentionGenerationBuildConfig) -> [RetentionTableBuildConfig; 4] {
    [config.schedule, config.chunk, config.evidence, config.claim]
}

fn sum_tables(
    tables: [RetentionTableBuildConfig; 4],
    value: impl Fn(&RetentionTableBuildConfig) -> Result<usize>,
) -> Result<usize> {
    tables.iter().try_fold(0_usize, |total, table| {
        add(total, value(table)?, "generation memory")
    })
}

fn add(left: usize, right: usize, label: &'static str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("paged retention {label} overflow")))
}

fn mul(left: usize, right: usize, label: &'static str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| limit(format!("paged retention {label} overflow")))
}

fn to_u64(value: usize, label: &'static str) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit(format!("paged retention {label} exceeds u64")))
}
