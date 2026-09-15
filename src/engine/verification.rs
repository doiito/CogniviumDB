use std::sync::Arc;

use cognivium_index_api::{IndexScrubReport, MutableIndex};

use super::*;

#[derive(Debug, Serialize)]
pub struct IndexScrubVerification {
    pub index_id: IndexId,
    pub generation: Generation,
    pub provider: ProviderId,
    pub integrity: IndexScrubReport,
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub valid: bool,
    pub transaction_count: usize,
    pub commit_seq: u64,
    pub claims: usize,
    pub evidence: usize,
    pub index_scrubs: Vec<IndexScrubVerification>,
    pub index_checked_files: u64,
    pub index_checked_entries: u64,
    pub index_checked_pages: u64,
    pub index_checked_bytes: u64,
}

#[derive(Debug, Default)]
pub(super) struct IndexScrubAggregate {
    pub(super) indexes: Vec<IndexScrubVerification>,
    pub(super) checked_files: u64,
    pub(super) checked_entries: u64,
    pub(super) checked_pages: u64,
    pub(super) checked_bytes: u64,
}

pub(super) fn validate_config(config: &DatabaseConfig) -> Result<()> {
    if config.index_scrub_io_budget_bytes == 0
        || !(1..=MAX_INDEX_SCRUB_TIMEOUT_MILLIS).contains(&config.index_scrub_timeout_millis)
    {
        return Err(Error::InvalidInput(
            "index scrub I/O budget or timeout is outside its supported range".into(),
        ));
    }
    Ok(())
}

pub(super) fn scrub_active_indexes(database: &Database) -> Result<IndexScrubAggregate> {
    let mut indexes = freeze_active_indexes(database)?;
    indexes.sort_by(|left, right| {
        left.descriptor()
            .id
            .cmp(&right.descriptor().id)
            .then_with(|| {
                left.descriptor()
                    .generation
                    .cmp(&right.descriptor().generation)
            })
    });
    indexes.dedup_by(|left, right| {
        left.descriptor().id == right.descriptor().id
            && left.descriptor().generation == right.descriptor().generation
    });

    let mut budget = ResourceBudget::new(
        usize::MAX,
        database.config.index_scrub_io_budget_bytes,
        Deadline::after(Duration::from_millis(
            database.config.index_scrub_timeout_millis,
        )),
    );
    let _io_scope = IoContext::maintenance().enter().map_err(resource_error)?;
    let mut aggregate = IndexScrubAggregate::default();
    aggregate.indexes.reserve(indexes.len());
    for index in indexes {
        let descriptor = index.descriptor();
        let result = index.scrub(&mut budget).map_err(index_error)?;
        aggregate.checked_files = checked_add(
            aggregate.checked_files,
            u64::from(result.checked_files),
            "file",
        )?;
        aggregate.checked_entries =
            checked_add(aggregate.checked_entries, result.checked_entries, "entry")?;
        aggregate.checked_pages =
            checked_add(aggregate.checked_pages, result.checked_pages, "page")?;
        aggregate.checked_bytes =
            checked_add(aggregate.checked_bytes, result.checked_bytes, "byte")?;
        aggregate.indexes.push(IndexScrubVerification {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
            provider: descriptor.provider.clone(),
            integrity: result,
        });
    }
    Ok(aggregate)
}

fn freeze_active_indexes(database: &Database) -> Result<Vec<Arc<dyn MutableIndex>>> {
    let mut indexes = vec![
        database.claim_index.read().map_err(lock_error)?.clone(),
        database
            .claim_vector_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database
            .claim_graph_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database.resource_index.read().map_err(lock_error)?.clone(),
        database
            .memory_fulltext_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database
            .memory_temporal_index
            .read()
            .map_err(lock_error)?
            .clone(),
    ];
    if let Some(index) = database
        .claim_graph_analytics_index
        .read()
        .map_err(lock_error)?
        .clone()
    {
        indexes.push(index);
    }
    Ok(indexes)
}

fn checked_add(left: u64, right: u64, kind: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corrupt_message(format!("Index scrub checked {kind} count overflow")))
}
