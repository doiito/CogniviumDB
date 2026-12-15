//! An older physical prefix with a newer label WAL tail must be validated and
//! migrated before historical identity points can be consumed. No RAM ID map.
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn migrate(
    config: &DatabaseConfig,
    wal: &Wal,
    storage: &LocalStorage,
    head: u64,
    runtime: &ProjectionMigrationRuntime,
    replay_memory: &memory_consolidation_memory::MemoryConsolidationMemory,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    resources: HistoryResources<'_>,
) -> Result<()> {
    let deadline = runtime.deadline();
    let expected = wal.snapshot();
    let mut source = authority::AuthorityProjectionSourceDigest::empty();
    let mut prefix_source = authority::AuthorityProjectionSourceDigest::empty();
    let mut full_shape = authority::MigrationEventShape::default();
    let mut prefix_shape = authority::MigrationEventShape::default();
    {
        let mut validated = State::for_retention_recovery(
            catalog_memory,
            config.retention_catalog_limits,
            config.history_directory_limit(),
            config.hook_trust_roots.clone(),
            config.hook_trust_snapshot.clone(),
        )?;
        visit_validated_records(config, &expected, resources, |record| {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            source.append_record(&record)?;
            full_shape.observe(&record)?;
            if record.commit_seq() <= head {
                prefix_source.append_record(&record)?;
                prefix_shape.observe(&record)?;
            }
            apply_durable_record_with_replay_memory(&mut validated, record, Some(replay_memory))
        })?;
        validated.finish_retention_recovery(config.retention_catalog_limits)?;
    }
    let mut visit_full = |sink: &mut dyn FnMut(DurableRecord) -> Result<()>| {
        visit_validated_records(config, &expected, resources, sink)
    };
    // Sorting identity assertions validates all future label targets against
    // their actual latest kind predecessor before any prefix publication.
    authority::validate_migration_history(
        source.head(),
        runtime,
        full_shape.source_shape(),
        source.digest(),
        &mut visit_full,
        deadline,
    )?;
    let mut visit_prefix = |sink: &mut dyn FnMut(DurableRecord) -> Result<()>| {
        visit_validated_records(config, &expected, resources, |record| {
            if record.commit_seq() <= head {
                sink(record)
            } else {
                Ok(())
            }
        })
    };
    authority::migrate_at_deadline(
        storage,
        head,
        runtime,
        prefix_shape.source_shape(),
        prefix_source.digest(),
        &mut visit_prefix,
        deadline,
    )
}
