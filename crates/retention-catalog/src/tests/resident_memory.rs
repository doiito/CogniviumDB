use super::*;

#[test]
fn borrowed_prepared_target_validation_keeps_original_fee_and_rejects_foreign_revision() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let other = RetentionCatalog::with_memory(&parent).unwrap();
    let prepared = catalog.prepare_register(&building(1, 10)).unwrap();
    let used = parent.usage().used;
    let held = parent.reserve(parent.available_bytes()).unwrap();
    catalog.validate_prepared(&prepared).unwrap();
    assert_eq!(
        other.validate_prepared(&prepared).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert_eq!(parent.available_bytes(), 0);
    drop(held);
    assert_eq!(parent.usage().used, used);
    catalog.register(building(2, 10)).unwrap();
    let after = parent.usage().used;
    assert_eq!(
        catalog.validate_prepared(&prepared).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert!(prepared.matches_register(&building(1, 10)));
    assert_eq!(parent.usage().used, after);
    drop(prepared);
    assert!(parent.usage().used < after);
    assert!(catalog.get(Generation(1)).unwrap().is_none());
}
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};

fn base_charge() -> usize {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let base = catalog.memory_usage().used;
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
    base
}

#[test]
fn exact_capacity_charge_and_one_byte_short_reject_without_mutation() {
    let mut record = building(1, 10);
    record.provider_config.reserve_exact(4096);
    let charge = memory::record_bytes(&record).unwrap();
    let mut compact = record.clone();
    compact.provider_config.shrink_to_fit();
    assert!(charge >= memory::record_bytes(&compact).unwrap() + 4096);
    for short in [0, 1] {
        let parent = SharedMemoryBudget::new(base_charge() + charge - short);
        let catalog = RetentionCatalog::with_memory(&parent).unwrap();
        let before = catalog.memory_usage().used;
        let result = catalog.prepare_register(&record);
        if short == 1 {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(catalog.summary().unwrap().revision, 0);
            assert!(catalog.records().unwrap().is_empty());
            assert_eq!(parent.usage().used, before);
        } else {
            let prepared = result.unwrap();
            assert!(prepared.matches_register(&record));
            assert!(!prepared.matches_ready(&record));
            assert_eq!(parent.usage().used, before + charge);
            catalog.apply_prepared(prepared).unwrap();
            assert_eq!(parent.usage().used, before + charge);
        }
        drop(catalog);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn prepared_drop_and_foreign_or_stale_apply_refund_without_side_effects() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let base = parent.usage().used;
    drop(catalog.prepare_register(&building(1, 10)).unwrap());
    assert_eq!(parent.usage().used, base);
    let other = RetentionCatalog::with_memory(&parent).unwrap();
    let fee = parent.usage().used;
    assert_eq!(
        other
            .apply_prepared(catalog.prepare_register(&building(1, 10)).unwrap())
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert_eq!(parent.usage().used, fee);
    let stale = catalog.prepare_register(&building(2, 10)).unwrap();
    catalog.register(building(1, 10)).unwrap();
    let after = catalog.memory_usage().used;
    assert_eq!(
        catalog.apply_prepared(stale).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert!(catalog.memory_usage().used < after);
    assert_eq!(catalog.summary().unwrap().revision, 1);
    assert!(catalog.get(Generation(2)).unwrap().is_none());
}

#[test]
fn admitted_apply_never_reacquires_parent_and_prepared_keeps_metadata_alive() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let prepared = catalog.prepare_register(&building(1, 10)).unwrap();
    let held = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    catalog.apply_prepared(prepared).unwrap();
    assert_eq!(catalog.summary().unwrap().revision, 1);
    drop(held);
    let unused = catalog.prepare_register(&building(2, 10)).unwrap();
    drop(catalog);
    assert!(parent.usage().used > base_charge());
    drop(unused);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn replacement_peak_and_terminal_history_remain_charged() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let ready = ready(1, 10, 10);
    let mut initial = ready.clone();
    initial.state = RetentionLifecycleState::Building;
    initial.watermark = RetentionWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(0),
    };
    initial.artifact = None;
    catalog.register(initial).unwrap();
    let before = parent.usage().used;
    let prepared = catalog.prepare_ready(&ready).unwrap();
    assert!(prepared.matches_ready(&ready));
    assert_eq!(
        parent.usage().used,
        before + memory::record_bytes(&ready).unwrap()
    );
    catalog.apply_prepared(prepared).unwrap();
    assert!(parent.usage().used < parent.usage().peak);
    let before = parent.usage().used;
    let prepared = catalog.prepare_failed(Generation(1), "OPEN_IO").unwrap();
    assert!(prepared.matches_failed(Generation(1), "OPEN_IO"));
    assert!(!prepared.matches_failed(Generation(1), "OTHER"));
    assert!(parent.usage().used > before);
    catalog.apply_prepared(prepared).unwrap();
    let failed = parent.usage().used;
    catalog
        .discard_failed(&[Generation(1)], CommitSeq(20))
        .unwrap();
    assert_eq!(parent.usage().used, failed);
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().provider_config,
        ready.provider_config
    );
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn ready_and_failure_denial_preserve_record_and_revision() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    catalog.register(building(1, 10)).unwrap();
    let prior = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    let local = catalog.memory_usage().used;
    let held = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    assert_eq!(
        catalog
            .prepare_failed(Generation(1), "BUILD_IO")
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    let binding = ready(1, 10, 10).artifact.unwrap();
    assert_eq!(
        catalog
            .mark_ready(
                Generation(1),
                RetentionWatermark {
                    base_seq: CommitSeq(10),
                    delta_seq: CommitSeq(10)
                },
                binding
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(catalog.records().unwrap(), prior);
    assert_eq!(catalog.summary().unwrap(), summary);
    assert_eq!(catalog.memory_usage().used, local);
    drop(held);
}

#[test]
fn both_cursor_kinds_hold_original_metadata_after_catalog_drop() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let base = parent.usage().used;
    for generation in 1..=2 {
        catalog.register(building(generation, 10)).unwrap();
    }
    let output = SharedMemoryBudget::new(1024 * 1024);
    let mut work = ResourceBudget::new(4, 0, Deadline::unbounded());
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &output,
            &mut work,
        )
        .unwrap();
    let cursor = page.continuation().unwrap().clone();
    let filter = RetentionReclamationFilter {
        reclaimed_through: CommitSeq(20),
        excluded_commit: None,
    };
    let reclamation = catalog
        .visit_reclamation_page(
            RetentionReclamationPageRequest {
                after: None,
                filter: &filter,
                maximum_examined: 1,
            },
            &output,
            &mut work,
            |_, _| panic!("Building is not reclaimed"),
        )
        .unwrap()
        .into_continuation()
        .unwrap();
    drop(catalog);
    assert_eq!(parent.usage().used, base);
    drop(page);
    drop(cursor);
    assert_eq!(parent.usage().used, base);
    drop(reclamation);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(output.usage().used, 0);
}

#[test]
fn parent_competition_admits_only_one_live_prepared_owner() {
    let record = building(1, 10);
    let parent =
        SharedMemoryBudget::new(2 * base_charge() + memory::record_bytes(&record).unwrap());
    let catalogs = [
        RetentionCatalog::with_memory(&parent).unwrap(),
        RetentionCatalog::with_memory(&parent).unwrap(),
    ];
    let barrier = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let record = &record;
        let barrier = &barrier;
        let handles = catalogs
            .iter()
            .map(|catalog| {
                scope.spawn(move || {
                    let result = catalog.prepare_register(record);
                    barrier.wait();
                    result
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter_map(|result| result.as_ref().err())
            .next()
            .unwrap()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(results);
    drop(catalogs);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn overflow_and_invalid_frozen_identity_never_change_catalog() {
    assert_eq!(
        memory::sum([usize::MAX, 1]).unwrap_err().code,
        "RETENTION_CATALOG_MEMORY_SIZE"
    );
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    let prior = catalog.records().unwrap();
    let before = catalog.memory_usage();
    assert!(catalog.prepare_ready(&ready(1, 10, 10)).is_err());
    assert!(catalog.prepare_failed(Generation(1), "bad code").is_err());
    assert_eq!(catalog.records().unwrap(), prior);
    assert_eq!(catalog.memory_usage().used, before.used);
    assert_eq!(catalog.memory_usage().peak, before.peak);
}
