use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};

use super::*;

fn work(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::unbounded())
}

fn populated(count: u64) -> RetentionCatalog {
    let catalog = RetentionCatalog::default();
    for generation in 1..=count {
        catalog.register(building(generation, 10)).unwrap();
    }
    catalog
}

#[test]
fn result_limit_does_not_examine_an_extra_row() {
    let catalog = populated(5);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut budget = work(5);
    let first = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 2,
                ..Default::default()
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(
        first
            .rows()
            .iter()
            .map(|row| row.generation)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(first.examined(), 2);
    assert_eq!(budget.remaining_candidates(), 3);
    let second = catalog
        .page(
            RetentionCatalogPageRequest {
                after: first.continuation(),
                limit: 2,
                ..Default::default()
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(
        second
            .rows()
            .iter()
            .map(|row| row.generation)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    let third = catalog
        .page(
            RetentionCatalogPageRequest {
                after: second.continuation(),
                limit: 2,
                ..Default::default()
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(third.rows()[0].generation, 5);
    assert_eq!(third.examined(), 1);
    assert!(third.continuation().is_none());
    assert_eq!(budget.remaining_candidates(), 0);
}

#[test]
fn filtered_empty_pages_advance_by_examined_position() {
    let catalog = populated(6);
    catalog.mark_failed(Generation(5), "FAILED").unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut budget = work(6);
    let request = RetentionCatalogPageRequest {
        state: Some(RetentionLifecycleState::Failed),
        maximum_examined: 2,
        ..Default::default()
    };
    let first = catalog.page(request, &memory, &mut budget).unwrap();
    assert!(first.rows().is_empty());
    assert_eq!(first.examined(), 2);
    let second = catalog
        .page(
            RetentionCatalogPageRequest {
                after: first.continuation(),
                ..request
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert!(second.rows().is_empty());
    assert_eq!(second.examined(), 2);
    let third = catalog
        .page(
            RetentionCatalogPageRequest {
                after: second.continuation(),
                ..request
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(third.rows().len(), 1);
    assert_eq!(third.rows()[0].generation, 5);
    assert_eq!(third.examined(), 2);
    assert!(third.continuation().is_none());
    assert_eq!(budget.remaining_candidates(), 0);
}

#[test]
fn cursor_rejects_other_catalog_and_filter_before_budget_consumption() {
    let catalog = populated(3);
    let other = populated(3);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let first = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &memory,
            &mut work(1),
        )
        .unwrap();
    let cursor = first.continuation().unwrap().clone();
    drop(first);
    let mut budget = work(4);
    let request = RetentionCatalogPageRequest {
        after: Some(&cursor),
        ..Default::default()
    };
    assert_eq!(
        other.page(request, &memory, &mut budget).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        catalog
            .page(
                RetentionCatalogPageRequest {
                    state: Some(RetentionLifecycleState::Building),
                    ..request
                },
                &memory,
                &mut budget
            )
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(budget.remaining_candidates(), 4);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn cursor_survives_move_and_failed_mutation_but_not_successful_mutation() {
    let catalog = populated(3);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let first = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &memory,
            &mut work(1),
        )
        .unwrap();
    let cursor = first.continuation().unwrap().clone();
    drop(first);
    let moved = Box::new(catalog);
    assert!(moved.register(building(3, 10)).is_err());
    let request = RetentionCatalogPageRequest {
        after: Some(&cursor),
        ..Default::default()
    };
    let page = moved.page(request, &memory, &mut work(3)).unwrap();
    assert_eq!(page.rows()[0].generation, 2);
    drop(page);
    moved.mark_failed(Generation(1), "FAILED").unwrap();
    assert_eq!(
        moved.page(request, &memory, &mut work(3)).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn encoded_array_budget_reduces_capacity_without_skipping_a_row() {
    let catalog = populated(3);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let limit = RETENTION_ROW_JSON_UPPER_BYTES + 2;
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                maximum_encoded_bytes: limit,
                ..Default::default()
            },
            &memory,
            &mut work(3),
        )
        .unwrap();
    assert_eq!(page.rows().len(), 1);
    assert_eq!(page.examined(), 1);
    assert_eq!(page.encoded_rows_upper_bound(), limit);
    assert!(serde_json::to_vec(page.rows()).unwrap().len() <= page.encoded_rows_upper_bound());
    assert!(page.continuation().is_some());
}

#[test]
fn retained_page_owns_parent_and_child_memory_until_drop() {
    let catalog = populated(2);
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let child = parent.child(1024 * 1024);
    let page = catalog
        .page(RetentionCatalogPageRequest::default(), &child, &mut work(2))
        .unwrap();
    assert!(parent.usage().used > 0);
    assert_eq!(parent.usage().used, child.usage().used);
    assert_eq!(page.rows().len(), 2);
    drop(page);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
    let no_capacity = parent.child(0);
    let mut budget = work(2);
    assert_eq!(
        catalog
            .page(
                RetentionCatalogPageRequest::default(),
                &no_capacity,
                &mut budget
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(budget.remaining_candidates(), 2);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn small_catalog_uses_actual_upper_count_and_not_full_default_page_capacity() {
    let catalog = RetentionCatalog::default();
    let mut record = building(1, 10);
    record.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
    record.descriptor.config_digest = Digest::blake3(&record.provider_config);
    catalog.register(record).unwrap();
    let memory = SharedMemoryBudget::new(4_096);
    let page = catalog
        .page(
            RetentionCatalogPageRequest::default(),
            &memory,
            &mut work(1),
        )
        .unwrap();
    assert_eq!(page.rows().len(), 1);
    let charged = memory.usage().used;
    assert!(charged < 4_096);
    drop(page);
    assert_eq!(memory.usage().used, 0);
    let exact = SharedMemoryBudget::new(charged);
    let page = catalog
        .page(RetentionCatalogPageRequest::default(), &exact, &mut work(1))
        .unwrap();
    assert_eq!(exact.usage().used, charged);
    drop(page);
    let short = SharedMemoryBudget::new(charged - 1);
    assert_eq!(
        catalog
            .page(RetentionCatalogPageRequest::default(), &short, &mut work(1))
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(short.usage().used, 0);
}

#[test]
fn work_and_deadline_failures_return_no_page_and_release_memory() {
    let catalog = populated(3);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut short = work(1);
    assert_eq!(
        catalog
            .page(RetentionCatalogPageRequest::default(), &memory, &mut short)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(short.remaining_candidates(), 0);
    assert_eq!(memory.usage().used, 0);
    let mut expired = ResourceBudget::new(3, 0, Deadline::after(std::time::Duration::ZERO));
    assert_eq!(
        catalog
            .page(
                RetentionCatalogPageRequest::default(),
                &memory,
                &mut expired
            )
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(expired.remaining_candidates(), 3);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_limits_fail_before_work_or_memory_admission() {
    let catalog = populated(1);
    let memory = SharedMemoryBudget::new(0);
    let mut budget = work(1);
    let requests = [
        RetentionCatalogPageRequest {
            limit: 0,
            ..Default::default()
        },
        RetentionCatalogPageRequest {
            limit: MAX_RETENTION_PAGE_ROWS + 1,
            ..Default::default()
        },
        RetentionCatalogPageRequest {
            maximum_examined: 0,
            ..Default::default()
        },
        RetentionCatalogPageRequest {
            maximum_examined: MAX_RETENTION_PAGE_EXAMINED + 1,
            ..Default::default()
        },
        RetentionCatalogPageRequest {
            maximum_encoded_bytes: RETENTION_ROW_JSON_UPPER_BYTES + 1,
            ..Default::default()
        },
        RetentionCatalogPageRequest {
            maximum_encoded_bytes: usize::MAX,
            ..Default::default()
        },
    ];
    for request in requests {
        assert_eq!(
            catalog
                .page(request, &memory, &mut budget)
                .unwrap_err()
                .code,
            "RETENTION_CATALOG_PAGE_LIMIT"
        );
    }
    assert_eq!(budget.remaining_candidates(), 1);
    assert_eq!(memory.usage().peak, 0);
}

#[test]
fn maximum_values_and_all_states_fit_the_frozen_json_bound() {
    for state in [
        RetentionLifecycleState::Building,
        RetentionLifecycleState::Ready,
        RetentionLifecycleState::Active,
        RetentionLifecycleState::Retired,
        RetentionLifecycleState::Reclaimed,
        RetentionLifecycleState::Failed,
    ] {
        for optional in [None, Some(u64::MAX)] {
            let row = RetentionGenerationMetadata {
                generation: u64::MAX,
                state,
                target_seq: u64::MAX,
                base_seq: u64::MAX,
                delta_seq: u64::MAX,
                artifact_bytes: optional,
                activated_at: optional,
                retired_at: optional,
                reclaimed_at: optional,
                has_failure: false,
            };
            assert!(serde_json::to_vec(&row).unwrap().len() <= RETENTION_ROW_JSON_UPPER_BYTES);
        }
    }
}

#[test]
fn empty_catalog_returns_complete_page_without_consuming_work() {
    let catalog = RetentionCatalog::default();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let page = catalog
        .page(
            RetentionCatalogPageRequest::default(),
            &memory,
            &mut work(0),
        )
        .unwrap();
    assert!(page.rows().is_empty());
    assert!(page.continuation().is_none());
    assert_eq!(page.examined(), 0);
    assert_eq!(page.revision(), 0);
    assert_eq!(page.encoded_rows_upper_bound(), 2);
}
