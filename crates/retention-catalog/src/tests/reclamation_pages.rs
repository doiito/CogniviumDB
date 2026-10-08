use super::*;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};

fn work(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 83, Deadline::unbounded())
}

fn large(mut record: RetentionGenerationRecord) -> RetentionGenerationRecord {
    record.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
    record.descriptor.config_digest = Digest::blake3(&record.provider_config);
    record
}

#[test]
fn retired_failed_and_unbound_origins_page_exact_borrowed_authority() {
    let catalog = RetentionCatalog::default();
    let mut previous = None;
    for generation in 1..=6 {
        catalog
            .publish_ready(large(ready(generation, 10 + generation, 10 + generation)))
            .unwrap();
        if generation % 2 == 0 {
            catalog
                .mark_failed(Generation(generation), "OPEN_IO")
                .unwrap();
        } else {
            catalog
                .activate(
                    Generation(generation),
                    previous,
                    CommitSeq(10 + generation),
                    CommitSeq(10 + generation),
                )
                .unwrap();
            previous = Some(Generation(generation));
        }
    }
    catalog
        .reclaim(&[Generation(1), Generation(3)], CommitSeq(30))
        .unwrap();
    catalog.register(building(7, 17)).unwrap();
    catalog.mark_failed(Generation(7), "BUILD_IO").unwrap();
    catalog
        .discard_failed(
            &[Generation(2), Generation(4), Generation(6), Generation(7)],
            CommitSeq(31),
        )
        .unwrap();
    let pointers = catalog
        .read()
        .unwrap()
        .entries
        .iter()
        .filter_map(|(generation, record)| {
            record
                .artifact
                .as_ref()
                .map(|binding| (*generation, std::ptr::from_ref(&binding.manifest_digest)))
        })
        .collect::<BTreeMap<_, _>>();
    let memory = SharedMemoryBudget::new(2048);
    let filter = RetentionReclamationFilter {
        reclaimed_through: CommitSeq(31),
        excluded_commit: None,
    };
    let mut cursor = None;
    let mut budget = work(10);
    let mut visited = Vec::new();
    let mut examined = 0;
    loop {
        let page = catalog
            .visit_reclamation_page(
                RetentionReclamationPageRequest {
                    after: cursor.as_ref(),
                    filter: &filter,
                    maximum_examined: 2,
                },
                &memory,
                &mut budget,
                |generation, digest| {
                    assert!(std::ptr::eq(digest, pointers[&generation]));
                    visited.push(generation.0);
                    Ok(())
                },
            )
            .unwrap();
        examined += page.examined;
        assert!(page.examined <= 2);
        cursor = page.into_continuation();
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(visited, [1, 2, 3, 4, 6]);
    assert_eq!(examined, 7);
    assert_eq!(budget.remaining_candidates(), 3);
    assert_eq!(budget.remaining_io_bytes(), 83);
    assert_eq!(memory.usage().used, 0);
    assert!(memory.usage().peak < 1024);
    let expected = catalog
        .records()
        .unwrap()
        .into_iter()
        .filter(|record| {
            record.state == RetentionLifecycleState::Reclaimed && record.artifact.is_some()
        })
        .map(|record| record.descriptor.generation.0)
        .collect::<Vec<_>>();
    assert_eq!(visited, expected);
}

#[test]
fn fixed_upper_finishes_under_append_and_changed_context_foreign_busy_refuse() {
    let catalog = RetentionCatalog::default();
    for generation in 1..=3 {
        catalog.publish_ready(ready(generation, 10, 10)).unwrap();
        catalog
            .mark_failed(Generation(generation), "OPEN_IO")
            .unwrap();
    }
    catalog
        .discard_failed(
            &[Generation(1), Generation(2), Generation(3)],
            CommitSeq(20),
        )
        .unwrap();
    let parent = SharedMemoryBudget::new(4096);
    let memory = parent.child(2048);
    let filter = RetentionReclamationFilter {
        reclaimed_through: CommitSeq(20),
        excluded_commit: None,
    };
    let mut budget = work(20);
    let cursor = catalog
        .visit_reclamation_page(
            RetentionReclamationPageRequest {
                after: None,
                filter: &filter,
                maximum_examined: 1,
            },
            &memory,
            &mut budget,
            |_, _| Ok(()),
        )
        .unwrap()
        .into_continuation()
        .unwrap();
    assert_eq!(*cursor.upper(), Generation(3));
    catalog.publish_ready(ready(4, 10, 10)).unwrap();
    let changed = RetentionReclamationFilter {
        excluded_commit: Some(CommitSeq(20)),
        ..filter
    };
    assert_eq!(
        catalog
            .visit_reclamation_page(
                RetentionReclamationPageRequest {
                    after: Some(&cursor),
                    filter: &changed,
                    maximum_examined: 2
                },
                &memory,
                &mut budget,
                |_, _| panic!("changed")
            )
            .unwrap_err()
            .code,
        "CATALOG_SCAN_CURSOR"
    );
    assert_eq!(
        RetentionCatalog::default()
            .visit_reclamation_page(
                RetentionReclamationPageRequest {
                    after: Some(&cursor),
                    filter: &filter,
                    maximum_examined: 2
                },
                &memory,
                &mut budget,
                |_, _| panic!("foreign")
            )
            .unwrap_err()
            .code,
        "CATALOG_SCAN_CURSOR"
    );
    let held = catalog.write().unwrap();
    let error = catalog
        .visit_reclamation_page(
            RetentionReclamationPageRequest {
                after: Some(&cursor),
                filter: &filter,
                maximum_examined: 2,
            },
            &memory,
            &mut budget,
            |_, _| panic!("busy"),
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_CATALOG_BUSY");
    assert!(error.retryable);
    drop(held);
    let mut visited = Vec::new();
    let page = catalog
        .visit_reclamation_page(
            RetentionReclamationPageRequest {
                after: Some(&cursor),
                filter: &filter,
                maximum_examined: 2,
            },
            &memory,
            &mut budget,
            |generation, _| {
                visited.push(generation.0);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(visited, [2, 3]);
    assert!(page.continuation().is_none());
    drop(cursor);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn head_and_fresh_filter_zero_matches_still_advance_and_parent_fee_is_original() {
    let catalog = RetentionCatalog::default();
    for generation in 1..=3 {
        catalog.publish_ready(ready(generation, 10, 10)).unwrap();
        catalog
            .mark_failed(Generation(generation), "OPEN_IO")
            .unwrap();
    }
    catalog
        .discard_failed(
            &[Generation(1), Generation(2), Generation(3)],
            CommitSeq(20),
        )
        .unwrap();
    let memory = SharedMemoryBudget::new(2048);
    let mut budget = work(10);
    for filter in [
        RetentionReclamationFilter {
            reclaimed_through: CommitSeq(19),
            excluded_commit: None,
        },
        RetentionReclamationFilter {
            reclaimed_through: CommitSeq(20),
            excluded_commit: Some(CommitSeq(20)),
        },
    ] {
        let page = catalog
            .visit_reclamation_page(
                RetentionReclamationPageRequest {
                    after: None,
                    filter: &filter,
                    maximum_examined: 2,
                },
                &memory,
                &mut budget,
                |_, _| panic!("filtered"),
            )
            .unwrap();
        assert_eq!((page.examined, page.matched), (2, 0));
        assert!(page.continuation().is_some());
    }
    assert_eq!(memory.usage().used, 0);
    let parent = SharedMemoryBudget::new(1);
    let child = parent.child(2048);
    let filter = RetentionReclamationFilter {
        reclaimed_through: CommitSeq(20),
        excluded_commit: None,
    };
    assert_eq!(
        catalog
            .visit_reclamation_page(
                RetentionReclamationPageRequest {
                    after: None,
                    filter: &filter,
                    maximum_examined: 1
                },
                &child,
                &mut budget,
                |_, _| panic!("unpaid")
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
}
