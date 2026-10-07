use std::sync::{Arc, mpsc};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};

use super::*;

#[test]
fn busy_page_admission_does_not_wait_consume_work_or_allocate_output() {
    let catalog = Arc::new(RetentionCatalog::default());
    catalog.register(building(1, 10)).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let writer = catalog.state.write().unwrap();
    let reader = catalog.clone();
    let reader_memory = memory.clone();
    let (send, receive) = mpsc::sync_channel(1);
    let thread = std::thread::spawn(move || {
        let mut work = ResourceBudget::new(1, 0, Deadline::unbounded());
        let result = reader.page(
            RetentionCatalogPageRequest::default(),
            &reader_memory,
            &mut work,
        );
        send.send((result, work.remaining_candidates())).unwrap();
    });
    // Always release the writer before checking the result or joining. Even a
    // regressed blocking reader can complete and does not hang the test suite.
    let observed = receive.recv_timeout(Duration::from_secs(5));
    drop(writer);
    thread.join().unwrap();
    let (result, remaining) = observed.expect("page waited on a busy catalog");
    let error = result.unwrap_err();
    assert_eq!(error.code, "RETENTION_CATALOG_BUSY");
    assert!(error.retryable);
    assert_eq!(remaining, 1);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(memory.usage().peak, 0);
}

#[test]
fn poisoned_page_admission_is_not_retryable_busy_and_does_not_allocate() {
    let catalog = Arc::new(RetentionCatalog::default());
    let writer = catalog.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = writer.state.write().unwrap();
            panic!("poison catalog");
        })
        .join()
        .is_err()
    );
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut work = ResourceBudget::new(1, 0, Deadline::unbounded());
    let error = catalog
        .page(RetentionCatalogPageRequest::default(), &memory, &mut work)
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_CATALOG_POISONED");
    assert!(!error.retryable);
    assert_eq!(work.remaining_candidates(), 1);
    assert_eq!(memory.usage().peak, 0);
}

fn mixed_catalog() -> RetentionCatalog {
    let catalog = RetentionCatalog::default();
    let mut active = None;
    for generation in 1..=96 {
        let target = generation * 4 + 1;
        match generation % 6 {
            0 => catalog.register(building(generation, target)).unwrap(),
            1 => {
                catalog.register(building(generation, target)).unwrap();
                catalog
                    .mark_failed(Generation(generation), "BUILD_FAILED")
                    .unwrap();
            }
            2 => catalog
                .publish_ready(ready(generation, target, target))
                .unwrap(),
            3 => {
                catalog
                    .publish_ready(ready(generation, target, target))
                    .unwrap();
                catalog
                    .mark_failed(Generation(generation), "OPEN_FAILED")
                    .unwrap();
            }
            4 => {
                catalog
                    .publish_ready(ready(generation, target, target))
                    .unwrap();
                catalog
                    .activate(
                        Generation(generation),
                        active,
                        CommitSeq(target + 1),
                        CommitSeq(target + 1),
                    )
                    .unwrap();
                active = Some(Generation(generation));
            }
            _ => {
                catalog.register(building(generation, target)).unwrap();
                let ready = ready(generation, target, target);
                catalog
                    .mark_ready(
                        Generation(generation),
                        ready.watermark,
                        ready.artifact.unwrap(),
                    )
                    .unwrap();
            }
        }
    }
    let retired = catalog
        .records()
        .unwrap()
        .into_iter()
        .filter(|record| record.state == RetentionLifecycleState::Retired)
        .take(5)
        .map(|record| record.descriptor.generation)
        .collect::<Vec<_>>();
    assert_eq!(retired.len(), 5);
    catalog.reclaim(&retired, CommitSeq(10_000)).unwrap();
    catalog
}

#[test]
fn all_filter_and_budget_shapes_match_full_inventory_without_missing_or_duplicate_rows() {
    let catalog = mixed_catalog();
    let records = catalog.records().unwrap();
    let states = [
        RetentionLifecycleState::Building,
        RetentionLifecycleState::Ready,
        RetentionLifecycleState::Active,
        RetentionLifecycleState::Retired,
        RetentionLifecycleState::Reclaimed,
        RetentionLifecycleState::Failed,
    ];
    for state in states {
        assert!(records.iter().any(|record| record.state == state));
    }
    let memory = SharedMemoryBudget::new(256 * 1024);
    let revision = catalog.summary().unwrap().revision;
    let mut cases = 0;
    for filter in std::iter::once(None).chain(states.into_iter().map(Some)) {
        let expected = records
            .iter()
            .filter(|record| filter.is_none_or(|filter| filter == record.state))
            .map(|record| record.descriptor.generation.0)
            .collect::<Vec<_>>();
        for limit in [1, 3, 7, 64] {
            for maximum_examined in [1, 2, 5, 16] {
                for encoded_rows in [1, 2, 6] {
                    let maximum_encoded_bytes =
                        1 + encoded_rows * (RETENTION_ROW_JSON_UPPER_BYTES + 1);
                    let mut cursor = None;
                    let mut actual = Vec::new();
                    let mut examined = 0;
                    let mut pages = 0;
                    let mut work = ResourceBudget::new(records.len(), 0, Deadline::unbounded());
                    loop {
                        let page = catalog
                            .page(
                                RetentionCatalogPageRequest {
                                    after: cursor.as_ref(),
                                    state: filter,
                                    limit,
                                    maximum_examined,
                                    maximum_encoded_bytes,
                                },
                                &memory,
                                &mut work,
                            )
                            .unwrap();
                        assert_eq!(page.revision(), revision);
                        assert!(page.examined() > 0 && page.examined() <= maximum_examined);
                        assert!(page.rows().len() <= limit);
                        assert!(page.encoded_rows_upper_bound() <= maximum_encoded_bytes);
                        assert!(
                            serde_json::to_vec(page.rows()).unwrap().len()
                                <= page.encoded_rows_upper_bound()
                        );
                        for row in page.rows() {
                            let record = &records[(row.generation - 1) as usize];
                            assert_eq!(row.state, record.state);
                            assert_eq!(
                                (row.target_seq, row.base_seq, row.delta_seq),
                                (
                                    record.target_seq.0,
                                    record.watermark.base_seq.0,
                                    record.watermark.delta_seq.0
                                )
                            );
                            assert_eq!(
                                row.artifact_bytes,
                                record
                                    .artifact
                                    .as_ref()
                                    .map(|artifact| artifact.total_bytes)
                            );
                            assert_eq!(row.activated_at, record.activated_at.map(|seq| seq.0));
                            assert_eq!(row.retired_at, record.retired_at.map(|seq| seq.0));
                            assert_eq!(row.reclaimed_at, record.reclaimed_at.map(|seq| seq.0));
                            assert_eq!(row.has_failure, record.failure_code.is_some());
                            actual.push(row.generation);
                        }
                        examined += page.examined();
                        cursor = page.continuation().cloned();
                        drop(page);
                        assert_eq!(memory.usage().used, 0);
                        pages += 1;
                        assert!(pages <= records.len(), "cursor failed to make progress");
                        if cursor.is_none() {
                            break;
                        }
                    }
                    assert_eq!(actual, expected);
                    assert_eq!(examined, records.len());
                    assert_eq!(work.remaining_candidates(), 0);
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 336);
}
