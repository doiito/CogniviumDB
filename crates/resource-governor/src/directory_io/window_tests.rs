use std::collections::BTreeSet;
use std::time::Duration;

use super::*;
use crate::directory_io::tests::{operation, root};

fn work(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 19, Deadline::unbounded())
}

#[test]
fn mixed_window_sizes_cover_every_entry_once_and_charge_the_eof_probe() {
    let root = root(130);
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let memory = parent.child(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 200, Deadline::unbounded());
    scope
        .run(|| {
            let mut reader =
                GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory)?;
            let mut names = BTreeSet::new();
            let mut consumed = 0;
            let mut windows = 0;
            loop {
                let maximum = [1, 7, 64, 3][windows % 4];
                let mut budget = work(maximum);
                let batch = reader.next_batch_with_budget(maximum, &mut budget)?;
                let used = maximum - budget.remaining_candidates();
                consumed += used;
                windows += 1;
                assert!(used <= maximum);
                assert_eq!(budget.remaining_io_bytes(), 19);
                if let Some(batch) = batch {
                    assert!(batch.entries().len() <= maximum);
                    for entry in batch.entries() {
                        assert!(names.insert(entry.name().to_owned()));
                    }
                } else {
                    break;
                }
            }
            assert_eq!(consumed, 131, "130 entries plus one admitted EOF probe");
            assert_eq!(names.len(), 130);
            assert_eq!(
                names,
                (0..130)
                    .map(|id| OsString::from(format!("file-{id:04}")))
                    .collect()
            );
            let before = scope.receipt()?;
            let mut budget = work(1);
            assert!(reader.next_batch_with_budget(1, &mut budget)?.is_none());
            assert_eq!(budget.remaining_candidates(), 1);
            assert_eq!(scope.receipt()?, before);
            drop(reader);
            assert_eq!(parent.usage().used, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        parent.usage().peak,
        DIRECTORY_HANDLE_MEMORY_BYTES + DIRECTORY_BATCH_MEMORY_BYTES
    );
    assert_eq!(scope.seal().unwrap().completed_read_bytes, 0);
}

#[test]
fn zero_allowance_and_invalid_limits_neither_read_nor_fence_the_cursor() {
    let root = root(2);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    scope
        .run(|| {
            let mut reader =
                GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory)?;
            let before = scope.receipt()?;
            assert_eq!(
                reader
                    .next_batch_with_budget(64, &mut work(0))
                    .unwrap_err()
                    .code,
                "BUDGET_EXCEEDED"
            );
            for limit in [0, 65, usize::MAX] {
                let mut budget = work(1);
                assert_eq!(
                    reader
                        .next_batch_with_budget(limit, &mut budget)
                        .unwrap_err()
                        .code,
                    "DIRECTORY_LIMIT"
                );
                assert_eq!(budget.remaining_candidates(), 1);
            }
            assert_eq!(scope.receipt()?, before);
            let batch = reader.next_batch_with_budget(64, &mut work(3))?.unwrap();
            assert_eq!(batch.entries().len(), 2);
            assert!(reader.finished);
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().metadata_operations, 2);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn depleted_cumulative_budget_does_not_overread_and_a_new_window_resumes() {
    let root = root(65);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    scope
        .run(|| {
            let mut reader =
                GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory)?;
            let mut budget = work(65);
            let first = reader.next_batch_with_budget(64, &mut budget)?.unwrap();
            assert_eq!(first.entries().len(), 64);
            assert_eq!(budget.remaining_candidates(), 1);
            let second = reader.next_batch_with_budget(64, &mut budget)?.unwrap();
            assert_eq!(second.entries().len(), 1);
            assert_eq!(budget.remaining_candidates(), 0);
            assert!(!reader.finished, "no uncharged EOF lookahead");
            let before = scope.receipt()?;
            assert_eq!(
                reader
                    .next_batch_with_budget(64, &mut budget)
                    .unwrap_err()
                    .code,
                "BUDGET_EXCEEDED"
            );
            assert_eq!(scope.receipt()?, before);
            let mut next_window = work(1);
            assert!(
                reader
                    .next_batch_with_budget(64, &mut next_window)?
                    .is_none()
            );
            assert_eq!(next_window.remaining_candidates(), 0);
            assert_eq!(budget.remaining_io_bytes(), 19);
            drop(reader);
            assert_eq!(memory.usage().used, 2 * DIRECTORY_BATCH_MEMORY_BYTES);
            drop((first, second));
            assert_eq!(memory.usage().used, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().metadata_operations, 4);
}

#[test]
fn expired_open_is_rejected_before_memory_and_metadata_admission() {
    let root = root(1);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    let memory = SharedMemoryBudget::new(0);
    assert_eq!(
        scope
            .run(|| GovernedDirectory::open_with_deadline(
                root.path(),
                &governor,
                IoContext::maintenance(),
                &memory,
                Deadline::after(Duration::ZERO)
            ))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(memory.usage().peak, 0);
}

#[test]
fn an_expired_window_is_zero_io_and_cannot_consume_the_next_live_window() {
    let root = root(1);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    scope
        .run(|| {
            let mut reader =
                GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory)?;
            let mut expired = ResourceBudget::new(2, 0, Deadline::after(Duration::ZERO));
            let before = scope.receipt()?;
            assert_eq!(
                reader
                    .next_batch_with_budget(64, &mut expired)
                    .unwrap_err()
                    .code,
                "DEADLINE_EXCEEDED"
            );
            assert_eq!(expired.remaining_candidates(), 2);
            assert_eq!(scope.receipt()?, before);
            assert_eq!(
                reader
                    .next_batch_with_budget(64, &mut work(2))?
                    .unwrap()
                    .entries()
                    .len(),
                1
            );
            assert!(reader.finished);
            let before = scope.receipt()?;
            assert_eq!(
                reader
                    .next_batch_with_budget(64, &mut expired)
                    .unwrap_err()
                    .code,
                "DEADLINE_EXCEEDED"
            );
            assert_eq!(scope.receipt()?, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().metadata_operations, 2);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn a_retained_lifetime_deadline_cannot_be_extended_by_either_batch_api() {
    let root = root(1);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    // This one-second lifetime is a test-local contract, not a product deadline.
    let lifetime = Deadline::after(Duration::from_secs(1));
    let mut reader = scope
        .run(|| {
            GovernedDirectory::open_with_deadline(
                root.path(),
                &governor,
                IoContext::maintenance(),
                &memory,
                lifetime,
            )
        })
        .unwrap();
    while lifetime.check().is_ok() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut later = work(2);
    for result in [
        scope.run(|| reader.next_batch_with_budget(64, &mut later)),
        scope.run(|| reader.next_batch()),
    ] {
        assert_eq!(result.unwrap_err().code, "DEADLINE_EXCEEDED");
    }
    assert_eq!(later.remaining_candidates(), 2);
    assert_eq!(scope.seal().unwrap().metadata_operations, 1);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn a_window_open_deadline_does_not_expire_the_lifecycle_reader() {
    let root = root(1);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    // A fixture-only opening deadline, not an extension of a product deadline.
    let opening = Deadline::after(Duration::from_secs(1));
    let mut reader = scope
        .run(|| {
            GovernedDirectory::open_for_window(
                root.path(),
                &governor,
                IoContext::maintenance(),
                &memory,
                opening,
            )
        })
        .unwrap();
    assert!(reader.deadline.is_none());
    while opening.check().is_ok() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let before = scope.receipt().unwrap();
    let mut expired = ResourceBudget::new(2, 0, opening);
    assert_eq!(
        scope
            .run(|| reader.next_batch_with_budget(64, &mut expired))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(expired.remaining_candidates(), 2);
    assert_eq!(scope.receipt().unwrap(), before);
    let mut next = work(2);
    let batch = scope
        .run(|| reader.next_batch_with_budget(64, &mut next))
        .unwrap()
        .unwrap();
    assert_eq!(batch.entries().len(), 1);
    assert_eq!(batch.entries()[0].name(), OsStr::new("file-0000"));
    assert_eq!(next.remaining_candidates(), 0, "entry and admitted EOF");
    assert!(reader.finished);
    let receipt = scope.seal().unwrap();
    assert_eq!(
        receipt.metadata_operations, 2,
        "no reopening or prefix rescan"
    );
    assert_eq!(receipt.completed_read_bytes, 0);
    drop((batch, reader));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_window_open_refuses_before_memory_or_metadata_admission() {
    let root = root(1);
    let memory = SharedMemoryBudget::new(0);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    assert_eq!(
        scope
            .run(|| GovernedDirectory::open_for_window(
                root.path(),
                &governor,
                IoContext::maintenance(),
                &memory,
                Deadline::after(Duration::ZERO),
            ))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(memory.usage().peak, 0);
}

#[test]
fn a_metadata_refusal_fences_the_budgeted_reader_without_advancing_candidates() {
    let root = root(65);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 1, Deadline::unbounded());
    let mut reader = scope
        .run(|| GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory))
        .unwrap();
    let mut budget = work(64);
    assert_eq!(
        scope
            .run(|| reader.next_batch_with_budget(64, &mut budget))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(budget.remaining_candidates(), 64);
    let receipt = scope.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 1);
    assert_eq!(
        reader
            .next_batch_with_budget(64, &mut work(64))
            .unwrap_err()
            .code,
        "DIRECTORY_READ_FAILED"
    );
    assert_eq!(scope.receipt().unwrap(), receipt);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn a_partial_execution_error_never_returns_or_skips_a_partial_batch() {
    let root = root(2);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    let mut reader = scope
        .run(|| GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory))
        .unwrap();
    let mut attempts = 0;
    // Exercise the actual shared execution path, after its first real entry.
    let result = scope.run(|| {
        reader.read_and_fence(64, None, || {
            attempts += 1;
            if attempts == 2 {
                Err(StableError::new(
                    "WINDOW_TEST_REFUSAL",
                    "second attempt refused",
                ))
            } else {
                Ok(())
            }
        })
    });
    assert_eq!(result.unwrap_err().code, "WINDOW_TEST_REFUSAL");
    assert_eq!(attempts, 2);
    assert_eq!(memory.usage().used, DIRECTORY_HANDLE_MEMORY_BYTES);
    assert_eq!(scope.receipt().unwrap().failed_operations, 1);
    assert_eq!(
        reader
            .next_batch_with_budget(64, &mut work(3))
            .unwrap_err()
            .code,
        "DIRECTORY_READ_FAILED"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 2);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}
