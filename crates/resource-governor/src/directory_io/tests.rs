use std::collections::BTreeSet;
use std::time::Duration;

use cognivium_common::Deadline;

use super::*;
use crate::{DeviceIoOperationLimits, DeviceIoScopedOperation};

pub(super) fn root(entries: usize) -> tempfile::TempDir {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    for entry in 0..entries {
        fs::write(root.path().join(format!("file-{entry:04}")), []).unwrap();
    }
    root
}

pub(super) fn operation(
    governor: &DeviceIoGovernor,
    metadata: u64,
    deadline: Deadline,
) -> DeviceIoScopedOperation {
    governor
        .observe_scoped_operation(
            &SharedMemoryBudget::new(4096),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: metadata,
            },
            deadline,
        )
        .unwrap()
}

#[test]
fn bounded_batches_preserve_all_names_and_eof_does_not_read_again() {
    for count in [0, 1, 64, 65, 129] {
        let root = root(count);
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let operation = operation(&governor, 100, Deadline::unbounded());
        operation
            .run(|| {
                let mut reader = GovernedDirectory::open(
                    root.path(),
                    &governor,
                    IoContext::maintenance(),
                    &memory,
                )?;
                let mut names = BTreeSet::new();
                while let Some(batch) = reader.next_batch()? {
                    assert!(!batch.entries().is_empty());
                    assert!(batch.entries().len() <= DIRECTORY_BATCH_ENTRIES);
                    for entry in batch.entries() {
                        assert!(entry.file_type().is_file());
                        assert!(names.insert(entry.name().to_owned()));
                    }
                }
                let before = operation.receipt()?;
                assert!(reader.next_batch()?.is_none());
                assert!(reader.next_batch()?.is_none());
                assert_eq!(operation.receipt()?, before);
                assert_eq!(
                    names,
                    (0..count)
                        .map(|id| OsString::from(format!("file-{id:04}")))
                        .collect()
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(
            operation.seal().unwrap().metadata_operations,
            2 + (count / 64) as u64
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(
            memory.usage().peak,
            DIRECTORY_HANDLE_MEMORY_BYTES + DIRECTORY_BATCH_MEMORY_BYTES
        );
    }
}

#[test]
fn returned_batches_own_their_charge_after_the_reader_is_dropped() {
    let root = root(65);
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let memory = parent.child(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut reader =
        GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory).unwrap();
    let first = reader.next_batch().unwrap().unwrap();
    let second = reader.next_batch().unwrap().unwrap();
    assert_eq!(
        parent.usage().used,
        DIRECTORY_HANDLE_MEMORY_BYTES + 2 * DIRECTORY_BATCH_MEMORY_BYTES
    );
    drop(reader);
    assert_eq!(parent.usage().used, 2 * DIRECTORY_BATCH_MEMORY_BYTES);
    assert_eq!(first.entries().len() + second.entries().len(), 65);
    drop(first);
    assert_eq!(parent.usage().used, DIRECTORY_BATCH_MEMORY_BYTES);
    drop(second);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn memory_rejection_precedes_open_or_next_batch_io_and_fences_the_cursor() {
    let root = root(1);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let operation = operation(&governor, 100, Deadline::unbounded());
    let memory = SharedMemoryBudget::new(DIRECTORY_HANDLE_MEMORY_BYTES - 1);
    assert_eq!(
        operation
            .run(|| GovernedDirectory::open(
                root.path(),
                &governor,
                IoContext::maintenance(),
                &memory
            ))
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(operation.receipt().unwrap().metadata_operations, 0);
    let memory =
        SharedMemoryBudget::new(DIRECTORY_HANDLE_MEMORY_BYTES + DIRECTORY_BATCH_MEMORY_BYTES - 1);
    let mut reader = operation
        .run(|| GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory))
        .unwrap();
    assert_eq!(
        operation.run(|| reader.next_batch()).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(
        reader.next_batch().unwrap_err().code,
        "DIRECTORY_READ_FAILED"
    );
    assert_eq!(operation.seal().unwrap().metadata_operations, 1);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn metadata_exhaustion_is_per_batch_and_cannot_be_bypassed_after_scope_exit() {
    let root = root(65);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let operation = operation(&governor, 2, Deadline::unbounded());
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut reader = operation
        .run(|| GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory))
        .unwrap();
    let batch = operation.run(|| reader.next_batch()).unwrap().unwrap();
    assert_eq!(batch.entries().len(), 64);
    assert_eq!(
        operation.run(|| reader.next_batch()).unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 2);
    assert_eq!(receipt.completed_read_bytes, 0);
    assert_eq!(
        reader.next_batch().unwrap_err().code,
        "DIRECTORY_READ_FAILED"
    );
    assert_eq!(operation.receipt().unwrap(), receipt);
    drop((reader, batch));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_paths_and_missing_directories_release_their_admissions() {
    let root = root(0);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let operation = operation(&governor, 100, Deadline::unbounded());
    let memory = SharedMemoryBudget::new(1024 * 1024);
    for path in [
        std::path::PathBuf::new(),
        std::path::PathBuf::from("x".repeat(MAX_DIRECTORY_PATH_BYTES + 1)),
    ] {
        assert_eq!(
            operation
                .run(|| GovernedDirectory::open(
                    &path,
                    &governor,
                    IoContext::maintenance(),
                    &memory
                ))
                .unwrap_err()
                .code,
            "DIRECTORY_LIMIT"
        );
    }
    assert_eq!(operation.receipt().unwrap().metadata_operations, 0);
    assert_eq!(
        operation
            .run(|| GovernedDirectory::open(
                &root.path().join("missing"),
                &governor,
                IoContext::maintenance(),
                &memory
            ))
            .unwrap_err()
            .code,
        "IO_ERROR"
    );
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 1);
    assert_eq!(receipt.failed_operations, 1);
    assert_eq!(memory.usage().used, 0);
}

#[cfg(unix)]
#[test]
fn raw_names_and_symbolic_link_types_are_preserved_without_following_members() {
    use std::os::unix::ffi::OsStringExt;
    let root = root(0);
    let raw = OsString::from_vec(vec![0xff, b'x']);
    fs::write(root.path().join(&raw), []).unwrap();
    fs::create_dir(root.path().join("nested")).unwrap();
    std::os::unix::fs::symlink("missing-outside", root.path().join("link")).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut reader =
        GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory).unwrap();
    let batch = reader.next_batch().unwrap().unwrap();
    assert_eq!(batch.entries().len(), 3);
    assert!(
        batch
            .entries()
            .iter()
            .any(|entry| entry.name() == raw && entry.file_type().is_file())
    );
    assert!(
        batch
            .entries()
            .iter()
            .any(|entry| entry.name() == "link" && entry.file_type().is_symlink())
    );
    assert!(
        batch
            .entries()
            .iter()
            .any(|entry| entry.name() == "nested" && entry.file_type().is_dir())
    );
    assert!(reader.next_batch().unwrap().is_none());
}

#[test]
fn expired_scope_does_not_admit_the_next_batch() {
    let root = root(1);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let deadline = Deadline::after(Duration::from_secs(1));
    let operation = operation(&governor, 100, deadline);
    let mut reader = operation
        .run(|| GovernedDirectory::open(root.path(), &governor, IoContext::maintenance(), &memory))
        .unwrap();
    while deadline.check().is_ok() {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        operation.run(|| reader.next_batch()).unwrap_err().code,
        "IO_OPERATION_DEADLINE"
    );
    assert_eq!(operation.seal().unwrap().metadata_operations, 1);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}
