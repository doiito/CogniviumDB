use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use cognivium_common::Deadline;

use super::*;
use crate::{DeviceIoOperationLimits, DeviceIoScopedOperation};
mod events;

#[test]
fn a_validated_plan_cannot_switch_to_an_independent_device_domain() {
    let (_root, tree) = fixture(1);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let foreign = DeviceIoGovernor::new(Default::default()).unwrap();
    assert!(!governor.shares_domain(&foreign));
    let mut cleaner = cleanup(&tree, &memory);
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(1000),
                |event| {
                    if event == TreeCleanupEvent::BeforeMemberRemove {
                        Err(StableError::new("PLANNED_TEST", "stop before unlink"))
                    } else {
                        Ok(())
                    }
                }
            )
            .unwrap_err()
            .code,
        "PLANNED_TEST"
    );
    assert!(
        cleaner.reader.is_none(),
        "fully validated plan has released its reader"
    );
    assert_eq!(cleaner.report.removed_members, 0);
    let scope = operation(&foreign, 1000, Deadline::unbounded());
    let mut budget = work(1);
    assert_eq!(
        scope
            .run(|| cleaner.advance(&foreign, IoContext::maintenance(), &mut budget, |_| Ok(())))
            .unwrap_err()
            .code,
        "TREE_CLEANUP_DOMAIN"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(budget.remaining_candidates(), 1);
    assert!(tree.join("a/b/f-0000").is_file());
    assert!(tree.join("MANIFEST.json").is_file());
    assert_eq!(finish(&mut cleaner, &governor).removed_bytes, 10);
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn captured_account_stays_bound_after_reader_release_and_cannot_be_replaced() {
    let (_root, tree) = fixture(1);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 1000, Deadline::unbounded());
    let captured = scope.run(|| governor.capture_write_operation()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    assert_eq!(
        scope
            .run(|| cleaner.advance(
                &captured,
                IoContext::maintenance(),
                &mut work(1000),
                |event| {
                    if event == TreeCleanupEvent::BeforeMemberRemove {
                        Err(StableError::new("PLANNED_TEST", "stop before unlink"))
                    } else {
                        Ok(())
                    }
                }
            ))
            .unwrap_err()
            .code,
        "PLANNED_TEST"
    );
    assert!(cleaner.reader.is_none());
    let replacement = operation(&governor, 1000, Deadline::unbounded());
    let foreign_account = replacement
        .run(|| governor.capture_write_operation())
        .unwrap();
    let mut budget = work(1);
    assert_eq!(
        cleaner
            .advance(
                &foreign_account,
                IoContext::maintenance(),
                &mut budget,
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "TREE_CLEANUP_ACCOUNT"
    );
    assert_eq!(replacement.seal().unwrap().metadata_operations, 0);
    assert_eq!(
        cleaner
            .advance(&governor, IoContext::maintenance(), &mut budget, |_| Ok(()))
            .unwrap_err()
            .code,
        "TREE_CLEANUP_ACCOUNT"
    );
    assert_eq!(budget.remaining_candidates(), 1);
    let receipt = scope.seal().unwrap();
    assert_eq!(
        cleaner
            .advance(&captured, IoContext::maintenance(), &mut budget, |_| Ok(()))
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    assert_eq!(scope.receipt().unwrap(), receipt);
    assert_eq!(cleaner.report.removed_members, 0);
    assert!(tree.join("a/b/f-0000").is_file());
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}

fn operation(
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

fn fixture(files: usize) -> (tempfile::TempDir, PathBuf) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let tree = root.path().join("tree");
    fs::create_dir_all(tree.join("a/b")).unwrap();
    fs::write(tree.join("MANIFEST.json"), b"owner").unwrap();
    for id in 0..files {
        fs::write(tree.join("a/b").join(format!("f-{id:04}")), b"bytes").unwrap();
    }
    fs::write(root.path().join("sentinel"), b"keep").unwrap();
    (root, tree)
}

fn work(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::unbounded())
}

fn cleanup(path: &Path, memory: &SharedMemoryBudget) -> TreeCleanup {
    TreeCleanup::new(path, 4097, Some(OsStr::new("MANIFEST.json")), memory).unwrap()
}

fn finish(cleanup: &mut TreeCleanup, governor: &DeviceIoGovernor) -> TreeCleanupReport {
    let result = cleanup
        .advance(
            governor,
            IoContext::maintenance(),
            &mut work(40_000),
            |_| Ok(()),
        )
        .unwrap();
    assert!(result.complete);
    result
}

#[test]
fn nested_multibatch_tree_completes_in_one_work_unit_windows_without_recursion() {
    let (root, tree) = fixture(130);
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let memory = parent.child(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 10_000, Deadline::unbounded());
    scope
        .run(|| {
            let mut cleaner = cleanup(&tree, &memory);
            for iteration in 0..2000 {
                let mut budget = work(1);
                let report = cleaner.advance(
                    &governor,
                    IoContext::maintenance(),
                    &mut budget,
                    |_| Ok(()),
                )?;
                assert_eq!(budget.remaining_candidates(), 0);
                assert_eq!(budget.remaining_io_bytes(), 0);
                assert_eq!(memory.usage().used, parent.usage().used);
                if report.complete {
                    assert!(iteration > 130);
                    assert_eq!(report.validated_entries, 133);
                    assert_eq!(report.removed_members, 133);
                    assert_eq!(report.removed_bytes, 655);
                    assert!(report.removed_directory);
                    let before = scope.receipt()?;
                    assert_eq!(finish(&mut cleaner, &governor), report);
                    assert_eq!(scope.receipt()?, before);
                    drop(cleaner);
                    assert_eq!(parent.usage().used, 0);
                    assert_eq!(fs::read(root.path().join("sentinel")).unwrap(), b"keep");
                    return Ok(());
                }
                if report.removed_directory {
                    assert!(!tree.exists());
                    assert_eq!(cleaner.phase, Phase::ParentSync);
                    assert!(!report.complete, "rmdir is not a durable parent receipt");
                    assert_eq!((report.removed_members, report.removed_bytes), (133, 655));
                } else {
                    assert!(tree.is_dir());
                }
            }
            panic!("bounded fixture did not finish");
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().completed_read_bytes, 0);
    assert!(!tree.exists());
}

#[cfg(unix)]
#[test]
fn deep_symlink_is_rejected_before_any_file_is_removed() {
    let (root, tree) = fixture(130);
    std::os::unix::fs::symlink(root.path().join("sentinel"), tree.join("a/b/link")).unwrap();
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(40_000),
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "TREE_CLEANUP_INVALID"
    );
    assert_eq!(cleaner.report.removed_members, 0);
    assert!(tree.join("MANIFEST.json").is_file());
    assert_eq!(fs::read_dir(tree.join("a/b")).unwrap().count(), 131);
    assert_eq!(fs::read(root.path().join("sentinel")).unwrap(), b"keep");
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(40_000),
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "TREE_CLEANUP_FENCED"
    );
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn a_late_member_limit_refusal_keeps_all_earlier_validated_members() {
    let (_root, tree) = fixture(3);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = TreeCleanup::new(&tree, 5, None, &memory).unwrap();
    assert_eq!(
        cleaner
            .advance(&governor, IoContext::maintenance(), &mut work(100), |_| Ok(
                ()
            ))
            .unwrap_err()
            .code,
        "TREE_CLEANUP_INVALID"
    );
    assert_eq!(cleaner.report.removed_members, 0);
    assert_eq!(fs::read_dir(tree.join("a/b")).unwrap().count(), 3);
    assert!(tree.join("MANIFEST.json").exists());
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn memory_invalid_policy_zero_work_and_expiry_refuse_before_any_io() {
    let (_root, tree) = fixture(1);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 100, Deadline::unbounded());
    scope
        .run(|| {
            let low = SharedMemoryBudget::new(1);
            assert_eq!(
                TreeCleanup::new(&tree, 4097, None, &low).unwrap_err().code,
                "MEMORY_BUDGET_EXCEEDED"
            );
            assert_eq!(low.usage().used, 0);
            let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
            for path in [Path::new("/"), Path::new(""), Path::new("tree")] {
                assert_eq!(
                    TreeCleanup::new(path, 1, None, &memory).unwrap_err().code,
                    "TREE_CLEANUP_INVALID"
                );
            }
            for marker in ["../owner", "a/b", "", ".", "nul\0"] {
                assert_eq!(
                    TreeCleanup::new(&tree, 1, Some(marker.as_ref()), &memory)
                        .unwrap_err()
                        .code,
                    "TREE_CLEANUP_INVALID"
                );
            }
            let mut cleaner = cleanup(&tree, &memory);
            assert_eq!(
                cleaner
                    .advance(
                        &governor,
                        IoContext::maintenance(),
                        &mut work(0),
                        |_| Ok(())
                    )
                    .unwrap_err()
                    .code,
                "BUDGET_EXCEEDED"
            );
            let mut expired = ResourceBudget::new(10, 0, Deadline::after(Duration::ZERO));
            assert_eq!(
                cleaner
                    .advance(
                        &governor,
                        IoContext::maintenance(),
                        &mut expired,
                        |_| Ok(())
                    )
                    .unwrap_err()
                    .code,
                "DEADLINE_EXCEEDED"
            );
            assert_eq!(expired.remaining_candidates(), 10);
            assert_eq!(scope.receipt()?.metadata_operations, 0);
            assert!(finish(&mut cleaner, &governor).complete);
            drop(cleaner);
            assert_eq!(memory.usage().used, 0);
            Ok(())
        })
        .unwrap();
    scope.seal().unwrap();
}

#[test]
fn parent_sync_failure_after_rmdir_retains_exact_progress_for_retry() {
    let (_root, tree) = fixture(2);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    let mut stopped = false;
    let result = cleaner.advance(
        &governor,
        IoContext::maintenance(),
        &mut work(1000),
        |event| {
            if event == TreeCleanupEvent::RootRemoved {
                stopped = true;
                Err(StableError::new(
                    "ROOT_REMOVED_TEST",
                    "parent barrier not yet done",
                ))
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(result.unwrap_err().code, "ROOT_REMOVED_TEST");
    assert!(stopped);
    assert!(!tree.exists());
    assert!(!cleaner.report.complete);
    assert_eq!(cleaner.phase, Phase::ParentSync);
    let report = finish(&mut cleaner, &governor);
    assert_eq!((report.removed_members, report.removed_bytes), (5, 15));
    assert!(report.removed_directory);
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
    // A new owner only certifies the missing target's parent, never old bytes.
    let mut next = cleanup(&tree, &memory);
    let report = finish(&mut next, &governor);
    assert_eq!((report.removed_members, report.removed_bytes), (0, 0));
    assert!(!report.removed_directory);
}

#[test]
fn each_unlink_is_independently_admitted_and_scope_exhaustion_preserves_marker() {
    let (_root, tree) = fixture(3);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    let plan = operation(&governor, 1000, Deadline::unbounded());
    let result = plan.run(|| {
        cleaner.advance(
            &governor,
            IoContext::maintenance(),
            &mut work(1000),
            |event| {
                if event == TreeCleanupEvent::BeforeMemberRemove {
                    Err(StableError::new("PLANNED_TEST", "stop before first unlink"))
                } else {
                    Ok(())
                }
            },
        )
    });
    assert_eq!(result.unwrap_err().code, "PLANNED_TEST");
    assert_eq!(cleaner.report.removed_members, 0);
    plan.seal().unwrap();
    let scope = operation(&governor, 2, Deadline::unbounded());
    assert_eq!(
        scope
            .run(|| cleaner.advance(
                &governor,
                IoContext::maintenance(),
                &mut work(1000),
                |_| Ok(())
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    let receipt = scope.seal().unwrap();
    assert_eq!(
        receipt.metadata_operations, 2,
        "fresh metadata plus exactly one unlink"
    );
    assert_eq!(cleaner.report.removed_members, 1);
    assert!(!cleaner.report.complete);
    assert!(tree.join("MANIFEST.json").is_file());
    assert_eq!(finish(&mut cleaner, &governor).removed_bytes, 20);
    assert_eq!(scope.receipt().unwrap(), receipt);
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn changed_file_length_before_unlink_is_not_deleted() {
    let (_root, tree) = fixture(1);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(1000),
                |event| {
                    if event == TreeCleanupEvent::BeforeMemberRemove {
                        Err(StableError::new("PLANNED_TEST", "stop before unlink"))
                    } else {
                        Ok(())
                    }
                }
            )
            .unwrap_err()
            .code,
        "PLANNED_TEST"
    );
    fs::write(tree.join("a/b/f-0000"), b"changed length").unwrap();
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(1000),
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "TREE_CLEANUP_INVALID"
    );
    assert_eq!(cleaner.report.removed_members, 0);
    assert!(tree.join("a/b/f-0000").is_file());
    assert!(tree.join("MANIFEST.json").is_file());
}

#[test]
fn a_captured_reader_cannot_escape_its_sealed_operation_account() {
    let (_root, tree) = fixture(1);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = operation(&governor, 1000, Deadline::unbounded());
    let captured = scope.run(|| governor.capture_write_operation()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    scope
        .run(|| {
            cleaner.advance(
                &captured,
                IoContext::maintenance(),
                &mut work(2),
                |_| Ok(()),
            )
        })
        .unwrap();
    assert!(cleaner.reader.is_some());
    let receipt = scope.seal().unwrap();
    assert_eq!(
        cleaner
            .advance(
                &governor,
                IoContext::maintenance(),
                &mut work(1),
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "TREE_CLEANUP_ACCOUNT"
    );
    assert_eq!(
        cleaner
            .advance(
                &captured,
                IoContext::maintenance(),
                &mut work(1),
                |_| Ok(())
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    assert_eq!(cleaner.report.removed_members, 0);
    assert_eq!(scope.receipt().unwrap(), receipt);
    assert!(tree.join("MANIFEST.json").is_file());
    drop(cleaner);
    assert_eq!(memory.usage().used, 0);
}
