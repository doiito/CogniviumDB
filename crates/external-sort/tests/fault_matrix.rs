#![cfg(feature = "fault-injection")]

use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::time::Duration;

use cognivium_common::{Deadline, Result, SharedMemoryBudget};
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSorter, FaultAction, FaultController, FaultPoint, ScratchLimits,
    ScratchRoot, ScratchRunDurability, SortPlan, SortPolicy, SortRecord, SourceShape,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

const CHILD_ENV: &str = "COGNIVIUM_SORT_FAULT_CHILD";
const ROOT_ENV: &str = "COGNIVIUM_SORT_FAULT_ROOT";
const INDEX_ENV: &str = "COGNIVIUM_SORT_FAULT_INDEX";
const RECOMPUTABLE_SORT_MUTATIONS: [FaultPoint; 12] = [
    FaultPoint::WorkspaceCreated,
    FaultPoint::WorkspaceRootSynced,
    FaultPoint::OwnerTemporaryCreated,
    FaultPoint::OwnerWritten,
    FaultPoint::OwnerFileSynced,
    FaultPoint::OwnerInstalled,
    FaultPoint::OwnerDirectorySynced,
    FaultPoint::RunCreated,
    FaultPoint::RunWritten,
    FaultPoint::RunVerified,
    FaultPoint::BeforeRunRemove,
    FaultPoint::RunRemoved,
];

#[path = "fault_matrix/member_cleanup.rs"]
mod member_cleanup;

fn persistent_root(prefix: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap()
}

fn root(path: &std::path::Path) -> ScratchRoot {
    ScratchRoot::open(
        path,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
    )
    .unwrap()
}

fn injected_root(path: &std::path::Path, controller: FaultController) -> ScratchRoot {
    ScratchRoot::open_with_fault_controller(
        path,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
        controller,
    )
    .unwrap()
}

fn plan() -> SortPlan {
    plan_with_durability(ScratchRunDurability::Durable)
}

fn plan_with_durability(durability: ScratchRunDurability) -> SortPlan {
    SortPlan::build(
        SourceShape {
            records: 3,
            key_bytes: 3,
            value_bytes: 3,
            maximum_key_bytes: 1,
            maximum_value_bytes: 1,
        },
        SortPolicy {
            maximum_records_per_run: 1,
            fan_in: 2,
            scratch_run_durability: durability,
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
    )
    .unwrap()
}

fn execute_sort(scratch: &ScratchRoot) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    execute_sort_with_durability(scratch, ScratchRunDurability::Durable)
}

fn execute_sort_with_durability(
    scratch: &ScratchRoot,
    durability: ScratchRunDurability,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let plan = plan_with_durability(durability);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = ExternalSorter::create(scratch, plan, &memory, 0)?;
    for (key, value) in [(b"c", b"3"), (b"a", b"1"), (b"b", b"2")] {
        sorter.push(SortRecord::new(key.to_vec(), value.to_vec())?)?;
    }
    let output = sorter.finish()?;
    let mut records = Vec::new();
    output.visit(Deadline::after(Duration::from_secs(10)), &mut |batch| {
        records.extend(
            batch
                .iter()
                .map(|record| (record.key().to_vec(), record.value().to_vec())),
        );
        Ok(true)
    })?;
    drop(output);
    assert_eq!(memory.usage().used, 0);
    Ok(records)
}

fn reconcile(path: &std::path::Path) {
    let scratch = root(path);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    scratch.reconcile(&memory).unwrap();
    assert_eq!(memory.usage().used, 0);
    assert!(fs::read_dir(path).unwrap().next().is_none());
}

fn assert_retry(path: &std::path::Path) {
    assert_retry_with_durability(path, ScratchRunDurability::Durable);
}

fn assert_retry_with_durability(path: &std::path::Path, durability: ScratchRunDurability) {
    reconcile(path);
    assert_eq!(
        execute_sort_with_durability(&root(path), durability).unwrap(),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
    assert!(fs::read_dir(path).unwrap().next().is_none());
}

fn leave_complete_orphan(path: &std::path::Path) {
    let scratch = root(path);
    let plan = plan();
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
    for (key, value) in [(b"c", b"3"), (b"a", b"1"), (b"b", b"2")] {
        sorter
            .push(SortRecord::new(key.to_vec(), value.to_vec()).unwrap())
            .unwrap();
    }
    let output = sorter.finish().unwrap();
    std::mem::forget(output);
    assert!(fs::read_dir(path).unwrap().next().is_some());
}

#[test]
fn error_and_unwind_at_every_persistence_boundary_are_recoverable() {
    for point in FaultPoint::SORT_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let directory = persistent_root(".cognivium-sort-fault-test-");
            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let scratch = injected_root(directory.path(), controller.clone());
            let result = catch_unwind(AssertUnwindSafe(|| execute_sort(&scratch)));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            drop(scratch);
            assert_retry(directory.path());
        }
    }

    for point in RECOMPUTABLE_SORT_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let directory = persistent_root(".cognivium-sort-recomputable-fault-test-");
            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let scratch = injected_root(directory.path(), controller.clone());
            let result = catch_unwind(AssertUnwindSafe(|| {
                execute_sort_with_durability(&scratch, ScratchRunDurability::Recomputable)
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            drop(scratch);
            assert_retry_with_durability(directory.path(), ScratchRunDurability::Recomputable);
        }
    }

    for point in FaultPoint::RECONCILE_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let directory = persistent_root(".cognivium-sort-reconcile-fault-test-");
            leave_complete_orphan(directory.path());
            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let scratch = injected_root(directory.path(), controller.clone());
            let memory = SharedMemoryBudget::new(1024 * 1024);
            let result = catch_unwind(AssertUnwindSafe(|| scratch.reconcile(&memory)));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            assert_eq!(memory.usage().used, 0);
            drop(scratch);
            assert_retry(directory.path());
        }
    }
}

#[test]
fn recomputable_runs_do_not_report_the_skipped_sync_boundary() {
    let directory = persistent_root(".cognivium-sort-recomputable-no-sync-fault-");
    let controller = FaultController::default();
    controller
        .arm(FaultPoint::RunFileSynced, 1, FaultAction::Error)
        .unwrap();
    let scratch = injected_root(directory.path(), controller.clone());
    assert_eq!(
        execute_sort_with_durability(&scratch, ScratchRunDurability::Recomputable).unwrap(),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
    assert!(!controller.was_triggered());
    assert!(fs::read_dir(directory.path()).unwrap().next().is_none());
}

fn child() -> ! {
    let mode = std::env::var(CHILD_ENV).unwrap();
    let index = std::env::var(INDEX_ENV).unwrap().parse::<usize>().unwrap();
    let path = std::env::var_os(ROOT_ENV).unwrap();
    let point = match mode.as_str() {
        "sort" => FaultPoint::SORT_MUTATIONS[index],
        "recomputable-sort" => RECOMPUTABLE_SORT_MUTATIONS[index],
        _ => FaultPoint::RECONCILE_MUTATIONS[index],
    };
    let controller = FaultController::default();
    controller.arm(point, 1, FaultAction::Exit).unwrap();
    let scratch = injected_root(std::path::Path::new(&path), controller);
    match mode.as_str() {
        "sort" => {
            let _ = execute_sort(&scratch);
        }
        "recomputable-sort" => {
            let _ = execute_sort_with_durability(&scratch, ScratchRunDurability::Recomputable);
        }
        _ => {
            let memory = SharedMemoryBudget::new(1024 * 1024);
            let _ = scratch.reconcile(&memory);
        }
    }
    std::process::exit(91)
}

fn spawn_exit(path: &std::path::Path, mode: &str, index: usize) {
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("process_exit_at_every_persistence_boundary_is_reconciled")
        .arg("--nocapture")
        .env(CHILD_ENV, mode)
        .env(ROOT_ENV, path)
        .env(INDEX_ENV, index.to_string())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86), "{mode}[{index}]");
}

#[test]
fn process_exit_at_every_persistence_boundary_is_reconciled() {
    if std::env::var_os(CHILD_ENV).is_some() {
        child();
    }
    for index in 0..FaultPoint::SORT_MUTATIONS.len() {
        let directory = persistent_root(".cognivium-sort-exit-matrix-");
        spawn_exit(directory.path(), "sort", index);
        assert_retry(directory.path());
    }
    for index in 0..RECOMPUTABLE_SORT_MUTATIONS.len() {
        let directory = persistent_root(".cognivium-sort-recomputable-exit-matrix-");
        spawn_exit(directory.path(), "recomputable-sort", index);
        assert_retry_with_durability(directory.path(), ScratchRunDurability::Recomputable);
    }
    for index in 0..FaultPoint::RECONCILE_MUTATIONS.len() {
        let directory = persistent_root(".cognivium-sort-reconcile-exit-matrix-");
        leave_complete_orphan(directory.path());
        spawn_exit(directory.path(), "reconcile", index);
        assert_retry(directory.path());
    }
}
