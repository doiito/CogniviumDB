use std::fs;
use std::process::{Command, ExitCode};
use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSorter, ScratchLimits, ScratchRoot, SortPlan, SortPolicy, SortRecord,
    SourceShape,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

const CHILD_ENV: &str = "COGNIVIUM_EXTERNAL_SORT_EXIT_CHILD";
const ROOT_ENV: &str = "COGNIVIUM_EXTERNAL_SORT_EXIT_ROOT";

fn plan(records: u64) -> SortPlan {
    SortPlan::build(
        SourceShape {
            records,
            key_bytes: records,
            value_bytes: records,
            maximum_key_bytes: u32::from(records != 0),
            maximum_value_bytes: u32::from(records != 0),
        },
        SortPolicy {
            maximum_records_per_run: 1,
            fan_in: 2,
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
    )
    .unwrap()
}

fn scratch(path: &std::path::Path) -> ScratchRoot {
    ScratchRoot::open(
        path,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
    )
    .unwrap()
}

fn child_exit_without_drop() -> ! {
    let root = std::env::var_os(ROOT_ENV).expect("child scratch root");
    let plan = plan(2);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let scratch = scratch(std::path::Path::new(&root));
    let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
    sorter
        .push(SortRecord::new(b"b".to_vec(), b"2".to_vec()).unwrap())
        .unwrap();
    sorter
        .push(SortRecord::new(b"a".to_vec(), b"1".to_vec()).unwrap())
        .unwrap();
    std::process::exit(86)
}

#[test]
fn process_exit_orphan_is_reconciled_and_same_root_retries() -> ExitCode {
    if std::env::var_os(CHILD_ENV).is_some() {
        child_exit_without_drop();
    }

    let root = tempfile::Builder::new()
        .prefix(".cognivium-external-sort-exit-test-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("process_exit_orphan_is_reconciled_and_same_root_retries")
        .arg("--nocapture")
        .env(CHILD_ENV, "1")
        .env(ROOT_ENV, root.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));
    assert_eq!(
        fs::read_dir(root.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".cognivium-sort-")
            })
            .count(),
        1
    );

    let scratch = scratch(root.path());
    let reconciliation_memory = SharedMemoryBudget::new(1024 * 1024);
    let report = scratch.reconcile(&reconciliation_memory).unwrap();
    assert_eq!(report.validated_workspaces, 1);
    assert_eq!(report.removed_workspaces, 1);
    assert_eq!(reconciliation_memory.usage().used, 0);

    let plan = plan(1);
    let operation_memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = ExternalSorter::create(&scratch, plan, &operation_memory, 0).unwrap();
    sorter
        .push(SortRecord::new(b"a".to_vec(), b"1".to_vec()).unwrap())
        .unwrap();
    let output = sorter.finish().unwrap();
    let mut records = Vec::new();
    output
        .visit(Deadline::after(Duration::from_secs(5)), &mut |batch| {
            records.extend_from_slice(batch);
            Ok(true)
        })
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key(), b"a");
    drop(output);
    assert_eq!(operation_memory.usage().used, 0);
    assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    ExitCode::SUCCESS
}
