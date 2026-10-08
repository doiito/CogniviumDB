use super::*;
use crate::{ScratchLimits, SortPolicy, SourceShape};

fn fixture() -> (tempfile::TempDir, ExternalSorter) {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scratch = ScratchRoot::open(directory.path(), governor, ScratchLimits::default()).unwrap();
    let plan = SortPlan::build(
        SourceShape {
            records: 0,
            key_bytes: 0,
            value_bytes: 0,
            maximum_key_bytes: 0,
            maximum_value_bytes: 0,
        },
        SortPolicy::default(),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
    (directory, sorter)
}

#[test]
fn successful_cleanup_does_not_repeat_completed_parent_sync() {
    let (_directory, sorter) = fixture();
    let path = sorter.workspace.directory.clone();
    let telemetry = sorter.io_telemetry();
    let before = telemetry.snapshot().unwrap();
    drop(sorter);
    let after = telemetry.snapshot().unwrap();
    assert!(!path.exists());
    assert_eq!(after.workspaces_removed, before.workspaces_removed + 1);
    assert_eq!(
        after.workspace_parent_syncs_completed,
        before.workspace_parent_syncs_completed + 1,
    );
    // The shared cleanup already fsyncs the parent; no outer wrapper is needed.
    assert_eq!(after.directory_sync_calls, before.directory_sync_calls);
}

#[test]
fn failed_cleanup_keeps_best_effort_parent_repair_and_foreign_content() {
    let (_directory, sorter) = fixture();
    let path = sorter.workspace.directory.clone();
    std::fs::create_dir(path.join("foreign")).unwrap();
    let telemetry = sorter.io_telemetry();
    let before = telemetry.snapshot().unwrap();
    drop(sorter);
    let after = telemetry.snapshot().unwrap();
    assert!(path.join("foreign").is_dir());
    assert!(path.join("owner.cgm").is_file());
    assert_eq!(after.workspaces_removed, before.workspaces_removed);
    assert_eq!(
        after.workspace_parent_syncs_completed,
        before.workspace_parent_syncs_completed
    );
    assert_eq!(after.directory_sync_calls, before.directory_sync_calls + 1);
}
