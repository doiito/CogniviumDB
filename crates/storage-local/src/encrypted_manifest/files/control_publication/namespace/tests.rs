use super::*;
use cognivium_resource_governor::{IoClass, IoGovernorConfig, IoRequest, WorkloadId};

#[test]
fn slot_obligation_rejects_another_directory_before_any_io() {
    let original = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let before = governor.snapshot().unwrap();
    let result = SlotDirectoryObligation::new(original.path()).synchronize(
        other.path(),
        &governor,
        IoContext::maintenance(),
    );
    assert_eq!(result.err().unwrap().code, "STORAGE_CORRUPT");
    assert_eq!(governor.snapshot().unwrap().classes, before.classes);
    assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
}

// Keep the original registered name; HEAD now means the selected canonical
// path. Creating an unselected ciphertext temp needs no publication authority.
#[test]
fn normalized_directory_components_keep_legitimate_head_paths_usable() {
    let original = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let staged = original.path().join("staged.tmp");
    let selected = original.path().join(super::super::HEAD_NAME);
    std::fs::write(&staged, b"complete ciphertext").unwrap();
    let namespace = SlotDirectoryObligation::new(&original.path().join("."))
        .synchronize(original.path(), &governor, IoContext::maintenance())
        .unwrap();
    namespace
        .replace_head(&staged, &selected, &governor, IoContext::maintenance())
        .unwrap();
    assert_eq!(std::fs::read(selected).unwrap(), b"complete ciphertext");
    assert!(!staged.exists());
}

#[test]
fn denied_slot_sync_cannot_create_head_and_success_grants_only_its_directory() {
    let original = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_queued_operations: 1,
        default_wait_millis: 1,
        ..Default::default()
    })
    .unwrap();
    let context = IoContext::maintenance();
    let staged = original.path().join("staged.tmp");
    let selected = original.path().join(super::super::HEAD_NAME);
    let foreign = other.path().join("staged.tmp");
    std::fs::write(&staged, b"candidate").unwrap();
    std::fs::write(&selected, b"original selected").unwrap();
    std::fs::write(&foreign, b"foreign").unwrap();
    let held = governor
        .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(77)))
        .unwrap();
    let result = SlotDirectoryObligation::new(original.path()).synchronize(
        original.path(),
        &governor,
        context,
    );
    assert_eq!(result.err().unwrap().code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(std::fs::read(&selected).unwrap(), b"original selected");
    assert_eq!(std::fs::read(&staged).unwrap(), b"candidate");
    drop(held);
    for (source, destination) in [
        (staged.clone(), other.path().join(super::super::HEAD_NAME)),
        (foreign.clone(), selected.clone()),
        (staged.clone(), original.path().join("other-name")),
    ] {
        let namespace = SlotDirectoryObligation::new(original.path())
            .synchronize(original.path(), &governor, context)
            .unwrap();
        let before = governor.snapshot().unwrap();
        let result = namespace.replace_head(&source, &destination, &governor, context);
        assert_eq!(result.unwrap_err().code, "STORAGE_CORRUPT");
        assert_eq!(governor.snapshot().unwrap().classes, before.classes);
        assert_eq!(std::fs::read(&selected).unwrap(), b"original selected");
        assert!(staged.exists() && foreign.exists());
    }
    let namespace = SlotDirectoryObligation::new(original.path())
        .synchronize(original.path(), &governor, context)
        .unwrap();
    namespace
        .replace_head(&staged, &selected, &governor, context)
        .unwrap();
    assert_eq!(std::fs::read(&selected).unwrap(), b"candidate");
    assert!(!staged.exists());
    assert_eq!(std::fs::read(&foreign).unwrap(), b"foreign");
    let final_usage = governor.snapshot().unwrap();
    assert_eq!(final_usage.inflight_operations, 0);
    assert_eq!(final_usage.inflight_bytes, 0);
}
