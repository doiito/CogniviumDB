//! Real encrypted roots, original cumulative accounts and durable filesystem.
use super::super::root_upgrade_fixture::{DATABASE_ID, Fixture};
use super::super::tests::{governor, resources};
use super::protocol::{Hooks, Point, TEMPORARY};
use super::*;
use cognivium_common::database_format::{ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3};
use cognivium_resource_governor::DeviceIoOperationLimits;
use std::{
    os::unix::fs::{MetadataExt, PermissionsExt},
    time::Duration,
};

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}

#[test]
fn actual_formats_sync_and_preserve_permissions_without_wal_or_key_work() {
    let _physical = physical();
    for legacy in [true, false] {
        for nonzero in [false, true] {
            let f = Fixture::new(legacy);
            if nonzero {
                f.ingest("actual-none-head");
            }
            let head = f.runtime.metrics_snapshot().unwrap().state_head;
            let before_keys = f.keys();
            let marker = f.directory.join("FORMAT");
            fs::set_permissions(&marker, fs::Permissions::from_mode(0o640)).unwrap();
            let inode = fs::metadata(&marker).unwrap().ino();
            let (operation, observer) = f.operation(4096, 128);
            let capture = f.capture(&operation).unwrap();
            assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
            let mut seen = Vec::new();
            let mut record = |point| {
                seen.push(point);
                Ok(())
            };
            let mut hooks = Hooks::default();
            hooks.after = Some(&mut record);
            let fence = capture.complete_inner(&mut hooks).unwrap();
            f.runtime.require_root_upgrade_current(&fence).unwrap();
            assert_eq!(fs::read(&marker).unwrap(), ENCRYPTED_ROOT_V3);
            assert_eq!(fs::metadata(&marker).unwrap().mode() & 0o777, 0o640);
            assert_eq!(fs::metadata(&marker).unwrap().ino() == inode, !legacy);
            assert!(!f.directory.join(TEMPORARY).exists());
            assert_eq!(f.keys(), before_keys);
            assert_eq!(f.runtime.metrics_snapshot().unwrap().state_head, head);
            assert!(seen.contains(&Point::FileSynced) && seen.contains(&Point::DirectorySynced));
            assert_eq!(seen.contains(&Point::Renamed), legacy);
            assert_eq!(
                observer.receipt().unwrap().admitted_data_bytes,
                if legacy { 202 } else { 152 }
            );
        }
    }
}

#[test]
fn capture_requires_original_write_scope_and_refuses_readonly_or_foreign_scope() {
    let _physical = physical();
    let f = Fixture::new(true);
    let before = f.keys();
    let used = f.parent.usage().used;
    assert!(
        matches!(f.runtime.capture_root_upgrade(Deadline::unbounded()), Err(Error::CodedConflict { ref code, .. }) if code == "IO_OPERATION_REQUIRED")
    );
    let (readonly, _) =
        f.io.observe_read_operation(
            &SharedMemoryBudget::new(512),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 128,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert!(
        matches!(f.capture(&readonly), Err(Error::CodedConflict {ref code,..}) if code == "IO_OPERATION_READ_ONLY")
    );
    let foreign = Fixture::new(true);
    let (foreign_operation, _) = foreign.operation(4096, 128);
    assert!(f.capture(&foreign_operation).is_err());
    let (operation, observer) = f.operation(4096, 128);
    let expired = operation
        .run_with_inherited_deadline(None, || {
            Ok(f.runtime
                .capture_root_upgrade(Deadline::after(Duration::ZERO)))
        })
        .unwrap();
    assert!(matches!(expired, Err(Error::DeadlineExceeded)));
    assert_eq!(f.parent.usage().used, used);
    assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
    assert_eq!(f.keys(), before);
}

#[test]
fn capture_exact_fee_short_and_real_ancestor_pressure_refund_original_account() {
    let _physical = physical();
    let ancestor = SharedMemoryBudget::new(64 * 1024 * 1024);
    let f = Fixture::owned(true, ancestor.child(64 * 1024 * 1024), governor());
    let (operation, observer) = f.operation(4096, 128);
    let used = f.parent.usage().used;
    let capture = f.capture(&operation).unwrap();
    let fee = f.parent.usage().used - used;
    assert!(fee >= capture_bytes(f.directory.as_os_str().len()).unwrap());
    drop(capture);
    for available in [fee - 1, fee] {
        let pressure = ancestor
            .reserve(ancestor.available_bytes() - available)
            .unwrap();
        let result = f.capture(&operation);
        if available == fee {
            drop(result.unwrap());
        } else {
            assert!(
                matches!(result, Err(Error::Backpressure{ref code,..}) if code == "MEMORY_BUDGET_EXCEEDED")
            );
        }
        drop(pressure);
        assert_eq!(f.parent.usage().used, used);
    }
    assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
    drop(f.capture(&operation).unwrap());
}

#[test]
fn original_earliest_endpoint_moves_across_thread_without_new_ttl_or_io() {
    let _physical = physical();
    let f = Fixture::new(true);
    let endpoint = Deadline::after(Duration::from_secs(1));
    let (operation, observer) =
        f.io.observe_operation(
            &SharedMemoryBudget::new(512),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 128,
            },
            endpoint,
        )
        .unwrap();
    let capture = f.capture(&operation).unwrap();
    assert_eq!(capture.deadline, endpoint);
    std::thread::sleep(endpoint.remaining());
    let result = std::thread::spawn(move || capture.complete())
        .join()
        .unwrap();
    assert!(result.is_err());
    assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
    assert_eq!(
        fs::read(f.directory.join("FORMAT")).unwrap(),
        ENCRYPTED_ROOT_V2
    );
    assert!(!f.directory.join(TEMPORARY).exists());
}

#[test]
fn actual_metadata_and_data_cutoffs_never_turn_visible_bytes_into_a_fence() {
    let _physical = physical();
    let reference = Fixture::new(true);
    let (operation, observer) = reference.operation(4096, 128);
    drop(reference.capture(&operation).unwrap().complete().unwrap());
    let full = observer.receipt().unwrap();
    assert_eq!(full.admitted_data_bytes, 202);
    for cap in 0..full.metadata_operations {
        let f = Fixture::new(true);
        let (operation, observer) = f.operation(4096, cap.max(1));
        if cap == 0 {
            // A zero configured limit is invalid. Keep the effective-zero
            // cutoff by spending the sole original permit on real metadata.
            cognivium_resource_governor::stream_io::metadata_operation_until(
                &operation,
                IoContext::commit_recovery(),
                operation.operation_deadline(Deadline::unbounded()).unwrap(),
                || fs::symlink_metadata(f.directory.join("FORMAT")),
            )
            .unwrap();
            assert_eq!(observer.receipt().unwrap().metadata_operations, 1);
        }
        assert!(
            f.capture(&operation).unwrap().complete().is_err(),
            "metadata cap={cap}"
        );
        assert!(observer.receipt().unwrap().metadata_operations <= cap.max(1));
        assert_eq!(f.runtime.metrics_snapshot().unwrap().state_head, 0);
    }
    for bytes in [full.admitted_data_bytes - 1, full.admitted_data_bytes] {
        let f = Fixture::new(true);
        let (operation, observer) = f.operation(bytes, full.metadata_operations);
        let result = f.capture(&operation).unwrap().complete();
        assert_eq!(result.is_ok(), bytes == full.admitted_data_bytes);
        assert!(observer.receipt().unwrap().admitted_data_bytes <= bytes);
    }
}

#[test]
fn original_owner_fence_rejects_equal_account_foreign_root_and_later_none_write() {
    let _physical = physical();
    let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
    let io = governor();
    let f = Fixture::owned(true, parent.clone(), io.clone());
    let foreign = Fixture::owned(true, parent, io);
    let (operation, observer) = f.operation(4096, 128);
    let fence = f.capture(&operation).unwrap().complete().unwrap();
    let before = observer.receipt().unwrap();
    assert!(
        foreign
            .runtime
            .require_root_upgrade_current(&fence)
            .is_err()
    );
    f.runtime.require_root_upgrade_current(&fence).unwrap();
    f.ingest("advance-original-head");
    assert!(
        matches!(f.runtime.require_root_upgrade_current(&fence),Err(Error::Backpressure {ref code,..}) if code=="ENCRYPTED_ROOT_UPGRADE_STALE")
    );
    assert_eq!(observer.receipt().unwrap(), before);
}

#[test]
fn every_persistent_boundary_error_and_unwind_refunds_without_a_durable_fence() {
    let _physical = physical();
    for unwind in [false, true] {
        for point in [
            Point::Checked,
            Point::Created,
            Point::Permissions,
            Point::Written,
            Point::FileSynced,
            Point::Renamed,
            Point::DirectorySynced,
            Point::Verified,
        ] {
            let f = Fixture::new(true);
            let before_keys = f.keys();
            let used = f.parent.usage().used;
            let (operation, _) = f.operation(4096, 128);
            let capture = f.capture(&operation).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut stop = |actual| {
                    if actual == point {
                        if unwind {
                            panic!("root durable boundary unwind {point:?}");
                        }
                        return Err(Error::Io(std::io::Error::from_raw_os_error(5)));
                    }
                    Ok(())
                };
                let mut hooks = Hooks::default();
                hooks.after = Some(&mut stop);
                capture.complete_inner(&mut hooks)
            }));
            if unwind {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert_eq!(f.parent.usage().used, used);
            assert_eq!(f.keys(), before_keys);
            assert_eq!(f.runtime.metrics_snapshot().unwrap().state_head, 0);
            let visible = matches!(
                point,
                Point::Renamed | Point::DirectorySynced | Point::Verified
            );
            assert_eq!(
                fs::read(f.directory.join("FORMAT")).unwrap(),
                if visible {
                    ENCRYPTED_ROOT_V3
                } else {
                    ENCRYPTED_ROOT_V2
                }
            );
            if visible {
                let (retry, observer) = f.operation(4096, 128);
                let fence = f.capture(&retry).unwrap().complete().unwrap();
                f.runtime.require_root_upgrade_current(&fence).unwrap();
                assert!(observer.receipt().unwrap().metadata_operations > 0);
            }
        }
    }
}

#[test]
fn real_partial_writes_preserve_exact_prefix_and_pending_debt_without_deletion() {
    let _physical = physical();
    for bytes in [0, 1, 25, 49] {
        let f = Fixture::new(true);
        let (operation, _) = f.operation(4096, 128);
        let capture = f.capture(&operation).unwrap();
        let mut hooks = Hooks::default();
        hooks.fail_write_after = Some(bytes);
        assert!(capture.complete_inner(&mut hooks).is_err());
        let prefix = fs::read(f.directory.join(TEMPORARY)).unwrap();
        assert_eq!(prefix, &ENCRYPTED_ROOT_V3[..bytes]);
        assert_eq!(
            fs::read(f.directory.join("FORMAT")).unwrap(),
            ENCRYPTED_ROOT_V2
        );
        let (retry, _) = f.operation(4096, 128);
        assert!(
            matches!(f.capture(&retry).unwrap().complete(),Err(Error::RecoveryRequired {ref code,..}) if code=="ENCRYPTED_ROOT_UPGRADE_PENDING")
        );
        assert_eq!(fs::read(f.directory.join(TEMPORARY)).unwrap(), prefix);
    }
}

#[test]
fn directory_and_marker_replacements_do_not_receive_the_original_publication() {
    let _physical = physical();
    for directory in [true, false] {
        let f = Fixture::new(true);
        let (operation, _) = f.operation(4096, 128);
        let capture = f.capture(&operation).unwrap();
        let moved = f.directory.with_file_name("original");
        let mut replace = |point| {
            if point == Point::Checked {
                if directory {
                    fs::rename(&f.directory, &moved).unwrap();
                    fs::create_dir(&f.directory).unwrap();
                    fs::write(f.directory.join("FORMAT"), ENCRYPTED_ROOT_V2).unwrap();
                } else {
                    fs::rename(
                        f.directory.join("FORMAT"),
                        f.directory.join("original-format"),
                    )
                    .unwrap();
                    fs::write(f.directory.join("FORMAT"), ENCRYPTED_ROOT_V2).unwrap();
                }
            }
            Ok(())
        };
        let mut hooks = Hooks::default();
        hooks.after = Some(&mut replace);
        assert!(capture.complete_inner(&mut hooks).is_err());
        assert_eq!(
            fs::read(f.directory.join("FORMAT")).unwrap(),
            ENCRYPTED_ROOT_V2
        );
        if directory {
            assert_eq!(fs::read(moved.join(TEMPORARY)).unwrap(), ENCRYPTED_ROOT_V3);
            assert!(!f.directory.join(TEMPORARY).exists());
        }
    }
}

#[test]
fn malformed_or_linked_metadata_and_foreign_database_identity_are_preserved() {
    let _physical = physical();
    for variant in 0..7 {
        let f = Fixture::new(true);
        let marker = f.directory.join("FORMAT");
        match variant {
            0 => {
                fs::write(&marker, b"short").unwrap();
            }
            1 => {
                fs::write(f.directory.join("DATABASE_ID"), [0u8; 24]).unwrap();
            }
            2 => {
                fs::hard_link(&marker, f.directory.join("marker-link")).unwrap();
            }
            3 => {
                fs::rename(&marker, f.directory.join("saved-format")).unwrap();
                std::os::unix::fs::symlink("saved-format", &marker).unwrap();
            }
            4 => {
                fs::write(f.directory.join(TEMPORARY), b"foreign-temporary").unwrap();
            }
            5 => {
                fs::write(&marker, [b'x'; 51]).unwrap();
            }
            6 => {
                fs::remove_file(&marker).unwrap();
                fs::create_dir(&marker).unwrap();
            }
            _ => unreachable!(),
        }
        let before = f.keys();
        let (operation, _) = f.operation(4096, 128);
        assert!(f.capture(&operation).unwrap().complete().is_err());
        assert_eq!(f.keys(), before);
        if variant == 4 {
            assert_eq!(
                fs::read(f.directory.join(TEMPORARY)).unwrap(),
                b"foreign-temporary"
            );
        }
    }
}

#[test]
fn real_storage_prepared_gate_and_plaintext_mode_cannot_grant_ready_head() {
    use cognivium_storage_api::{Mutation, MutationBatch, MutationOperation, StorageEngine};
    let _physical = physical();
    let f = Fixture::new(true);
    let (operation, observer) = f.operation(4096, 128);
    let capture = f.capture(&operation).unwrap();
    let storage = capture.storage.clone();
    assert_eq!(storage.encrypted_write_ready_head().unwrap(), CommitSeq(0));
    let prepared = storage
        .prepare(&MutationBatch {
            mutations: vec![Mutation {
                resource_id: cognivium_types::ResourceId::parse("root-upgrade-prepared").unwrap(),
                type_url: "root-upgrade.test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![1],
            }],
        })
        .unwrap();
    assert!(storage.encrypted_write_ready_head().is_err());
    drop(capture);
    assert!(f.capture(&operation).is_err());
    drop(prepared);
    drop(f.capture(&operation).unwrap());
    assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
    let plain = LocalStorage::open(&f.directory.with_file_name("plain")).unwrap();
    assert_eq!(
        plain.encrypted_write_ready_head().unwrap_err().code,
        "STORAGE_ENCRYPTED_WRITER_REQUIRED"
    );
    let r = resources(f.io.clone(), f.provider.clone(), DATABASE_ID);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        &f.directory,
        r.storage_config,
        r.storage_resources,
        r.provider.as_ref(),
        EncryptedBootstrapResources::storage_root(&r.root, &[]),
    )
    .unwrap();
    assert_eq!(
        readonly.encrypted_write_ready_head().unwrap_err().code,
        "STORAGE_ENCRYPTED_WRITER_REQUIRED"
    );
}

#[test]
fn cross_thread_completion_retains_actual_root_after_runtime_drop_and_refunds() {
    let _physical = physical();
    let f = Fixture::new(true);
    let (operation, observer) = f.operation(4096, 128);
    let capture = f.capture(&operation).unwrap();
    let Fixture {
        runtime,
        parent,
        provider: _,
        io,
        directory,
        _input,
    } = f;
    drop(runtime);
    assert!(DatabaseLock::acquire(&directory, &io, IoContext::commit_recovery()).is_err());
    let fence = std::thread::spawn(move || capture.complete())
        .join()
        .unwrap()
        .unwrap();
    assert!(parent.usage().used > 0);
    assert_eq!(observer.receipt().unwrap().admitted_data_bytes, 202);
    assert!(DatabaseLock::acquire(&directory, &io, IoContext::commit_recovery()).is_err());
    drop(fence);
    assert_eq!(parent.usage().used, 0);
    drop(DatabaseLock::acquire(&directory, &io, IoContext::commit_recovery()).unwrap());
    drop(_input);
}
