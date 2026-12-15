//! Real startup, cryptographic history and original root/account capabilities.
use super::super::{
    root_upgrade_fixture::{Closed, Fixture},
    tests::replay_resources,
};
use super::*;
use cognivium_common::database_format::ENCRYPTED_ROOT_V2;
use cognivium_resource_governor::DeviceIoOperationLimits;
use std::{collections::BTreeMap, time::Duration};

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn files(path: &Path) -> BTreeMap<PathBuf, [u8; 32]> {
    fn visit(path: &Path, out: &mut BTreeMap<PathBuf, [u8; 32]>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let p = entry.path();
            let m = fs::symlink_metadata(&p).unwrap();
            if m.is_dir() {
                visit(&p, out);
            } else if m.is_file() {
                out.insert(
                    p,
                    *blake3::hash(&fs::read(entry.path()).unwrap()).as_bytes(),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(path, &mut result);
    result
}
fn closed(legacy: bool, nonzero: bool) -> Closed {
    let f = Fixture::new(legacy);
    if nonzero {
        f.ingest("before-upgrade-debt");
    }
    f.close()
}
fn pending(f: &Closed, n: usize) {
    fs::write(f.directory.join(TEMPORARY), &ENCRYPTED_ROOT_V3[..n]).unwrap();
}
fn lock(f: &Closed) -> DatabaseLock {
    DatabaseLock::acquire(&f.directory, &f.io, IoContext::commit_recovery()).unwrap()
}
fn operation(
    f: &Closed,
    metadata: u64,
    deadline: Deadline,
) -> (
    DeviceIoGovernor,
    cognivium_resource_governor::DeviceIoOperationObserver,
) {
    f.io.observe_operation(
        &SharedMemoryBudget::new(512),
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 64 * 1024 * 1024,
            maximum_metadata_operations: metadata,
        },
        deadline,
    )
    .unwrap()
}

#[test]
fn every_prefix_recovers_actual_zero_and_nonempty_heads_without_upgrading_format() {
    let _physical = physical();
    for legacy in [true, false] {
        for nonzero in [false, true] {
            for n in 0..=50 {
                let f = closed(legacy, nonzero);
                pending(&f, n);
                let before = fs::read(f.directory.join("FORMAT")).unwrap();
                let runtime = f.reopen().unwrap();
                let metrics = runtime.metrics_snapshot().unwrap();
                let head = u64::from(nonzero);
                assert_eq!(
                    (metrics.wal_head, metrics.storage_head, metrics.state_head),
                    (head, head, head)
                );
                assert!(metrics.ready);
                assert!(!f.directory.join(TEMPORARY).exists());
                assert_eq!(fs::read(f.directory.join("FORMAT")).unwrap(), before);
                drop(runtime);
                assert_eq!(f.parent.usage().used, 0);
            }
        }
    }
}

#[test]
fn invalid_prefix_links_and_identity_refuse_without_deleting_original_inputs() {
    let _physical = physical();
    for variant in 0..8 {
        let f = closed(true, false);
        let path = f.directory.join(TEMPORARY);
        pending(&f, 25);
        match variant {
            0 => fs::write(&path, b"unknown").unwrap(),
            1 => fs::write(&path, [b'x'; 51]).unwrap(),
            2 => fs::hard_link(&path, f.directory.join("extra-link")).unwrap(),
            3 => {
                fs::rename(&path, f.directory.join("saved-prefix")).unwrap();
                std::os::unix::fs::symlink("saved-prefix", &path).unwrap();
            }
            4 => {
                fs::remove_file(&path).unwrap();
                fs::create_dir(&path).unwrap();
            }
            5 => fs::write(f.directory.join("DATABASE_ID"), [0u8; 24]).unwrap(),
            6 => fs::write(f.directory.join("FORMAT"), [b'x'; 50]).unwrap(),
            7 => {
                fs::remove_file(&path).unwrap();
                rustix::fs::mknodat(
                    rustix::fs::CWD,
                    &path,
                    rustix::fs::FileType::Fifo,
                    rustix::fs::Mode::from_raw_mode(0o600),
                    0,
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        let before = files(&f.directory);
        assert!(f.replayed().is_err());
        assert_eq!(files(&f.directory), before);
        assert!(fs::symlink_metadata(&path).is_ok());
        assert_eq!(f.parent.usage().used, 0);
    }
}

#[test]
fn actual_selected_wal_authentication_failure_cannot_delete_valid_prefix() {
    let _physical = physical();
    for nonzero in [false, true] {
        let f = closed(true, nonzero);
        pending(&f, 50);
        let path = f.directory.join("wal/MANIFEST.head");
        let mut bytes = fs::read(&path).unwrap();
        let n = bytes.len() - 1;
        bytes[n] ^= 0x80;
        fs::write(&path, &bytes).unwrap();
        let before = files(&f.directory);
        assert!(f.replayed().is_err());
        assert_eq!(files(&f.directory), before);
        assert_eq!(
            fs::read(f.directory.join(TEMPORARY)).unwrap(),
            ENCRYPTED_ROOT_V3
        );
    }
}

#[test]
fn installed_readonly_rejects_pending_and_preserves_every_original_file() {
    let _physical = physical();
    for legacy in [true, false] {
        for nonzero in [false, true] {
            let f = closed(legacy, nonzero);
            pending(&f, 1);
            let before = files(&f.directory);
            let config = f.config();
            let resources = f.resources();
            let memory = MemoryConsolidationMemory::new_replay(f.parent.clone());
            let result = EncryptedBootstrap::open_installed_read_only(
                &config,
                &resources,
                &replay_resources(&config, &f.parent, &memory),
                u64::from(nonzero),
            );
            assert!(result.is_err());
            assert_eq!(files(&f.directory), before);
            assert_eq!(f.parent.usage().used, 0);
        }
    }
}

#[test]
fn original_account_and_earliest_deadline_survive_inspection_scope_and_thread_handoff() {
    let _physical = physical();
    for expired in [false, true] {
        let f = closed(true, false);
        pending(&f, 49);
        let root = lock(&f);
        let resources = f.resources();
        let deadline = Deadline::after(Duration::from_secs(if expired { 1 } else { 30 }));
        let (op, observer) = operation(&f, 4096, deadline);
        let debt = op
            .run_with_inherited_deadline(None, || Ok(inspect(&root, &f.directory, &resources)))
            .unwrap()
            .unwrap()
            .unwrap();
        let before = observer.receipt().unwrap();
        if expired {
            std::thread::sleep(deadline.remaining());
        }
        let resource_ref = &resources;
        let result = std::thread::scope(|scope| {
            scope
                .spawn(move || debt.repair_zero(resource_ref))
                .join()
                .unwrap()
        });
        if expired {
            assert!(result.is_err());
            assert_eq!(observer.receipt().unwrap(), before);
            assert!(f.directory.join(TEMPORARY).exists());
        } else {
            assert_eq!(result.unwrap().head, 0);
            assert!(observer.receipt().unwrap().metadata_operations > before.metadata_operations);
            assert!(!f.directory.join(TEMPORARY).exists());
        }
    }
}

#[test]
fn every_cleanup_boundary_error_and_unwind_has_no_authenticated_removal_receipt() {
    let _physical = physical();
    for unwind in [false, true] {
        for point in [
            RepairPoint::Authenticated,
            RepairPoint::Checked,
            RepairPoint::Deleted,
            RepairPoint::DirectorySynced,
            RepairPoint::Verified,
        ] {
            let f = closed(true, false);
            pending(&f, 25);
            let root = lock(&f);
            let resources = f.resources();
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let hook = |actual| {
                    if actual == point {
                        if unwind {
                            panic!("upgrade cleanup unwind {point:?}");
                        }
                        return Err(Error::Io(std::io::Error::from_raw_os_error(5)));
                    }
                    Ok(())
                };
                let mut debt = inspect(&root, &f.directory, &resources).unwrap().unwrap();
                debt.hook = Some(&hook);
                debt.repair_zero(&resources).map(drop)
            }));
            if unwind {
                assert!(failed.is_err());
            } else {
                assert!(failed.unwrap().is_err());
            }
            let removed = matches!(
                point,
                RepairPoint::Deleted | RepairPoint::DirectorySynced | RepairPoint::Verified
            );
            assert_eq!(!f.directory.join(TEMPORARY).exists(), removed);
            assert_eq!(
                fs::read(f.directory.join("FORMAT")).unwrap(),
                ENCRYPTED_ROOT_V2
            );
        }
    }
}

#[test]
fn changed_marker_prefix_inode_or_directory_is_never_retired_from_an_old_inspection() {
    let _physical = physical();
    for variant in 0..4 {
        let f = closed(true, false);
        pending(&f, 25);
        let root = lock(&f);
        let resources = f.resources();
        let moved = f.directory.with_file_name("original-db");
        let hook = |point| {
            if point == RepairPoint::Authenticated {
                match variant {
                    0 => fs::write(f.directory.join("FORMAT"), ENCRYPTED_ROOT_V3).unwrap(),
                    1 => fs::write(f.directory.join(TEMPORARY), [b'x'; 25]).unwrap(),
                    2 => {
                        fs::rename(
                            f.directory.join(TEMPORARY),
                            f.directory.join("original-prefix"),
                        )
                        .unwrap();
                        pending(&f, 25);
                    }
                    3 => {
                        fs::rename(&f.directory, &moved).unwrap();
                        fs::create_dir(&f.directory).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
            Ok(())
        };
        let mut debt = inspect(&root, &f.directory, &resources).unwrap().unwrap();
        debt.hook = Some(&hook);
        assert!(debt.repair_zero(&resources).is_err());
        assert!(if variant == 3 {
            moved.join(TEMPORARY).exists()
        } else {
            f.directory.join(TEMPORARY).exists()
        });
    }
}

#[test]
fn original_metadata_cutoffs_and_shared_readonly_scopes_cannot_refill_cleanup_work() {
    let _physical = physical();
    let f = closed(true, false);
    pending(&f, 1);
    let root = lock(&f);
    let resources = f.resources();
    let (op, observer) = operation(&f, 4096, Deadline::unbounded());
    let debt = op
        .run_with_inherited_deadline(None, || Ok(inspect(&root, &f.directory, &resources)))
        .unwrap()
        .unwrap()
        .unwrap();
    debt.repair_zero(&resources).unwrap();
    let maximum = observer.receipt().unwrap().metadata_operations;
    drop(root);
    eprintln!("root-upgrade-debt original_metadata_cutoffs={maximum}");
    for limit in 1..maximum {
        let f = closed(true, false);
        pending(&f, 1);
        let root = lock(&f);
        let resources = f.resources();
        let (op, observer) = operation(&f, limit, Deadline::unbounded());
        let result = op
            .run_with_inherited_deadline(None, || {
                Ok(inspect(&root, &f.directory, &resources)
                    .and_then(|pending| pending.ok_or_else(incompatible)?.repair_zero(&resources)))
            })
            .unwrap();
        assert!(result.is_err(), "limit={limit}");
        assert!(observer.receipt().unwrap().metadata_operations <= limit);
    }
    let empty = closed(true, false);
    pending(&empty, 1);
    let root = lock(&empty);
    let resources = empty.resources();
    let (op, observer) = operation(&empty, 1, Deadline::unbounded());
    cognivium_resource_governor::stream_io::metadata_operation_until(
        &op,
        IoContext::commit_recovery(),
        Deadline::unbounded(),
        || fs::symlink_metadata(empty.directory.join("FORMAT")),
    )
    .unwrap();
    let result = op
        .run_with_inherited_deadline(None, || Ok(inspect(&root, &empty.directory, &resources)))
        .unwrap();
    assert!(result.is_err());
    assert_eq!(observer.receipt().unwrap().metadata_operations, 1);
    assert!(empty.directory.join(TEMPORARY).exists());
    drop(root);
    let f = closed(true, false);
    pending(&f, 1);
    let resources = f.resources();
    let shared = DatabaseLock::acquire_with_mode(
        &f.directory,
        &f.io,
        IoContext::commit_recovery(),
        DatabaseLockMode::ExistingReadOnly,
    )
    .unwrap();
    assert!(
        matches!(inspect(&shared,&f.directory,&resources),Err(Error::CodedConflict{ref code,..}) if code=="DATABASE_ROOT_EXCLUSIVE_REQUIRED")
    );
    drop(shared);
    let root = lock(&f);
    let (op, _) =
        f.io.observe_read_operation(
            &SharedMemoryBudget::new(512),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 64 * 1024 * 1024,
                maximum_metadata_operations: 4096,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let result = op
        .run_with_inherited_deadline(None, || Ok(inspect(&root, &f.directory, &resources)))
        .unwrap();
    assert!(
        matches!(result,Err(Error::CodedConflict{ref code,..}) if code=="IO_OPERATION_READ_ONLY")
    );
    assert!(f.directory.join(TEMPORARY).exists());
}
