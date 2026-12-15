//! Observe both real ciphertexts at the original first file-sync boundary.
use super::*;
use std::cell::Cell;

#[test]
fn control_ciphertexts_are_written_before_slot_sync_and_failed_attempts_reclaim_exactly() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    for panic in [false, true] {
        with_owner(|mut owner, first, f| {
            let selected = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
            let metrics = owner.physical_metrics();
            let observed = Cell::new(false);
            let prepared = owner
                .prepare_delta_freeze(
                    &first,
                    CommitSeq(1),
                    CommitSeq(1),
                    [super::durable_outputs::row("co-staged-output")],
                )
                .unwrap();
            let control = owner
                .prepare_control_publication_with_outputs(
                    Some(&first),
                    &prepared.manifest,
                    None,
                    prepared.prepared_data_outputs(),
                )
                .unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                owner.publish_prepared_control(control, &|point| {
                    if point != FaultPoint::SlotFileSynced {
                        return Ok(());
                    }
                    let heads: Vec<_> = fs::read_dir(f.path.join("base"))
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .filter(|path| {
                            path.file_name()
                                .unwrap()
                                .to_string_lossy()
                                .starts_with(".MANIFEST.head.tmp-")
                        })
                        .collect();
                    assert_eq!(heads.len(), 1, "HEAD ciphertext was not staged with Slot");
                    assert!(!fs::read(&heads[0]).unwrap().is_empty());
                    assert_eq!(
                        fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                        selected
                    );
                    assert_eq!(metrics.snapshot().unwrap().1, disk_total(f.path));
                    observed.set(true);
                    if panic {
                        panic!("both Control ciphertexts staged before original first sync");
                    }
                    Err(StableError::new(
                        "CONTROL_STAGED_FAULT",
                        "original Slot sync",
                    ))
                })
            }));
            assert!(
                observed.get(),
                "unrelated panic cannot satisfy the contract"
            );
            if panic {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap_err().code, "CONTROL_STAGED_FAULT");
            }
            assert!(owner.recovery_status().recovery_required);
            assert_eq!(
                fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                selected
            );
            assert_eq!(metrics.snapshot().unwrap().1, disk_total(f.path));
            drop((prepared, owner));
            let (mut reopened, manifest) = f.reopen();
            assert_eq!(manifest, first);
            assert_owner_bytes(&reopened, &manifest, f.path);
            assert_eq!(
                reopened.reclaim_orphans(&manifest).unwrap().removed_files,
                3
            );
            assert_owner_bytes(&reopened, &manifest, f.path);
        });
    }
}

#[test]
fn control_only_uses_sequential_peak_and_failure_reclaims_only_slot_temporary() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    for panic in [false, true] {
        with_owner(|mut owner, first, f| {
            let selected = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
            let metrics = owner.physical_metrics();
            let next = next_generation(&first);
            let observed = Cell::new(false);
            let result = catch_unwind(AssertUnwindSafe(|| {
                owner.publish_with_hook(Some(&first), &next, &|point| {
                    if point != FaultPoint::SlotFileSynced {
                        return Ok(());
                    }
                    assert!(!super::control_write_peak::has_head_temp(f.path));
                    assert_eq!(
                        fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                        selected
                    );
                    assert_eq!(metrics.snapshot().unwrap().1, disk_total(f.path));
                    observed.set(true);
                    if panic {
                        panic!("sequential Control fault at original Slot sync");
                    }
                    Err(StableError::new(
                        "CONTROL_SEQUENTIAL_FAULT",
                        "original Slot sync",
                    ))
                })
            }));
            assert!(
                observed.get(),
                "unrelated panic cannot satisfy the contract"
            );
            if panic {
                assert!(result.is_err());
            } else {
                assert_eq!(
                    result.unwrap().unwrap_err().code,
                    "CONTROL_SEQUENTIAL_FAULT"
                );
            }
            assert!(owner.recovery_status().recovery_required);
            assert_eq!(
                fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                selected
            );
            assert_eq!(metrics.snapshot().unwrap().1, disk_total(f.path));
            drop(owner);
            let (mut reopened, manifest) = f.reopen();
            assert_eq!(manifest, first);
            assert_owner_bytes(&reopened, &manifest, f.path);
            assert_eq!(
                reopened.reclaim_orphans(&manifest).unwrap().removed_files,
                1
            );
            assert_owner_bytes(&reopened, &manifest, f.path);
        });
    }
}
