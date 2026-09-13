use super::*;
use cognivium_testkit::{
    process::copy_tree,
    wal_fixture::{legacy_database, legacy_frame, v2_frame},
};

#[test]
fn wal_legacy_readonly_open_and_first_append_atomic_cutover() {
    for sealed_count in 0..=2 {
        for current_count in 0..=2 {
            let directory = tempfile::tempdir().unwrap();
            let sealed = vec![b"sealed".as_slice(); sealed_count];
            let current = vec![b"current".as_slice(); current_count];
            legacy_database(directory.path(), &sealed, &current).unwrap();
            let original = bytes(directory.path());
            let head = (sealed_count + current_count) as u64;
            let before = inspect(directory.path(), &config()).unwrap();
            assert_eq!(before.manifest.format_version, 1);
            assert_eq!(before.recovered_head, head);
            for (index, frame) in before.frames.iter().enumerate() {
                assert_eq!(frame.format_version, 1);
                assert_eq!(frame.commit_seq, index as u64 + 1);
            }
            let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
            assert_eq!(bytes(directory.path()), original, "open must not upgrade");
            let old_current = wal.manifest().current_segment_id;
            wal.append(head + 1, b"v2 business write").unwrap();
            assert_eq!(wal.manifest().format_version, 2);
            assert_eq!(wal.manifest().current_frame_version, 2);
            assert_eq!(wal.manifest().current_segment_id, old_current + 1);
            assert_eq!(
                wal.manifest().sealed.len(),
                sealed_count + usize::from(current_count > 0)
            );
            assert!(
                wal.manifest()
                    .sealed
                    .iter()
                    .all(|segment| segment.frame_version == 1)
            );
            for (name, value) in &original {
                if name != files::MANIFEST_NAME {
                    assert_eq!(fs::read(wal.directory.join(name)).unwrap(), *value);
                }
            }
            drop(wal);
            let (mut wal, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
            assert_eq!(frames.len() as u64, head + 1);
            assert_eq!(frames.last().unwrap().format_version, 2);
            wal.append(head + 2, &[1; 1024]).unwrap();
            wal.append(head + 3, b"rotate v2 after legacy").unwrap();
            assert_eq!(wal.manifest().sealed.last().unwrap().frame_version, 2);
            assert_eq!(verify(directory.path()).unwrap().len() as u64, head + 3);
        }
    }
}

#[test]
fn wal_legacy_complete_header_incomplete_payload_is_ambiguous_and_preserved() {
    let prefix = legacy_frame(b"acknowledged");
    let candidate = legacy_frame(b"uncertain");
    let directory = tempfile::tempdir().unwrap();
    legacy_database(directory.path(), &[], &[]).unwrap();
    let path = directory.path().join("wal/WAL-000001.log");
    for cut in 0..candidate.len() {
        fs::write(&path, [prefix.as_slice(), &candidate[..cut]].concat()).unwrap();
        let original = bytes(directory.path());
        if cut >= 20 {
            let error = inspect(directory.path(), &config()).unwrap_err();
            assert_eq!(error.code, "WAL_LEGACY_TAIL_AMBIGUOUS", "{cut}");
            assert!(!error.retryable);
            assert_eq!(
                SegmentedWal::open(directory.path(), 1024).unwrap_err().code,
                "WAL_LEGACY_TAIL_AMBIGUOUS"
            );
            assert_eq!(bytes(directory.path()), original);
        } else {
            assert_eq!(
                inspect(directory.path(), &config()).unwrap().recovered_head,
                1
            );
            assert_eq!(bytes(directory.path()), original);
            drop(SegmentedWal::open(directory.path(), 1024).unwrap());
            assert_eq!(fs::read(&path).unwrap(), prefix);
        }
    }
    // A complete acknowledged legacy frame whose length was corrupted must never disappear.
    let mut damaged = prefix.clone();
    damaged[8..16].copy_from_slice(&1024_u64.to_le_bytes());
    fs::write(&path, &damaged).unwrap();
    assert_eq!(
        SegmentedWal::open(directory.path(), 1024).unwrap_err().code,
        "WAL_LEGACY_TAIL_AMBIGUOUS"
    );
    assert_eq!(fs::read(&path).unwrap(), damaged);
    // A legacy Manifest must not interpret a v2 frame's first 20 bytes as a legacy header.
    fs::write(&path, v2_frame(1, b"version mismatch")).unwrap();
    let before = bytes(directory.path());
    assert!(SegmentedWal::open(directory.path(), 1024).is_err());
    assert_eq!(bytes(directory.path()), before);
}

#[test]
fn wal_v2_every_header_bit_rejection_preserves_all_namespace_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    wal.append(1, b"acknowledged").unwrap();
    let path = wal.current_path();
    drop(wal);
    let frame = fs::read(&path).unwrap();
    for offset in 0..32 {
        for bit in 0..8 {
            let mut damaged = frame.clone();
            damaged[offset] ^= 1 << bit;
            fs::write(&path, &damaged).unwrap();
            let original = bytes(directory.path());
            assert_eq!(
                inspect(directory.path(), &config()).unwrap_err().code,
                "WAL_CORRUPT"
            );
            assert_eq!(
                SegmentedWal::open(directory.path(), 1024).unwrap_err().code,
                "WAL_CORRUPT"
            );
            assert_eq!(bytes(directory.path()), original, "byte {offset} bit {bit}");
        }
    }
}

#[test]
fn wal_legacy_upgrade_errors_unwinds_and_old_manifest_branches_preserve_prefix() {
    for (sealed, current) in [(0, 0), (1, 0), (1, 1)] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            for point in FaultPoint::ROTATION {
                let parent = tempfile::tempdir().unwrap();
                let directory = parent.path().join("original");
                legacy_database(
                    &directory,
                    &vec![b"sealed".as_slice(); sealed],
                    &vec![b"current".as_slice(); current],
                )
                .unwrap();
                let original = bytes(&directory);
                let head = (sealed + current) as u64;
                let (mut wal, _) = SegmentedWal::open(&directory, 1024).unwrap();
                wal.fault_controller().arm(point, 1, action).unwrap();
                fault_matrix::fails(action, || {
                    wal.append(head + 1, b"not written during failed upgrade")
                });
                assert!(wal.fault_controller().was_triggered(), "{point:?}");
                assert_eq!(wal.head(), head);
                fault_matrix::fenced(&mut wal, &directory);
                drop(wal);
                let after = bytes(&directory);
                assert_eq!(inspect(&directory, &config()).unwrap().recovered_head, head);
                assert_eq!(bytes(&directory), after);
                let rollback = parent.path().join("modeled-old-manifest");
                copy_tree(&directory, &rollback).unwrap();
                fs::write(
                    rollback.join("wal/MANIFEST.json"),
                    &original[files::MANIFEST_NAME],
                )
                .unwrap();
                for path in [&directory, &rollback] {
                    let (mut reopened, frames) = SegmentedWal::open(path, 1024).unwrap();
                    assert_eq!(frames.len() as u64, head);
                    let maximum_occupied = crate::namespace::inventory(
                        &path.join("wal"),
                        &config(),
                        crate::namespace::InventoryMode::Strict,
                        reopened.device_io(),
                        cognivium_resource_governor::IoContext::commit_recovery(),
                        &reopened.namespace,
                    )
                    .unwrap()
                    .next_segment(reopened.manifest().current_segment_id)
                    .unwrap();
                    let legacy = reopened.manifest().format_version == 1;
                    reopened
                        .append(head + 1, b"retry after upgrade recovery")
                        .unwrap();
                    assert_eq!(reopened.manifest().format_version, 2);
                    if legacy {
                        assert_eq!(reopened.manifest().current_segment_id, maximum_occupied);
                    }
                    for (name, value) in &original {
                        if name != files::MANIFEST_NAME {
                            assert_eq!(fs::read(path.join("wal").join(name)).unwrap(), *value);
                        }
                    }
                    assert_eq!(verify(path).unwrap().len() as u64, head + 1);
                }
            }
        }
    }
}

#[test]
fn wal_legacy_cutover_preflight_rejects_without_fence_or_mutation() {
    for case in 0..5 {
        let directory = tempfile::tempdir().unwrap();
        legacy_database(directory.path(), &[b"sealed"], &[b"current"]).unwrap();
        let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
        match case {
            0 => wal.config.max_sealed_segments = 1,
            1 => wal.config.max_directory_entries = 4,
            2 => wal.config.max_manifest_bytes = 1,
            3 => wal.manifest.generation = u64::MAX,
            4 => fs::write(files::segment_path(&wal.directory, u64::MAX), b"orphan").unwrap(),
            _ => unreachable!(),
        }
        let before = bytes(directory.path());
        assert_eq!(
            wal.append(3, b"rejected").unwrap_err().code,
            "WAL_BACKPRESSURE"
        );
        assert!(wal.health().is_healthy());
        assert_eq!(wal.head(), 2);
        assert_eq!(bytes(directory.path()), before);
    }
    // No descriptor is added when the old current is empty; a full sealed budget is legal.
    let directory = tempfile::tempdir().unwrap();
    legacy_database(directory.path(), &[b"sealed"], &[]).unwrap();
    let mut config = config();
    config.max_sealed_segments = 1;
    let (mut wal, _) =
        SegmentedWal::open_with_config(directory.path(), config, OpenMode::Existing).unwrap();
    wal.append(2, b"new v2 current").unwrap();
    assert_eq!(wal.manifest().sealed.len(), 1);
}

#[test]
fn wal_legacy_first_v2_append_errors_and_unwinds_preserve_cutover_and_original_prefix() {
    for empty_current in [false, true] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
                let directory = tempfile::tempdir().unwrap();
                let prefix = [b"acknowledged".as_slice()];
                legacy_database(
                    directory.path(),
                    if empty_current { &prefix } else { &[] },
                    if empty_current { &[] } else { &prefix },
                )
                .unwrap();
                let original = bytes(directory.path());
                let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
                wal.fault_controller().arm(point, 1, action).unwrap();
                fault_matrix::fails(action, || wal.append(2, b"uncertain first v2 write"));
                assert!(wal.fault_controller().was_triggered());
                assert_eq!(
                    wal.manifest().format_version,
                    2,
                    "cutover is already durable"
                );
                fault_matrix::fenced(&mut wal, directory.path());
                drop(wal);
                let before = bytes(directory.path());
                let expected = if index >= 5 { 2 } else { 1 };
                assert_eq!(
                    inspect(directory.path(), &config()).unwrap().recovered_head,
                    expected
                );
                assert_eq!(bytes(directory.path()), before);
                let (mut reopened, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
                assert_eq!(frames[0].payload, b"acknowledged");
                assert_eq!(reopened.manifest().format_version, 2);
                for (name, value) in original {
                    if name != files::MANIFEST_NAME {
                        assert_eq!(fs::read(reopened.directory.join(name)).unwrap(), value);
                    }
                }
                reopened.append(expected + 1, b"controlled retry").unwrap();
                assert_eq!(verify(directory.path()).unwrap().len() as u64, expected + 1);
            }
        }
    }
}
