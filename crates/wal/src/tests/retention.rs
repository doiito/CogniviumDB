use super::*;
use cognivium_common::Digest;

fn anchor(head: u64) -> WalRetentionAnchor {
    WalRetentionAnchor {
        commit_seq: head,
        provider: "local-recovery-pack-v1".into(),
        artifact_path: "recovery/PACK-00000000000000000001.cvpack".into(),
        artifact_format_version: 1,
        artifact_bytes: 1234,
        artifact_digest: Digest::blake3(b"pack"),
        first_commit_seq: 1,
        last_commit_seq: head,
        record_count: head,
        provider_descriptor: serde_json::json!({"page_decoded_bytes":65536}),
    }
}

fn populated(path: &Path) -> SegmentedWal {
    let (mut wal, _) =
        SegmentedWal::open_with_config(path, config(), OpenMode::InitializeEmpty).unwrap();
    for seq in 1..=20 {
        wal.append(seq, &[seq as u8; 256]).unwrap();
    }
    assert!(!wal.manifest().sealed.is_empty());
    wal
}

#[test]
fn readonly_open_preserves_retired_segments_and_rejects_retention_publication() {
    let directory = tempfile::tempdir().unwrap();
    let mut writer = populated(directory.path());
    let retired = writer.advance_retention(anchor(20)).unwrap();
    assert!(!retired.retired_segments.is_empty());
    drop(writer);

    let before = bytes(directory.path());
    let (mut readonly, frames) =
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::ExistingReadOnly)
            .unwrap();
    assert_eq!(readonly.head(), 20);
    assert!(frames.is_empty());
    assert_eq!(
        readonly.advance_retention(anchor(20)).unwrap_err().code,
        "WAL_READ_ONLY"
    );
    assert_eq!(
        readonly.reconcile_unreferenced_segments().unwrap_err().code,
        "WAL_READ_ONLY"
    );
    drop(readonly);
    assert_eq!(bytes(directory.path()), before);
}

#[test]
fn retention_manifest_re_roots_contiguous_tail_and_survives_rotations() {
    let directory = tempfile::tempdir().unwrap();
    let mut wal = populated(directory.path());
    let retired = wal.advance_retention(anchor(20)).unwrap();
    assert!(!retired.retired_segments.is_empty());
    assert_eq!(wal.head(), 20);
    assert_eq!(wal.manifest().format_version, 3);
    assert_eq!(wal.manifest().current_first_commit_seq, 21);
    assert!(wal.manifest().sealed.is_empty());
    assert_eq!(
        inspect(directory.path(), &config()).unwrap().recovered_head,
        20
    );
    drop(wal);

    let (mut wal, frames) =
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing).unwrap();
    assert!(frames.is_empty());
    assert_eq!(wal.head(), 20);
    assert!(
        wal.advance_retention(anchor(20))
            .unwrap()
            .retired_segments
            .is_empty()
    );
    for seq in 21..=40 {
        wal.append(seq, &[seq as u8; 256]).unwrap();
    }
    assert_eq!(wal.manifest().format_version, 3);
    assert!(
        wal.manifest()
            .sealed
            .first()
            .unwrap()
            .previous_digest
            .is_none()
    );
    drop(wal);
    let inspection = inspect(directory.path(), &config()).unwrap();
    assert_eq!(inspection.recovered_head, 40);
    assert_eq!(inspection.frames.first().unwrap().commit_seq, 21);
    assert_eq!(inspection.frames.last().unwrap().commit_seq, 40);
    let (wal, frames) =
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing).unwrap();
    assert_eq!((wal.head(), frames.len()), (40, 20));
}

#[test]
fn reclaim_removes_only_manifest_unreferenced_segments_and_syncs_namespace() {
    let directory = tempfile::tempdir().unwrap();
    let mut wal = populated(directory.path());
    let publication = wal.advance_retention(anchor(20)).unwrap();
    assert!(
        publication
            .retired_segments
            .iter()
            .all(|path| path.exists())
    );
    let active = wal.current_path();
    let temporary = files::temporary_path(&wal.directory);
    fs::write(&temporary, b"incomplete manifest").unwrap();
    let report = wal.reconcile_unreferenced_segments().unwrap();
    assert_eq!(
        report.deleted_segments as usize,
        publication.retired_segments.len()
    );
    assert_eq!(report.deleted_temporaries, 1);
    assert_eq!(report.pending_segments, 0);
    assert_eq!(report.pending_temporaries, 0);
    assert!(report.deleted_bytes > 0);
    assert!(active.exists());
    assert!(!temporary.exists());
    assert!(
        publication
            .retired_segments
            .iter()
            .all(|path| !path.exists())
    );
    let namespace = wal.namespace_snapshot();
    assert_eq!(namespace.reconcile_validation_passes, 1);
    assert_eq!(namespace.reconcile_mutation_passes, 1);
    assert_eq!(namespace.deleted_temporaries, 1);
    wal.append(21, b"after-reclaim").unwrap();
    drop(wal);
    let (wal, frames) =
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing).unwrap();
    assert_eq!(wal.head(), 21);
    assert_eq!(frames.len(), 1);
}

#[test]
fn invalid_anchor_is_rejected_before_namespace_or_health_changes() {
    let directory = tempfile::tempdir().unwrap();
    let mut wal = populated(directory.path());
    for case in 0..10 {
        let mut candidate = anchor(20);
        match case {
            0 => candidate.commit_seq = 19,
            1 => candidate.provider.clear(),
            2 => candidate.provider = "bad/provider".into(),
            3 => candidate.artifact_path = "../pack".into(),
            4 => candidate.artifact_format_version = 0,
            5 => candidate.artifact_bytes = 0,
            6 => candidate.artifact_digest.algorithm = "other".into(),
            7 => candidate.first_commit_seq = 2,
            8 => candidate.record_count = 19,
            9 => candidate.provider_descriptor = serde_json::Value::Null,
            _ => unreachable!(),
        }
        let before = bytes(directory.path());
        assert!(wal.advance_retention(candidate).is_err(), "case {case}");
        assert_eq!(bytes(directory.path()), before);
        assert!(wal.health().is_healthy());
    }
}

#[test]
fn every_retention_error_or_unwind_recovers_exactly_old_or_new_root() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::RETENTION {
            let directory = tempfile::tempdir().unwrap();
            let mut wal = populated(directory.path());
            let controller = wal.fault_controller();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                wal.advance_retention(anchor(20))
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            drop(wal);
            let (mut reopened, frames) =
                SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing)
                    .unwrap();
            assert_eq!(reopened.head(), 20);
            match reopened.retention_anchor() {
                Some(value) => {
                    assert_eq!(value, &anchor(20));
                    assert!(frames.is_empty());
                }
                None => assert_eq!(frames.len(), 20),
            }
            reopened.append(21, b"after-recovery").unwrap();
            assert_eq!(reopened.head(), 21);
        }
    }
}

#[test]
fn serialized_v3_requires_anchor_and_rejects_old_manifest_with_anchor() {
    let directory = tempfile::tempdir().unwrap();
    let mut wal = populated(directory.path());
    wal.advance_retention(anchor(20)).unwrap();
    drop(wal);
    let path = directory.path().join("wal/MANIFEST.json");
    let original: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for (version, remove_anchor) in [(3, true), (2, false), (1, false)] {
        let mut value = original.clone();
        value["format_version"] = version.into();
        if remove_anchor {
            value.as_object_mut().unwrap().remove("retention_anchor");
        }
        fs::write(&path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
        assert!(inspect(directory.path(), &config()).is_err());
    }
}
