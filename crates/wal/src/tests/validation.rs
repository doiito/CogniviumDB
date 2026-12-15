use super::*;
use serde_json::json;

fn seed(directory: &Path) -> SegmentedWal {
    let (mut wal, _) = SegmentedWal::open(directory, 1024).unwrap();
    for seq in 1..=3 {
        wal.append(seq, &[seq as u8; 1024]).unwrap();
    }
    wal
}

#[test]
fn plaintext_writer_rejects_reserved_encrypted_manifest_without_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let wal = seed(directory.path());
    let path = directory.path().join("wal/MANIFEST.json");
    let mut manifest = serde_json::to_value(wal.manifest()).unwrap();
    drop(wal);
    manifest["format_version"] = json!(4);
    fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let before = bytes(directory.path());
    assert_eq!(
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing)
            .unwrap_err()
            .code,
        "INCOMPATIBLE_FORMAT"
    );
    assert_eq!(bytes(directory.path()), before);
}

#[test]
fn wal_readonly_missing_state_is_never_created_or_repaired() {
    let parent = tempfile::tempdir().unwrap();
    let absent = parent.path().join("absent");
    assert!(verify(&absent).is_err());
    assert!(SegmentedWal::open_with_config(&absent, config(), OpenMode::Existing).is_err());
    assert!(!absent.exists());
    for missing in ["MANIFEST.json", "WAL-000001.log", "WAL-000003.log"] {
        let directory = tempfile::tempdir().unwrap();
        drop(seed(directory.path()));
        let path = directory.path().join("wal").join(missing);
        fs::rename(&path, path.with_extension("saved")).unwrap();
        let before = bytes(directory.path());
        assert!(verify(directory.path()).is_err(), "{missing}");
        assert!(
            SegmentedWal::open(directory.path(), 1024).is_err(),
            "{missing}"
        );
        assert!(!path.exists());
        assert_eq!(bytes(directory.path()), before);
    }
    let directory = tempfile::tempdir().unwrap();
    drop(seed(directory.path()));
    fs::rename(
        directory.path().join("wal"),
        directory.path().join("saved-wal"),
    )
    .unwrap();
    assert!(
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing).is_err()
    );
    assert!(!directory.path().join("wal").exists());
}

#[test]
fn immutable_wal_open_rejects_writes_and_torn_tail_without_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let writer = seed(directory.path());
    let current = writer.current_path();
    let expected_head = writer.head();
    writer.sync().unwrap();
    drop(writer);
    let before = bytes(directory.path());
    let (mut readonly, frames) =
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::ExistingReadOnly)
            .unwrap();
    assert_eq!(readonly.head(), expected_head);
    assert_eq!(frames.len(), expected_head as usize);
    readonly.sync().unwrap();
    assert_eq!(
        readonly
            .append(expected_head + 1, b"forbidden")
            .unwrap_err()
            .code,
        "WAL_READ_ONLY"
    );
    assert_eq!(
        readonly
            .append_offline_deferred(expected_head + 1, b"forbidden")
            .unwrap_err()
            .code,
        "WAL_READ_ONLY"
    );
    assert_eq!(readonly.rotate().unwrap_err().code, "WAL_READ_ONLY");
    assert_eq!(
        readonly.reconcile_unreferenced_segments().unwrap_err().code,
        "WAL_READ_ONLY"
    );
    drop(readonly);
    assert_eq!(bytes(directory.path()), before);

    let mut current_file = OpenOptions::new().append(true).open(&current).unwrap();
    current_file.write_all(b"incomplete").unwrap();
    current_file.sync_all().unwrap();
    let torn = bytes(directory.path());
    assert_eq!(
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::ExistingReadOnly,)
            .unwrap_err()
            .code,
        "WAL_READ_ONLY_TAIL"
    );
    assert_eq!(bytes(directory.path()), torn);
    drop(SegmentedWal::open_with_config(directory.path(), config(), OpenMode::Existing).unwrap());
    assert_eq!(bytes(directory.path()), before);
}

#[test]
fn wal_manifest_structure_and_actual_coverage_fail_closed_without_mutation() {
    for case in 0..26 {
        let directory = tempfile::tempdir().unwrap();
        let wal = seed(directory.path());
        let path = directory.path().join("wal/MANIFEST.json");
        let mut value = serde_json::to_value(wal.manifest()).unwrap();
        drop(wal);
        match case {
            0 => value["format_version"] = json!(3),
            1 => value["generation"] = json!(0),
            2 => value["current_segment_id"] = json!(0),
            3 => value["current_segment_id"] = json!(1),
            4 => value["current_first_commit_seq"] = json!(8),
            5 => value["durable_head"] = json!(9),
            6 => value["sealed"][0]["id"] = json!(0),
            7 => value["sealed"][1]["id"] = json!(1),
            8 => value["sealed"][0]["first_commit_seq"] = json!(2),
            9 => value["sealed"][0]["last_commit_seq"] = json!(0),
            10 => value["sealed"][1]["last_commit_seq"] = json!(u64::MAX),
            11 => value["sealed"][0]["bytes"] = json!(0),
            12 => {
                value["sealed"][0]["bytes"] =
                    json!(value["sealed"][0]["bytes"].as_u64().unwrap() + 1)
            }
            13 => value["sealed"][0]["digest"]["algorithm"] = json!("unknown"),
            14 => value["sealed"][0]["digest"]["value"] = json!("A".repeat(64)),
            15 => value["sealed"][1]["previous_digest"] = serde_json::Value::Null,
            16 => value["sealed"][0]["previous_digest"] = value["sealed"][0]["digest"].clone(),
            17 => {
                // Structurally contiguous but claims two frames in a one-frame segment.
                value["sealed"][1]["last_commit_seq"] = json!(3);
                value["durable_head"] = json!(3);
                value["current_first_commit_seq"] = json!(4);
            }
            18 => value["current_frame_version"] = json!(1),
            19 => value["current_frame_version"] = json!(3),
            20 => {
                value
                    .as_object_mut()
                    .unwrap()
                    .remove("current_frame_version");
            }
            21 => value["sealed"][0]["frame_version"] = json!(3),
            22 => {
                value["sealed"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("frame_version");
            }
            23 => {
                value["format_version"] = json!(1);
                value["current_frame_version"] = json!(1);
            }
            24 => value["sealed"][0]["frame_version"] = json!(1),
            25 => value["sealed"][0]["bytes"] = json!(39),
            _ => unreachable!(),
        }
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
        let before = bytes(directory.path());
        assert!(verify(directory.path()).is_err(), "case {case}");
        assert!(
            SegmentedWal::open(directory.path(), 1024).is_err(),
            "case {case}"
        );
        assert_eq!(bytes(directory.path()), before, "case {case}");
    }
}

#[test]
fn wal_pre_io_capacity_and_counter_rejection_keeps_writer_healthy() {
    for case in 0..6 {
        let directory = tempfile::tempdir().unwrap();
        let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
        wal.append(1, &[1; 1024]).unwrap();
        match case {
            0 => wal.last_seq = u64::MAX,
            1 => wal.valid_len = u64::MAX,
            2 => wal.manifest.generation = u64::MAX,
            3 => fs::write(files::segment_path(&wal.directory, u64::MAX), b"orphan").unwrap(),
            4 => {
                wal.append(2, &[2; 1024]).unwrap();
                wal.config.max_sealed_segments = 1;
            }
            5 => wal.config.max_directory_entries = 3,
            _ => unreachable!(),
        }
        let before = bytes(directory.path());
        let seq = wal.last_seq.saturating_add(1);
        assert_eq!(
            wal.append(seq, b"candidate").unwrap_err().code,
            "WAL_BACKPRESSURE",
            "{case}"
        );
        assert!(wal.health().is_healthy(), "{case}");
        assert_eq!(bytes(directory.path()), before, "{case}");
    }
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    let before = bytes(directory.path());
    assert_eq!(
        wal.append(2, b"gap").unwrap_err().code,
        "COMMIT_SEQUENCE_GAP"
    );
    assert!(wal.set_recovered_head(42).is_err());
    assert_eq!(wal.head(), 0);
    assert!(wal.health().is_healthy());
    assert_eq!(bytes(directory.path()), before);
    wal.append(1, b"valid retry").unwrap();
}

#[test]
fn wal_frame_and_encoded_manifest_capacity_are_admitted_before_any_io() {
    let directory = tempfile::tempdir().unwrap();
    let mut constrained = config();
    constrained.max_manifest_bytes = 1024;
    let (mut wal, _) =
        SegmentedWal::open_with_config(directory.path(), constrained, OpenMode::InitializeEmpty)
            .unwrap();
    let before = bytes(directory.path());
    assert_eq!(
        wal.append(1, &vec![0; frame::MAX_FRAME_BYTES as usize + 1])
            .unwrap_err()
            .code,
        "FRAME_TOO_LARGE"
    );
    assert!(wal.health().is_healthy());
    assert_eq!(bytes(directory.path()), before);
    let mut rejected = false;
    for seq in 1..=10 {
        let before = bytes(directory.path());
        match wal.append(seq, &[1; 1024]) {
            Ok(()) => {}
            Err(error) => {
                assert_eq!(error.code, "WAL_BACKPRESSURE");
                assert!(wal.health().is_healthy());
                assert_eq!(wal.head(), seq - 1);
                assert_eq!(bytes(directory.path()), before);
                rejected = true;
                break;
            }
        }
    }
    assert!(
        rejected,
        "fixture reaches the actual encoded Manifest budget"
    );
}

#[test]
fn wal_nonempty_initialization_and_metadata_budgets_never_mutate_state() {
    let directory = tempfile::tempdir().unwrap();
    drop(seed(directory.path()));
    let before = bytes(directory.path());
    assert!(
        SegmentedWal::open_with_config(directory.path(), config(), OpenMode::InitializeEmpty)
            .is_err()
    );
    let mut constrained = config();
    constrained.max_sealed_segments = 1;
    assert!(inspect(directory.path(), &constrained).is_err());
    constrained.max_sealed_segments = 2;
    constrained.max_directory_entries = 5;
    fs::write(directory.path().join("wal/orphan-a"), b"preserve").unwrap();
    fs::write(directory.path().join("wal/orphan-b"), b"preserve").unwrap();
    assert!(inspect(directory.path(), &constrained).is_err());
    for (name, original) in before {
        assert_eq!(
            fs::read(directory.path().join("wal").join(name)).unwrap(),
            original
        );
    }

    let directory = tempfile::tempdir().unwrap();
    drop(SegmentedWal::open(directory.path(), 1024).unwrap());
    let manifest = directory.path().join("wal/MANIFEST.json");
    OpenOptions::new()
        .append(true)
        .open(&manifest)
        .unwrap()
        .write_all(&[b' '; 2048])
        .unwrap();
    let before = bytes(directory.path());
    constrained = config();
    constrained.max_manifest_bytes = 1024;
    assert_eq!(
        inspect(directory.path(), &constrained).unwrap_err().code,
        "WAL_BACKPRESSURE"
    );
    assert_eq!(bytes(directory.path()), before);
}

#[cfg(unix)]
#[test]
fn wal_non_regular_and_noncanonical_names_are_rejected() {
    use std::{
        ffi::OsString,
        os::unix::{ffi::OsStringExt, fs::symlink},
    };
    for name in [
        OsString::from("unknown"),
        OsString::from("WAL-1.log"),
        OsString::from("WAL-000000.log"),
        OsString::from_vec(vec![0xff]),
    ] {
        let directory = tempfile::tempdir().unwrap();
        drop(SegmentedWal::open(directory.path(), 1024).unwrap());
        fs::write(directory.path().join("wal").join(name), b"preserve").unwrap();
        assert!(verify(directory.path()).is_err());
    }
    for is_directory in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        drop(SegmentedWal::open(directory.path(), 1024).unwrap());
        let path = directory.path().join("wal/unexpected");
        if is_directory {
            fs::create_dir(path).unwrap();
        } else {
            symlink(directory.path().join("missing"), path).unwrap();
        }
        assert!(verify(directory.path()).is_err());
        assert!(SegmentedWal::open(directory.path(), 1024).is_err());
        assert!(!directory.path().join("missing").exists());
    }
}
