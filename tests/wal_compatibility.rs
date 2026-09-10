//! Independent legacy payload/byte fixtures, default CLI CRC policies and snapshot preservation.
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};
use cognivium_testkit::{
    process::{ChildGuard, run},
    wal_fixture::legacy_database,
};
use cognivium_wal::{SegmentedWal, WalConfig, inspect};
use cogniviumdb::{Database, DatabaseConfig, model::ResourceWriteRequest};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::{Command, Stdio},
};

const LEGACY_RECORD: &[u8] = include_bytes!("fixtures/wal-v1-resource.json");

fn seed(directory: &Path, sealed: bool) {
    let records = [LEGACY_RECORD];
    legacy_database(
        directory,
        if sealed { &records } else { &[] },
        if sealed { &[] } else { &records },
    )
    .unwrap();
    // These root format bytes are unchanged; the WAL Manifest owns the v1/v2 boundary.
    fs::write(directory.join("FORMAT"), b"cogniviumdb\nformat=1\nwal=1\n").unwrap();
    fs::write(directory.join("CURRENT"), b"wal/MANIFEST.json\n").unwrap();
}

fn wal_bytes(directory: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

fn cli_verify(directory: &Path, policy: &str) {
    assert!(
        run(Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
            .args(["verify", "--crc32-kernel", policy, "--data-dir"])
            .arg(directory))
        .unwrap()
        .success()
    );
}

#[test]
fn wal_legacy_fixture_cutover_history_idempotency_backup_and_cli_crc_policies() {
    let legacy_request: ResourceWriteRequest = serde_json::from_value(json!({
        "id":"legacy-resource", "payload":{"kind":"resource", "iri":"urn:legacy-resource", "scope":"test"},
        "attributes":{"origin":"legacy"}
    })).unwrap();
    for adaptive in [false, true] {
        for filtered in [false, true] {
            for sealed in [false, true] {
                let directory = tempfile::tempdir().unwrap();
                let source = directory.path().join("source");
                seed(&source, sealed);
                let original = wal_bytes(&source);
                for policy in ["auto", "portable"] {
                    cli_verify(&source, policy);
                }
                assert_eq!(wal_bytes(&source), original);
                let mut config = DatabaseConfig::new(&source);
                config.wal.segment_bytes = 1024;
                config.storage.columnar.payload_compression = if adaptive {
                    PayloadCompression::AdaptiveZstdLevel1
                } else {
                    PayloadCompression::Raw
                };
                config.storage.columnar.point_filter = if filtered {
                    PointFilterPolicy::blocked_bloom12()
                } else {
                    PointFilterPolicy::Off
                };
                config.storage.columnar.max_cached_row_group_bytes = 1;
                let db = Database::open(config.clone()).unwrap();
                assert_eq!(db.metrics().unwrap().wal.manifest_format_version, 1);
                assert_eq!(
                    db.resource("tenant", "legacy-resource", None)
                        .unwrap()
                        .version,
                    1
                );
                assert!(
                    db.upsert_resource("tenant", "legacy-key", &legacy_request)
                        .unwrap()
                        .idempotent_replay
                );
                assert_eq!(
                    wal_bytes(&source),
                    original,
                    "idempotent replay must not upgrade"
                );
                db.checkpoint().unwrap();
                let mut update = legacy_request.clone();
                update.expected_version = Some(1);
                update
                    .attributes
                    .insert("compressible".into(), json!("z".repeat(4096)));
                let response = db.upsert_resource("tenant", "new-key", &update).unwrap();
                assert_eq!(response.commit_seq, 2);
                assert!(!response.idempotent_replay);
                let metrics = db.metrics().unwrap().wal;
                assert_eq!(
                    (
                        metrics.manifest_format_version,
                        metrics.current_frame_version,
                        metrics.legacy_sealed_segments
                    ),
                    (3, 2, 0)
                );
                db.checkpoint().unwrap();
                let backup = directory.path().join("backup");
                assert_eq!(db.backup(&backup).unwrap().commit_seq, 2);
                drop(db);
                for path in [&source, &backup] {
                    for policy in ["auto", "portable"] {
                        cli_verify(path, policy);
                    }
                    let mut restored_config = config.clone();
                    restored_config.data_dir = path.clone();
                    let db = Database::open(restored_config).unwrap();
                    assert_eq!(
                        db.resource("tenant", "legacy-resource", Some(1))
                            .unwrap()
                            .version,
                        1
                    );
                    assert_eq!(
                        db.resource("tenant", "legacy-resource", None)
                            .unwrap()
                            .version,
                        2
                    );
                    assert!(
                        db.upsert_resource("tenant", "legacy-key", &legacy_request)
                            .unwrap()
                            .idempotent_replay
                    );
                    assert!(
                        db.upsert_resource("tenant", "new-key", &update)
                            .unwrap()
                            .idempotent_replay
                    );
                    assert_eq!(db.verify().unwrap().commit_seq, 2);
                }
            }
        }
    }
}

#[test]
#[ignore = "requires COGNIVIUM_LEGACY_WRITER built from pinned pre-v2 source"]
fn wal_actual_previous_writer_rejects_v2_manifest_before_any_wal_mutation() {
    let executable =
        std::env::var_os("COGNIVIUM_LEGACY_WRITER").expect("explicit pinned old binary required");
    for cut in [0, 7, 20, 31, usize::MAX] {
        let directory = tempfile::tempdir().unwrap();
        seed(directory.path(), false);
        // Prove this executable can actually open the legacy payload/format before testing rejection.
        assert!(
            run(Command::new(&executable)
                .args(["verify", "--data-dir"])
                .arg(directory.path()))
            .unwrap()
            .success()
        );
        let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
        wal.append(2, b"new format candidate").unwrap();
        let path = wal.current_path();
        drop(wal);
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..cut.min(bytes.len())]).unwrap();
        let before = wal_bytes(directory.path());
        let stderr = directory.path().join("old-writer.stderr");
        let mut old = ChildGuard(
            Command::new(&executable)
                .args(["verify", "--data-dir"])
                .arg(directory.path())
                .stdout(Stdio::null())
                .stderr(fs::File::create(&stderr).unwrap())
                .spawn()
                .unwrap(),
        );
        assert!(!old.wait().unwrap().success());
        assert!(
            fs::read_to_string(stderr)
                .unwrap()
                .contains("unsupported WAL Manifest version")
        );
        assert_eq!(wal_bytes(directory.path()), before, "current tail {cut}");
        assert_eq!(
            inspect(directory.path(), &WalConfig::default())
                .unwrap()
                .recovered_head,
            if cut == usize::MAX { 2 } else { 1 }
        );
    }
}
