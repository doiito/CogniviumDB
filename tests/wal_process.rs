#![cfg(feature = "fault-injection")]
//! Process exit and old/new namespace branches are not hardware power-cut tests.
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};
use cognivium_testkit::process::{ChildGuard, copy_tree, http_json, run};
use cognivium_testkit::wal_fixture::legacy_database;
use cognivium_wal::FaultPoint;
use cogniviumdb::{Database, DatabaseConfig};
use std::{fs, path::Path, process::Command};

fn command(path: &Path, mode: &str, operation: &str, point: FaultPoint, head: u64) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-wal-probe"));
    let point = serde_json::to_value(point).unwrap();
    command.arg("--directory").arg(path).args([
        "--mode",
        mode,
        "--operation",
        operation,
        "--point",
        point.as_str().unwrap(),
        "--expected-head",
        &head.to_string(),
    ]);
    command
}

#[test]
fn wal_independent_process_exit_at_every_append_rotation_init_and_recovery_point() {
    for (operation, points) in [
        ("append", FaultPoint::APPEND.as_slice()),
        ("rotation", FaultPoint::ROTATION.as_slice()),
        ("initialization", FaultPoint::INITIALIZATION.as_slice()),
        ("recovery", FaultPoint::RECOVERY.as_slice()),
    ] {
        for (index, point) in points.iter().copied().enumerate() {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("original");
            let old_manifest = if operation != "initialization" {
                assert!(
                    run(&mut command(&path, "seed", operation, point, 0))
                        .unwrap()
                        .success()
                );
                Some(fs::read(path.join("wal/MANIFEST.json")).unwrap())
            } else {
                None
            };
            assert_eq!(
                run(&mut command(&path, "crash", operation, point, 0))
                    .unwrap()
                    .code(),
                Some(86),
                "{operation} {point:?}"
            );
            let expected = match operation {
                "initialization" => 0,
                "append" if index >= 5 => 2,
                _ => 1,
            };
            if operation == "rotation" {
                let rollback = directory.path().join("modeled-old-manifest");
                copy_tree(&path, &rollback).unwrap();
                fs::write(rollback.join("wal/MANIFEST.json"), old_manifest.unwrap()).unwrap();
                assert!(
                    run(&mut command(&rollback, "verify", operation, point, 1))
                        .unwrap()
                        .success()
                );
            }
            assert!(
                run(&mut command(&path, "verify", operation, point, expected))
                    .unwrap()
                    .success(),
                "{operation} {point:?}"
            );
        }
    }
}

#[test]
fn wal_real_http_fence_readiness_and_original_key_restart_matrix() {
    for adaptive in [false, true] {
        for filtered in [false, true] {
            for point in [
                FaultPoint::HeaderPartial,
                FaultPoint::BeforeDataSync,
                FaultPoint::Installed,
            ] {
                let directory = tempfile::tempdir().unwrap();
                let mut config = DatabaseConfig::new(directory.path());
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
                let db = Database::open(config.clone()).unwrap();
                let mut acknowledged: cogniviumdb::model::ResourceWriteRequest = serde_json::from_str(
                    r#"{"id":"acknowledged","payload":{"kind":"resource","iri":"urn:acknowledged","scope":"test"}}"#).unwrap();
                acknowledged
                    .attributes
                    .insert("compressible".into(), serde_json::json!("x".repeat(4096)));
                db.upsert_resource("tenant", "acknowledged", &acknowledged)
                    .unwrap();
                db.checkpoint().unwrap();
                drop(db);
                let mut cmd = command(directory.path(), "serve", "append", point, 1);
                if adaptive {
                    cmd.arg("--adaptive");
                }
                if filtered {
                    cmd.arg("--filtered");
                }
                let mut server = ChildGuard::start(&mut cmd).unwrap();
                let address = server.first_line().unwrap();
                let request = |method, path, key, body| {
                    http_json(address.trim(), "test-key-wal", method, path, key, body).unwrap()
                };
                assert_eq!(request("GET", "/health/ready", "", "").0, 200);
                let body = r#"{"id":"candidate","payload":{"kind":"resource","iri":"urn:candidate","scope":"test"}}"#;
                let (status, error) = request("POST", "/v1/resources", "candidate", body);
                assert_eq!(status, 503);
                assert_eq!(error["code"], "WAL_RECOVERY_REQUIRED");
                assert_eq!(error["retryable"], false);
                assert_eq!(request("GET", "/health/ready", "", "").0, 503);
                assert_eq!(request("GET", "/health/live", "", "").0, 200);
                assert_eq!(request("GET", "/v1/resources/acknowledged", "", "").0, 200);
                assert_eq!(request("GET", "/v1/resources/candidate", "", "").0, 404);
                assert_eq!(request("POST", "/v1/resources", "another", body).0, 503);
                drop(server);
                let db = Database::open(config).unwrap();
                assert!(db.is_ready());
                assert!(
                    db.upsert_resource("tenant", "acknowledged", &acknowledged)
                        .unwrap()
                        .idempotent_replay
                );
                let candidate = serde_json::from_str(body).unwrap();
                let response = db
                    .upsert_resource("tenant", "candidate", &candidate)
                    .unwrap();
                assert_eq!(response.commit_seq, 2);
                assert_eq!(
                    response.idempotent_replay,
                    point != FaultPoint::HeaderPartial
                );
                assert!(
                    db.upsert_resource("tenant", "candidate", &candidate)
                        .unwrap()
                        .idempotent_replay
                );
            }
        }
    }
}

#[test]
fn wal_kernel_database_lock_survives_process_competition_and_releases_on_kill() {
    let directory = tempfile::tempdir().unwrap();
    let mut owner = ChildGuard::start(&mut command(
        directory.path(),
        "hold",
        "append",
        FaultPoint::AppendBegin,
        0,
    ))
    .unwrap();
    assert_eq!(owner.first_line().unwrap().trim(), "locked");
    // Neither an empty diagnostic PID nor a stale-looking PID may bypass the kernel lock.
    for diagnostic in ["", "999999999\n"] {
        fs::write(directory.path().join("LOCK"), diagnostic).unwrap();
        assert!(matches!(
            Database::open(DatabaseConfig::new(directory.path())),
            Err(cogniviumdb::error::Error::AlreadyOpen(_))
        ));
    }
    drop(owner); // SIGKILL + wait, without running the child's Rust Drop.
    assert!(directory.path().join("LOCK").is_file());
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(db.is_ready());
}

#[test]
fn wal_legacy_cutover_process_exit_and_old_namespace_recovery_matrix() {
    for empty in [false, true] {
        for point in FaultPoint::ROTATION {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("original");
            let current: Vec<&[u8]> = if empty { vec![] } else { vec![b"acknowledged"] };
            legacy_database(&path, &[], &current).unwrap();
            let original_frame = fs::read(path.join("wal/WAL-000001.log")).unwrap();
            let old_manifest = fs::read(path.join("wal/MANIFEST.json")).unwrap();
            let operation = if empty { "upgrade-empty" } else { "upgrade" };
            let head = u64::from(!empty);
            assert_eq!(
                run(&mut command(&path, "crash", operation, point, head))
                    .unwrap()
                    .code(),
                Some(86),
                "{operation} {point:?}"
            );
            assert_eq!(
                fs::read(path.join("wal/WAL-000001.log")).unwrap(),
                original_frame
            );
            let rollback = directory.path().join("modeled-old-manifest");
            copy_tree(&path, &rollback).unwrap();
            fs::write(rollback.join("wal/MANIFEST.json"), old_manifest).unwrap();
            for branch in [&path, &rollback] {
                assert!(
                    run(&mut command(branch, "verify", operation, point, head))
                        .unwrap()
                        .success(),
                    "{operation} {point:?}"
                );
                let manifest: serde_json::Value =
                    serde_json::from_slice(&fs::read(branch.join("wal/MANIFEST.json")).unwrap())
                        .unwrap();
                assert_eq!(manifest["format_version"], 2);
                assert_eq!(manifest["current_frame_version"], 2);
                assert_eq!(
                    fs::read(branch.join("wal/WAL-000001.log")).unwrap(),
                    original_frame
                );
            }
        }
    }
}

#[test]
fn wal_legacy_first_v2_frame_process_exit_at_every_append_point() {
    for empty_current in [false, true] {
        for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
            let directory = tempfile::tempdir().unwrap();
            let prefix = [b"acknowledged".as_slice()];
            legacy_database(
                directory.path(),
                if empty_current { &prefix } else { &[] },
                if empty_current { &[] } else { &prefix },
            )
            .unwrap();
            let original = fs::read(directory.path().join("wal/WAL-000001.log")).unwrap();
            assert_eq!(
                run(&mut command(directory.path(), "crash", "upgrade", point, 1))
                    .unwrap()
                    .code(),
                Some(86)
            );
            let expected = if index >= 5 { 2 } else { 1 };
            let inspection = cognivium_wal::inspect(directory.path(), &Default::default()).unwrap();
            assert_eq!(inspection.manifest.format_version, 2);
            assert_eq!(inspection.recovered_head, expected);
            assert!(
                run(&mut command(
                    directory.path(),
                    "verify",
                    "upgrade",
                    point,
                    expected
                ))
                .unwrap()
                .success()
            );
            assert_eq!(
                fs::read(directory.path().join("wal/WAL-000001.log")).unwrap(),
                original
            );
        }
    }
}
