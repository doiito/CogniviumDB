use cognivium_backup_local::{BackupLimits, verify};
use cognivium_storage_columnar::PayloadCompression;
use cogniviumdb::{Database, DatabaseConfig, model::ResourceWriteRequest};
use serde_json::json;
use std::{collections::BTreeMap, fs, path::Path, process::Command};

fn tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut pending = vec![root.to_owned()];
    let mut files = BTreeMap::new();
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_str().unwrap().into(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    files
}
fn request(version: usize) -> ResourceWriteRequest {
    serde_json::from_value(json!({"id":"backup-resource", "expected_version":if version == 1 { None } else { Some(version-1) },
        "payload":{"kind":"resource","iri":"urn:backup-resource","scope":"test"},
        "attributes":{"version":version,"content":"repeatable payload ".repeat(4096)}})).unwrap()
}

#[test]
fn backup_streamed_base_and_wal_tail_preserve_history_and_cli_verifies_without_opening() {
    for adaptive in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let output = root.path().join("backup");
        let mut config = DatabaseConfig::new(&source);
        config.wal.segment_bytes = 1024;
        config.storage.columnar.payload_compression = if adaptive {
            PayloadCompression::AdaptiveZstdLevel1
        } else {
            PayloadCompression::Raw
        };
        let db = Database::open(config).unwrap();
        db.upsert_resource("tenant", "one", &request(1)).unwrap();
        db.checkpoint().unwrap();
        db.upsert_resource("tenant", "two", &request(2)).unwrap();
        let manifest = db.backup(&output).unwrap();
        assert_eq!(manifest.commit_seq, 2);
        let before = tree(&output);
        for kernel in ["auto", "portable"] {
            let result = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
                .args(["verify-backup", "--crc32-kernel", kernel, "--directory"])
                .arg(&output)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
            assert_eq!(report["commit_seq"], 2);
            assert_eq!(report["scope"], "file-integrity");
        }
        assert_eq!(tree(&output), before);
        assert!(!output.join("LOCK").exists());
        let restored = Database::open(DatabaseConfig::new(&output)).unwrap();
        assert_eq!(restored.verify().unwrap().commit_seq, 2);
        assert_eq!(
            restored
                .resource("tenant", "backup-resource", Some(1))
                .unwrap()
                .version,
            1
        );
        assert_eq!(
            restored
                .resource("tenant", "backup-resource", None)
                .unwrap()
                .version,
            2
        );
        assert_eq!(
            restored
                .upsert_resource("tenant", "two", &request(2))
                .unwrap()
                .commit_seq,
            2
        );
        drop(restored);
        assert!(verify(&output, &BackupLimits::default()).is_ok());
    }
}

#[test]
fn backup_source_wal_corruption_cannot_be_blessed_by_new_file_hashes() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let db = Database::open(DatabaseConfig::new(&source)).unwrap();
    db.upsert_resource("tenant", "one", &request(1)).unwrap();
    let current = source.join("wal/WAL-000001.log");
    let mut bytes = fs::read(&current).unwrap();
    bytes[40] ^= 1;
    fs::write(&current, &bytes).unwrap();
    let output = root.path().join("backup");
    assert!(db.backup(&output).is_err());
    assert!(!output.join(cognivium_backup_local::MANIFEST).exists());
    assert_eq!(fs::read(current).unwrap(), bytes);
}
