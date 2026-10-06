use crate::{BackupFile, BackupLimits, BackupManifest};
use std::collections::BTreeMap;

fn fixture() -> BackupManifest {
    BackupManifest {
        format_version: 1,
        commit_seq: 1495,
        created_at: 1,
        files: BTreeMap::from([(
            "wal.log".into(),
            BackupFile {
                bytes: 17,
                blake3: "ab".repeat(32),
            },
        )]),
    }
}

#[test]
fn metadata_admission_is_bounded_and_uses_the_full_existing_contract() {
    let value = fixture();
    let bytes = serde_json::to_vec(&value).unwrap();
    let (parsed, total) = BackupManifest::parse_metadata(&bytes, &BackupLimits::default()).unwrap();
    assert_eq!(parsed, value);
    assert_eq!(total, 17);
    assert!(BackupManifest::parse_metadata(&[], &BackupLimits::default()).is_err());
    assert!(
        BackupManifest::parse_metadata(
            &bytes,
            &BackupLimits {
                max_manifest_bytes: bytes.len() - 1,
                ..Default::default()
            }
        )
        .is_err()
    );
    for mutation in 0..5 {
        let mut changed = fixture();
        match mutation {
            0 => changed.format_version = 2,
            1 => changed.files.clear(),
            2 => {
                let file = changed.files.remove("wal.log").unwrap();
                changed.files.insert("../escape".into(), file);
            }
            3 => changed.files.get_mut("wal.log").unwrap().blake3 = "not-a-hash".into(),
            _ => {
                changed.files.insert(
                    "other".into(),
                    BackupFile {
                        bytes: u64::MAX,
                        blake3: "ab".repeat(32),
                    },
                );
            }
        }
        assert!(
            BackupManifest::parse_metadata(
                &serde_json::to_vec(&changed).unwrap(),
                &BackupLimits::default()
            )
            .is_err()
        );
    }
}

#[test]
fn metadata_rejects_duplicate_keys_and_unknown_fields_without_file_access() {
    let json = String::from_utf8(serde_json::to_vec(&fixture()).unwrap()).unwrap();
    let duplicate = json.replace(
        "\"format_version\":1",
        "\"format_version\":1,\"format_version\":1",
    );
    assert!(
        BackupManifest::parse_metadata(duplicate.as_bytes(), &BackupLimits::default()).is_err()
    );
    let unknown = json.replace("\"created_at\":1", "\"created_at\":1,\"unknown\":true");
    assert!(BackupManifest::parse_metadata(unknown.as_bytes(), &BackupLimits::default()).is_err());
    let item = serde_json::to_string(fixture().files.get("wal.log").unwrap()).unwrap();
    let duplicates = json.replace(
        &format!("\"wal.log\":{item}"),
        &format!("\"wal.log\":{item},\"wal.log\":{item}"),
    );
    assert!(
        BackupManifest::parse_metadata(duplicates.as_bytes(), &BackupLimits::default()).is_err()
    );
}
