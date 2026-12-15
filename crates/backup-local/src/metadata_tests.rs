use crate::{
    BackupFile, BackupLimits, BackupManifest, EncryptedReplicationBackup,
    EncryptedReplicationBackupMode,
};
use std::collections::BTreeMap;

fn fixture() -> BackupManifest {
    BackupManifest {
        format_version: 1,
        commit_seq: 1495,
        created_at: 1,
        hook_trust_snapshot_digest: None,
        encrypted_replication: None,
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
fn format_two_requires_one_strict_blake3_hook_trust_snapshot_digest() {
    let mut value = fixture();
    value.format_version = 2;
    value.hook_trust_snapshot_digest = Some(cognivium_common::Digest::blake3(b"snapshot"));
    let bytes = serde_json::to_vec(&value).unwrap();
    assert_eq!(
        BackupManifest::parse_metadata(&bytes, &BackupLimits::default())
            .unwrap()
            .0,
        value
    );

    let mut mutations = Vec::new();
    let mut missing = value.clone();
    missing.hook_trust_snapshot_digest = None;
    mutations.push(missing);
    let mut legacy_with_digest = value.clone();
    legacy_with_digest.format_version = 1;
    mutations.push(legacy_with_digest);
    let mut wrong_algorithm = value.clone();
    wrong_algorithm
        .hook_trust_snapshot_digest
        .as_mut()
        .unwrap()
        .algorithm = "sha256".into();
    mutations.push(wrong_algorithm);
    let mut uppercase = value.clone();
    uppercase.hook_trust_snapshot_digest.as_mut().unwrap().value = "AB".repeat(32);
    mutations.push(uppercase);
    let mut short = value.clone();
    short.hook_trust_snapshot_digest.as_mut().unwrap().value = "ab".repeat(31);
    mutations.push(short);
    let mut non_hex = value.clone();
    non_hex.hook_trust_snapshot_digest.as_mut().unwrap().value = "gg".repeat(32);
    mutations.push(non_hex);
    for mutation in mutations {
        assert!(
            BackupManifest::parse_metadata(
                &serde_json::to_vec(&mutation).unwrap(),
                &BackupLimits::default()
            )
            .is_err()
        );
    }

    let nested_unknown = String::from_utf8(bytes).unwrap().replace(
        "\"algorithm\":\"blake3\"",
        "\"algorithm\":\"blake3\",\"extra\":1",
    );
    assert!(
        BackupManifest::parse_metadata(nested_unknown.as_bytes(), &BackupLimits::default())
            .is_err()
    );
    let nested_duplicate = String::from_utf8(serde_json::to_vec(&value).unwrap())
        .unwrap()
        .replace(
            "\"algorithm\":\"blake3\"",
            "\"algorithm\":\"blake3\",\"algorithm\":\"blake3\"",
        );
    assert!(
        BackupManifest::parse_metadata(nested_duplicate.as_bytes(), &BackupLimits::default())
            .is_err()
    );

    let mut explicit_null = serde_json::to_value(fixture()).unwrap();
    explicit_null
        .as_object_mut()
        .unwrap()
        .insert("hook_trust_snapshot_digest".into(), serde_json::Value::Null);
    assert!(
        BackupManifest::parse_metadata(
            &serde_json::to_vec(&explicit_null).unwrap(),
            &BackupLimits::default()
        )
        .is_err()
    );
}

#[test]
fn metadata_admission_is_bounded_and_uses_the_full_existing_contract() {
    let value = fixture();
    let bytes = serde_json::to_vec(&value).unwrap();
    assert!(
        !bytes
            .windows(b"hook_trust_snapshot_digest".len())
            .any(|window| { window == b"hook_trust_snapshot_digest" })
    );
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

#[test]
fn encrypted_replication_metadata_is_explicit_strict_and_binds_required_members() {
    let mut value = fixture();
    value.format_version = 2;
    value.hook_trust_snapshot_digest = Some(cognivium_common::Digest::blake3(b"snapshot"));
    value.encrypted_replication = Some(EncryptedReplicationBackup::tail_only(41));
    value.files.insert(
        EncryptedReplicationBackup::ANCHOR.into(),
        BackupFile {
            bytes: 9,
            blake3: "cd".repeat(32),
        },
    );
    value.files.insert(
        format!("{}/SOURCE.head.enc", EncryptedReplicationBackup::ROOT),
        BackupFile {
            bytes: 11,
            blake3: "ef".repeat(32),
        },
    );
    let parsed = BackupManifest::parse_metadata(
        &serde_json::to_vec(&value).unwrap(),
        &BackupLimits::default(),
    )
    .unwrap()
    .0;
    let metadata = parsed.encrypted_replication.as_ref().unwrap();
    assert_eq!(metadata.mode(), EncryptedReplicationBackupMode::TailOnly);
    assert_eq!(metadata.available_after(), 41);
    assert_eq!(metadata.root(), EncryptedReplicationBackup::ROOT);
    assert_eq!(metadata.anchor(), EncryptedReplicationBackup::ANCHOR);
    value.encrypted_replication = Some(EncryptedReplicationBackup::retained_inventory(17));
    let retained = BackupManifest::parse_metadata(
        &serde_json::to_vec(&value).unwrap(),
        &BackupLimits::default(),
    )
    .unwrap()
    .0;
    let retained = retained.encrypted_replication.unwrap();
    assert_eq!(
        retained.mode(),
        EncryptedReplicationBackupMode::RetainedInventory
    );
    assert_eq!(retained.available_after(), 17);
    value.encrypted_replication = Some(EncryptedReplicationBackup::tail_only(41));

    let valid_json = serde_json::to_value(&value).unwrap();
    for mutation in 0..8 {
        let mut changed = valid_json.clone();
        let object = changed.as_object_mut().unwrap();
        match mutation {
            0 => {
                object.get_mut("encrypted_replication").unwrap()["format_version"] =
                    serde_json::json!(2)
            }
            1 => {
                object.get_mut("encrypted_replication").unwrap()["root"] =
                    serde_json::json!("other")
            }
            2 => {
                object.get_mut("encrypted_replication").unwrap()["mode"] =
                    serde_json::json!("unsupported")
            }
            3 => {
                object.get_mut("encrypted_replication").unwrap()["anchor"] =
                    serde_json::json!("replication-encrypted/OTHER.enc")
            }
            4 => {
                object
                    .get_mut("files")
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .remove(EncryptedReplicationBackup::ANCHOR);
            }
            5 => {
                object
                    .get_mut("files")
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .remove(&format!(
                        "{}/SOURCE.head.enc",
                        EncryptedReplicationBackup::ROOT
                    ));
            }
            6 => {
                object.remove("encrypted_replication");
            }
            _ => {
                object.insert("format_version".into(), serde_json::json!(1));
                object.remove("hook_trust_snapshot_digest");
            }
        }
        assert!(
            BackupManifest::parse_metadata(
                &serde_json::to_vec(&changed).unwrap(),
                &BackupLimits::default()
            )
            .is_err(),
            "mutation {mutation}"
        );
    }

    let mut explicit_null = valid_json.clone();
    explicit_null
        .as_object_mut()
        .unwrap()
        .insert("encrypted_replication".into(), serde_json::Value::Null);
    assert!(
        BackupManifest::parse_metadata(
            &serde_json::to_vec(&explicit_null).unwrap(),
            &BackupLimits::default()
        )
        .is_err()
    );

    let encoded = serde_json::to_string(&value).unwrap();
    let unknown = encoded.replace(
        "\"available_after\":41",
        "\"available_after\":41,\"unknown\":true",
    );
    assert!(BackupManifest::parse_metadata(unknown.as_bytes(), &BackupLimits::default()).is_err());
    let duplicate = encoded.replace(
        "\"available_after\":41",
        "\"available_after\":41,\"available_after\":41",
    );
    assert!(
        BackupManifest::parse_metadata(duplicate.as_bytes(), &BackupLimits::default()).is_err()
    );
}
