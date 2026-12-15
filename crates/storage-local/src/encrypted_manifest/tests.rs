use cognivium_common::Digest;
use cognivium_types::CommitSeq;

use super::*;
use crate::manifest::{BaseBinding, TypedProjectionBinding};
mod bounded_control;
mod durable_retirement;

const DATABASE_ID: [u8; 16] = [1; 16];
const SECURITY_DOMAIN: [u8; 16] = [2; 16];
const KEYS: &[&str] = &["test-key"];

fn fixture() -> (EncryptedManifest, LocalStorageConfig) {
    let file_id = "00000000000000000001-0000".to_owned();
    let logical_digest = [5; 32];
    let logical = FileBinding {
        file_id: file_id.clone(),
        name: format!("BASE-{file_id}.cvseg.enc"),
        role: FileRole::Base,
        file_format: FileFormat::ColumnarV2,
        bytes: 128,
        digest: Digest {
            algorithm: "blake3".into(),
            value: blake3::Hash::from_bytes(logical_digest)
                .to_hex()
                .to_string(),
        },
        crc32: 42,
        row_count: 0,
        min_commit: CommitSeq(0),
        max_commit: CommitSeq(0),
        typed_projection: None::<TypedProjectionBinding>,
    };
    let manifest = EncryptedManifest {
        format_version: FORMAT_VERSION,
        retired: Default::default(),
        generation: 1,
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        logical: Manifest {
            format_version: manifest::CURRENT_FORMAT_VERSION,
            generation: 1,
            base_watermark: CommitSeq(0),
            durable_delta_watermark: CommitSeq(0),
            bases: vec![BaseBinding {
                file: logical,
                min_resource_id: None,
                max_resource_id: None,
            }],
            runs: Vec::new(),
            range_watermarks: manifest::uniform_coverage(
                manifest::CURRENT_FORMAT_VERSION,
                CommitSeq(0),
            ),
        },
        physical: vec![EncryptedFileBinding {
            file_id,
            object_id: [3; 16],
            generation: 1,
            key_id: "test-key".into(),
            logical_bytes: 128,
            logical_digest,
            physical_bytes: 512,
            physical_digest: [6; 32],
            header_digest: [7; 32],
            terminal_digest: [8; 32],
            data_frames: 1,
        }],
    };
    (manifest, LocalStorageConfig::default())
}

#[test]
fn v7_payload_roundtrip_provides_exact_encrypted_source_expectation() {
    let (manifest, config) = fixture();
    let encoded = manifest
        .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
        .unwrap();
    let opened =
        EncryptedManifest::decode_plaintext(&encoded, &config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap();
    assert_eq!(
        opened.physical[0].expected_identity(DATABASE_ID, SECURITY_DOMAIN, FileRole::Base),
        ObjectIdentity {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            object_id: [3; 16],
            generation: 1,
            kind: ObjectKind::Storage,
        }
    );
    assert_eq!(opened.physical[0].immutable_binding().logical_bytes, 128);
    assert_eq!(
        opened.physical[0].immutable_binding().physical_digest,
        [6; 32]
    );
    assert_eq!(
        opened
            .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap(),
        encoded
    );
}

#[test]
fn v7_payload_rejects_untrusted_root_and_unbound_physical_file() {
    let (mut manifest, config) = fixture();
    assert_eq!(
        manifest
            .validate(&config, [9; 16], SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(
        manifest
            .validate(&config, DATABASE_ID, [9; 16], KEYS)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    manifest.physical.clear();
    assert_eq!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
}

#[test]
fn v7_payload_rejects_relabelled_or_oversized_ciphertext() {
    let (mut manifest, config) = fixture();
    manifest.logical.bases[0].file.name = "BASE-plaintext.cvseg".into();
    assert!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let (mut manifest, config) = fixture();
    manifest.physical[0].logical_digest[0] ^= 1;
    assert!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let (mut manifest, config) = fixture();
    manifest.physical[0].physical_bytes = config.max_storage_directory_bytes + 1;
    assert!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let (mut manifest, config) = fixture();
    manifest.physical[0].physical_bytes = maximum_physical_bytes(128).unwrap() + 1;
    assert!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let (mut manifest, config) = fixture();
    manifest.physical[0].data_frames = 2;
    assert!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
}

#[test]
fn v7_payload_rejects_disallowed_key_and_unknown_fields() {
    let (mut manifest, config) = fixture();
    manifest.physical[0].key_id = "foreign-key".into();
    assert_eq!(
        manifest
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let (manifest, config) = fixture();
    let mut json = serde_json::to_value(manifest).unwrap();
    json["physical"][0]["foreign"] = serde_json::json!(true);
    assert_eq!(
        EncryptedManifest::decode_plaintext(
            &serde_json::to_vec(&json).unwrap(),
            &config,
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEYS,
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );
}
