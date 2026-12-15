use super::*;
use crate::engine::test_tempdir as tempfile;

const LOCATOR: &str = "cognivium.observation.review-locator.v1";

fn locator(
    database: &EncryptedDatabase,
    seq: u64,
    id: &str,
    status: u8,
) -> cognivium_types::ResourceId {
    let snapshot = database
        .runtime
        .review_directory_storage_snapshot_for_test(seq)
        .unwrap();
    let coverage_key = cognivium_types::ResourceId::parse(format!(
        "system:object-projection:4:coverage:{seq:020}"
    ))
    .unwrap();
    let proof = snapshot.get_row(&coverage_key).unwrap().unwrap();
    assert_eq!(proof.commit_seq.0, seq);
    assert_eq!(proof.type_url, "cognivium.object.coverage.v4");
    assert_eq!(proof.schema_version, 1);
    assert_eq!(proof.payload.len(), 88);
    assert_eq!(&proof.payload[..8], b"CGOPCV04");
    let mut rows = snapshot.scan_type(LOCATOR).unwrap();
    assert_eq!(rows.len(), 1);
    let (key, payload) = rows.pop().unwrap();
    assert_eq!(&payload[..8], b"CGORVW01");
    assert_eq!(payload[10], status);
    assert_eq!(u64::from_le_bytes(payload[12..20].try_into().unwrap()), seq);
    assert_eq!(
        std::str::from_utf8(&payload[96..payload.len() - 4]).unwrap(),
        id
    );
    key
}

#[test]
fn actual_encrypted_projection_replays_and_preserves_locators_through_checkpoint() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("database");
    let mut config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.observation_quarantine.review_ttl = None;
    config.storage.freeze_rows = 1000;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let mut value = input("entity:encrypted-review-directory");
    value.confidence = 0.7;
    value.text = "encrypted-review-directory-payload-marker".into();
    let response = database.ingest("tenant-review", "review", value).unwrap();
    assert_eq!(response.status, ObservationStatus::ReviewRequired);
    let old = database
        .runtime
        .review_directory_storage_snapshot_for_test(1)
        .unwrap();
    let old_key = locator(&database, 1, &response.external_observation_id, 1);
    database
        .promote(
            "tenant-review",
            &response.external_observation_id,
            "promote",
            &PromotionRequest {
                expected_commit_seq: 1,
                reviewer: "reviewer".into(),
                reason: "accepted".into(),
            },
        )
        .unwrap();
    let new_key = locator(&database, 2, &response.external_observation_id, 0);
    assert_ne!(old_key, new_key);
    let current = database
        .runtime
        .review_directory_storage_snapshot_for_test(2)
        .unwrap();
    assert!(current.get_row(&old_key).unwrap().is_none());
    assert!(old.get_row(&old_key).unwrap().is_some());
    drop(old);
    drop(current);
    drop(database);
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        locator(&database, 2, &response.external_observation_id, 0),
        new_key
    );
    database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, SUCCESS_DEADLINE),
            &AtomicBool::new(false),
        )
        .unwrap();
    drop(database);
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(
        locator(&database, 2, &response.external_observation_id, 0),
        new_key
    );
    drop(database);
    let mut pending = vec![target];
    let marker = b"encrypted-review-directory-payload-marker";
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                let bytes = fs::read(entry.path()).unwrap();
                assert!(
                    !bytes.windows(marker.len()).any(|window| window == marker),
                    "plaintext marker in encrypted managed file"
                );
            }
        }
    }
}
