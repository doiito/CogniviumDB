//! Explicit fixture producer for the pinned historical reader process probe.
use super::*;

struct FormatObserver {
    inner: RotatingProvider,
    root: std::path::PathBuf,
    first_generation_format: Mutex<Option<Vec<u8>>>,
}

impl KeyProvider for FormatObserver {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        self.first_generation_format
            .lock()
            .unwrap()
            .get_or_insert_with(|| std::fs::read(self.root.join("FORMAT")).unwrap());
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn new_encrypted_root_publishes_retention_capability_before_first_key_generation() {
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("database");
    let provider = Arc::new(FormatObserver {
        inner: RotatingProvider::default(),
        root: target.clone(),
        first_generation_format: Mutex::new(None),
    });
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]),
        runtime,
    )
    .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 0);
    let observed = provider.first_generation_format.lock().unwrap();
    assert_eq!(
        observed.as_deref(),
        Some(b"cogniviumdb\nformat=3\nwal=4\nencryption=aes-256-gcm\n".as_slice())
    );
}

#[test]
fn legacy_none_root_reopens_and_inspects_without_marker_upgrade() {
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .ingest("tenant-format", "old-first", input("entity:old-first"))
        .unwrap();
    drop(database);
    // A test-only legacy input containing no new control records. This does
    // not expose a production downgrade or migration path.
    let legacy = b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n";
    std::fs::write(target.join("FORMAT"), legacy).unwrap();
    let before = snapshot_tree(&target);
    assert_eq!(
        EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone())
            .unwrap()
            .snapshot_seq,
        1
    );
    assert_eq!(snapshot_tree(&target), before);
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    assert_eq!(
        reopened
            .ingest("tenant-format", "old-second", input("entity:old-second"))
            .unwrap()
            .commit_seq,
        2
    );
    drop(reopened);
    assert_eq!(std::fs::read(target.join("FORMAT")).unwrap(), legacy);
}

#[test]
#[ignore = "fixture export; the compatibility controller selects it explicitly"]
fn export_root_format_compatibility_fixture() {
    let report = std::path::PathBuf::from(
        std::env::var_os("COGNIVIUM_ROOT_FORMAT_FIXTURE_REPORT")
            .expect("compatibility fixture report must be explicit"),
    );
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest("tenant-format", "format-seed", input("entity:format-seed"))
            .unwrap()
            .commit_seq,
        1
    );
    drop(database);
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    drop(reopened);
    let root = parent.keep();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(report)
        .unwrap();
    serde_json::to_writer(file, &root.join("database")).unwrap();
}
