//! Real public Source snapshot, original resources and KMS reentrant writer/export.
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::sync::{Mutex, Weak};

type Callback = Arc<dyn Fn() -> std::result::Result<(), KeyProviderError> + Send + Sync>;
#[derive(Default)]
struct ReentrantProvider {
    inner: Provider,
    callback: Mutex<Option<Callback>>,
    once: AtomicBool,
    decrypts: AtomicUsize,
}
impl KeyProvider for ReentrantProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        if self.once.swap(false, Ordering::SeqCst) {
            let hook = self.callback.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) struct Root(Option<tempfile::TempDir>);
impl Root {
    pub(super) fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    pub(super) fn path(&self) -> &std::path::Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_owned_source_backup_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn runtime(provider: Arc<ReentrantProvider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap()
}

fn configured(
    root: &Root,
    backups: &Root,
    provider: &Arc<ReentrantProvider>,
) -> Arc<EncryptedDatabase> {
    let (config, _) = owned_config(root.path(), true);
    let db = Arc::new(EncryptedDatabase::open(config, runtime(provider.clone())).unwrap());
    db.ingest("owned-backup", "seed", crate::engine::tests::input())
        .unwrap();
    let seed = backups.path().join("seed");
    db.backup(&seed).unwrap();
    db.enable_replication_source(source_enable_request(seed))
        .unwrap();
    db.ingest("owned-backup", "exported", crate::engine::tests::input())
        .unwrap();
    let batch = db
        .export_replication_package(public_request(ReplicationExportEncoding::raw()), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(batch.last_commit_seq, 2);
    db
}

fn save_inputs(source: &std::path::Path, destination: &std::path::Path) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            save_inputs(&entry.path(), &target);
        } else if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn source_capture_preserves_original_memory_endpoint_and_zero_provider_or_io_work() {
    let root = Root::new();
    let backups = Root::new();
    let provider = Arc::new(ReentrantProvider::default());
    let db = configured(&root, &backups, &provider);
    let (catalog, backup) = db.runtime.source_backup_memory_for_test().unwrap();
    let requested = deadline();
    let before = db
        .resources
        .resource_governor
        .device_io()
        .snapshot()
        .unwrap();
    let calls = (
        provider.inner.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let root_before = catalog.usage().used;
    let source_before = backup.usage().used;
    let captured = db
        .runtime
        .capture_replication_backup_for_test(requested)
        .unwrap()
        .unwrap();
    assert_eq!(captured.deadline(), requested);
    assert_eq!(captured.receipt().unwrap(), Default::default());
    assert_eq!(
        backup.usage().used,
        source_before + cognivium_resource_governor::OPERATION_OBSERVER_MEMORY_BYTES
    );
    assert!(catalog.usage().used > root_before);
    drop(captured);
    assert_eq!(catalog.usage().used, root_before);
    assert_eq!(backup.usage().used, source_before);
    let full = catalog
        .reserve(catalog.usage().limit - root_before)
        .unwrap();
    assert!(
        db.runtime
            .capture_replication_backup_for_test(deadline())
            .is_err()
    );
    drop(full);
    assert_eq!(catalog.usage().used, root_before);
    let full = backup
        .reserve(backup.usage().limit - source_before)
        .unwrap();
    assert!(
        db.runtime
            .capture_replication_backup_for_test(deadline())
            .is_err()
    );
    drop(full);
    assert_eq!(backup.usage().used, source_before);
    assert_eq!(catalog.usage().used, root_before);
    assert!(
        db.runtime
            .capture_replication_backup_for_test(Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert_eq!(
        db.resources
            .resource_governor
            .device_io()
            .snapshot()
            .unwrap(),
        before
    );
    assert_eq!(
        (
            provider.inner.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst)
        ),
        calls
    );
}

#[test]
fn actual_source_kms_reenters_engine_commits_and_exports_while_backup_restores_original_h_and_source()
 {
    let root = Root::new();
    let backups = Root::new();
    let diagnostic = Root::new();
    let restored_root = Root::new();
    let provider = Arc::new(ReentrantProvider::default());
    let db = configured(&root, &backups, &provider);
    let expected = db.replication_source_status().unwrap();
    let weak: Weak<EncryptedDatabase> = Arc::downgrade(&db);
    let original = root.path().to_path_buf();
    let saved = diagnostic.path().join("captured-original-inputs");
    let invoked = Arc::new(AtomicBool::new(false));
    let called = invoked.clone();
    *provider.callback.lock().unwrap() = Some(Arc::new(move || {
        let db = weak.upgrade().unwrap();
        // This uses the real try-lock capture. A retained Engine guard fails
        // before entering the ordinary (blocking) public mutation APIs.
        let cap = db
            .runtime
            .capture_index_artifact_backup_for_test(deadline())
            .map_err(|e| {
                eprintln!("Source backup KMS retained Engine: {e}");
                KeyProviderError::Unavailable
            })?;
        drop(cap);
        save_inputs(&original, &saved);
        assert!(db.metrics().unwrap().ready);
        db.retrieve(
            "owned-backup",
            &RetrievalRequest {
                query: "test".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let committed = db
            .ingest("owned-backup", "concurrent", crate::engine::tests::input())
            .unwrap();
        assert_eq!(committed.commit_seq, 3);
        let exported = db
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(exported.last_commit_seq, 3);
        called.store(true, Ordering::SeqCst);
        Ok(())
    }));
    provider.once.store(true, Ordering::SeqCst);
    let output = backups.path().join("captured");
    let manifest = db.backup(&output).unwrap();
    assert!(invoked.load(Ordering::SeqCst));
    assert_eq!(manifest.commit_seq, 2);
    assert_eq!(db.commit_seq().unwrap(), 3);
    assert_eq!(db.replication_source_status().unwrap().exported_head, 3);
    let mut restored = db.config.clone();
    restored.data_dir = restored_root.path().join("restored");
    EncryptedDatabase::restore(&output, restored.clone(), runtime(provider.clone())).unwrap();
    let restored = EncryptedDatabase::open(restored, runtime(provider)).unwrap();
    assert_eq!(restored.commit_seq().unwrap(), 2);
    assert_eq!(restored.replication_source_status().unwrap(), expected);
}
