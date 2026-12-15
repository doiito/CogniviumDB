use super::*;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use std::sync::atomic::AtomicU8;
use zeroize::Zeroizing;

const NEW_KEY: &str = "retention-key-audit-new-key";
#[derive(Default)]
struct Keys {
    next: AtomicU8,
    payload_decrypts: AtomicUsize,
    generates: AtomicUsize,
}
impl KeyProvider for Keys {
    fn generate_data_key(
        &self,
        key: &str,
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if ![fixture::KEY, NEW_KEY].contains(&key) {
            return Err(KeyProviderError::AccessDenied);
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
        let n = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(127);
        GeneratedDataKey::new(key.into(), vec![n], Zeroizing::new([n; 32]))
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if ![fixture::KEY, NEW_KEY].contains(&key) || wrapped.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        if context[64] == ObjectKind::Index as u8 {
            self.payload_decrypts.fetch_add(1, Ordering::SeqCst);
        }
        Ok(Zeroizing::new([wrapped[0]; 32]))
    }
}

#[test]
fn historical_retention_files_are_separate_and_block_local_key_retirement() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = prepared(participants);
        let mut config = f.config.clone();
        let encryption = config.encryption.as_ref().unwrap();
        config.encryption = Some(
            DatabaseEncryptionConfig::from_key_policy(
                encryption.database_id(),
                encryption.security_domain(),
                NEW_KEY,
                vec![fixture::KEY.into()],
            )
            .unwrap(),
        );
        let keys = Arc::new(Keys::default());
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(keys.clone())
            .unwrap();
        drop(f.db);
        let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
        let before = keys.payload_decrypts.load(Ordering::SeqCst);
        let generates = keys.generates.load(Ordering::SeqCst);
        let files = tree(&config.data_dir);
        let report = db.key_dependency_snapshot().unwrap();
        assert_eq!(
            (
                report.retention_historical_generations,
                report.retention_historical_files
            ),
            (1, 8)
        );
        assert_eq!(
            (
                report.index_historical_generations,
                report.index_historical_files
            ),
            (0, 0)
        );
        assert!(!report.local_retirement_ready);
        assert!(report.external_backup_attestation_required);
        assert_eq!(keys.payload_decrypts.load(Ordering::SeqCst), before);
        assert_eq!(keys.generates.load(Ordering::SeqCst), generates);
        assert_eq!(tree(&config.data_dir), files);
        drop(db);
        let before = keys.payload_decrypts.load(Ordering::SeqCst);
        let closed = tree(&config.data_dir);
        let inspected =
            EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime).unwrap();
        assert_eq!(inspected.retention_historical_files, 8);
        assert_eq!(inspected.retention_historical_generations, 1);
        assert!(!inspected.local_retirement_ready);
        assert_eq!(keys.payload_decrypts.load(Ordering::SeqCst), before + 8);
        assert_eq!(tree(&config.data_dir), closed);
        eprintln!(
            "ENCRYPTED_RETENTION_HISTORICAL_AUDIT {}",
            serde_json::json!({"participants":participants,"retention_historical_generations":1,"retention_historical_files":8,"local_retirement_ready":false})
        );
    }
}
