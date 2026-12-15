use std::sync::Arc;

use cogniviumdb::{
    Database, DatabaseConfig, DatabaseEncryptionConfig, DatabaseRuntime, GeneratedDataKey,
    KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use zeroize::Zeroizing;

struct ExternalProvider;

impl KeyProvider for ExternalProvider {
    fn generate_data_key(
        &self,
        _expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        Err(KeyProviderError::Unavailable)
    }

    fn decrypt_data_key(
        &self,
        _expected_key_id: &str,
        _wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        Err(KeyProviderError::Unavailable)
    }
}

#[test]
fn public_encrypted_profile_contract_is_external_and_fail_closed() {
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("database");
    let encryption = DatabaseEncryptionConfig::new(
        [21; 16],
        [22; 16],
        "arn:aws:kms:region:account:key/database",
    )
    .unwrap();
    let config = DatabaseConfig::new(&target).with_encryption(encryption);
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(ExternalProvider))
        .unwrap();
    let error = Database::open_with_runtime(config, runtime).unwrap_err();
    assert!(matches!(
        error,
        cogniviumdb::Error::RecoveryRequired { ref code, .. }
            if code == "ENCRYPTED_DATABASE_PROFILE_PENDING"
    ));
    assert!(!target.exists());
}
