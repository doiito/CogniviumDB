//! Public, fail-closed admission contract for the encrypted database profile.

use std::fmt;

use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;

use super::{DatabaseConfig, DatabaseRuntime, Error, Result};

pub const MAX_DATABASE_HISTORICAL_KEY_IDS: usize = 16;

#[derive(Clone, PartialEq, Eq)]
pub struct DatabaseEncryptionConfig {
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key_id: String,
    historical_key_ids: Vec<String>,
}

impl fmt::Debug for DatabaseEncryptionConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseEncryptionConfig")
            .field("database_id", &"[REDACTED]")
            .field("security_domain", &"[REDACTED]")
            .field("active_key_id", &"[REDACTED]")
            .field("historical_key_id_count", &self.historical_key_ids.len())
            .finish()
    }
}

impl DatabaseEncryptionConfig {
    pub fn new(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: impl Into<String>,
    ) -> Result<Self> {
        Self::from_key_policy(database_id, security_domain, active_key_id, Vec::new())
    }

    pub fn from_key_policy(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: impl Into<String>,
        historical_key_ids: Vec<String>,
    ) -> Result<Self> {
        let profile = Self {
            database_id,
            security_domain,
            active_key_id: active_key_id.into(),
            historical_key_ids,
        };
        profile.validate()?;
        Ok(profile)
    }

    pub fn with_historical_key_ids(self, historical_key_ids: Vec<String>) -> Result<Self> {
        Self::from_key_policy(
            self.database_id,
            self.security_domain,
            self.active_key_id,
            historical_key_ids,
        )
    }

    pub const fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    pub const fn security_domain(&self) -> [u8; 16] {
        self.security_domain
    }

    pub fn active_key_id(&self) -> &str {
        &self.active_key_id
    }

    pub fn historical_key_ids(&self) -> &[String] {
        &self.historical_key_ids
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.database_id == [0; 16] {
            return Err(Error::InvalidInput(
                "encrypted database ID must be nonzero".into(),
            ));
        }
        if !valid_key_id(&self.active_key_id) {
            return Err(Error::InvalidInput(
                "encrypted active key identifier is invalid".into(),
            ));
        }
        if self.historical_key_ids.len() > MAX_DATABASE_HISTORICAL_KEY_IDS {
            return Err(Error::InvalidInput(
                "encrypted historical key policy exceeds its limit".into(),
            ));
        }
        for (index, key_id) in self.historical_key_ids.iter().enumerate() {
            if !valid_key_id(key_id)
                || key_id == &self.active_key_id
                || self.historical_key_ids[..index].contains(key_id)
            {
                return Err(Error::InvalidInput(
                    "encrypted historical key policy is invalid".into(),
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn reject_pending_open(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
) -> Result<()> {
    if config.encryption.is_none() {
        return Ok(());
    }
    if runtime.encryption_key_provider().is_none() {
        return Err(Error::InvalidInput(
            "encrypted database profile requires an external key provider".into(),
        ));
    }
    Err(Error::RecoveryRequired {
        code: "ENCRYPTED_DATABASE_PROFILE_PENDING".into(),
        message: "encrypted database public open handoff is not yet available".into(),
    })
}

fn valid_key_id(key_id: &str) -> bool {
    !key_id.is_empty()
        && key_id.len() <= MAX_KEY_ID_BYTES
        && key_id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
    };
    use zeroize::Zeroizing;

    use super::*;
    use crate::engine::Database;

    #[derive(Default)]
    struct CountingProvider {
        calls: AtomicUsize,
    }

    impl KeyProvider for CountingProvider {
        fn generate_data_key(
            &self,
            _expected_key_id: &str,
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(KeyProviderError::Unavailable)
        }

        fn decrypt_data_key(
            &self,
            _expected_key_id: &str,
            _wrapped_key: &[u8],
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(KeyProviderError::Unavailable)
        }
    }

    fn profile() -> DatabaseEncryptionConfig {
        DatabaseEncryptionConfig::from_key_policy(
            [7; 16],
            [9; 16],
            "arn:aws:kms:region:account:key/active",
            vec!["arn:aws:kms:region:account:key/previous".into()],
        )
        .unwrap()
    }

    #[test]
    fn encrypted_profile_validates_policy_and_redacts_debug() {
        let profile = profile();
        assert_eq!(profile.database_id(), [7; 16]);
        assert_eq!(profile.security_domain(), [9; 16]);
        assert_eq!(profile.historical_key_ids().len(), 1);
        let debug = format!("{profile:?}");
        assert!(!debug.contains(profile.active_key_id()));
        assert!(!debug.contains(&profile.historical_key_ids()[0]));
        assert!(!debug.contains("7, 7"));
        assert!(debug.contains("historical_key_id_count: 1"));

        assert!(DatabaseEncryptionConfig::new([0; 16], [9; 16], "key").is_err());
        assert!(DatabaseEncryptionConfig::new([7; 16], [9; 16], "").is_err());
        assert!(DatabaseEncryptionConfig::new([7; 16], [9; 16], "bad key").is_err());
        assert!(DatabaseEncryptionConfig::new([7; 16], [9; 16], "k".repeat(257)).is_err());
        assert!(
            profile
                .clone()
                .with_historical_key_ids(vec![profile.active_key_id().into()])
                .is_err()
        );
        assert!(
            profile
                .clone()
                .with_historical_key_ids(vec!["old".into(), "old".into()])
                .is_err()
        );
        assert!(
            profile
                .with_historical_key_ids(
                    (0..=MAX_DATABASE_HISTORICAL_KEY_IDS)
                        .map(|value| format!("old-{value}"))
                        .collect(),
                )
                .is_err()
        );
    }

    #[test]
    fn runtime_provider_binding_is_redacted_shared_and_not_replaceable() {
        let provider = Arc::new(CountingProvider::default());
        let erased: Arc<dyn KeyProvider> = provider.clone();
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(erased.clone())
            .unwrap();
        assert!(Arc::ptr_eq(
            &erased,
            &runtime.encryption_key_provider().unwrap()
        ));
        let debug = format!("{runtime:?}");
        assert!(debug.contains("EncryptionKeyProvider([REDACTED])"));
        assert!(!debug.contains("CountingProvider"));
        assert!(runtime.with_encryption_key_provider(erased).is_err());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn encrypted_open_fails_before_filesystem_or_kms_and_plaintext_is_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let missing_target = directory.path().join("missing-provider");
        let missing = DatabaseConfig::new(&missing_target).with_encryption(profile());
        assert!(matches!(
            Database::open_with_runtime(missing, DatabaseRuntime::default()),
            Err(Error::InvalidInput(message))
                if message == "encrypted database profile requires an external key provider"
        ));
        assert!(!missing_target.exists());

        let provider = Arc::new(CountingProvider::default());
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap();
        let pending_target = directory.path().join("pending-profile");
        let pending = DatabaseConfig::new(&pending_target).with_encryption(profile());
        assert!(matches!(
            Database::open_with_runtime(pending, runtime),
            Err(Error::RecoveryRequired { code, .. })
                if code == "ENCRYPTED_DATABASE_PROFILE_PENDING"
        ));
        assert!(!pending_target.exists());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);

        let plaintext_target = directory.path().join("plaintext");
        let plaintext = Database::open(DatabaseConfig::new(&plaintext_target)).unwrap();
        assert!(plaintext.is_ready());
        drop(plaintext);
        assert!(plaintext_target.join("FORMAT").is_file());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }
}
