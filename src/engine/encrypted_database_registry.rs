//! Immutable, preflighted ownership for multiple encrypted database roots.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use cognivium_envelope_crypto::KeyProvider;

use super::{DatabaseConfig, EncryptedDatabase};
use crate::{DatabaseRuntime, Error, Result};

pub const MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES: usize = 32;
const MAX_DATABASE_NAME_BYTES: usize = 63;

/// Stable private host name for one database registration.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseName(String);

impl DatabaseName {
    pub fn parse(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let mut bytes = value.bytes();
        if value.is_empty()
            || value.len() > MAX_DATABASE_NAME_BYTES
            || !bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
            || !bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(invalid("encrypted database registry name is invalid"));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for DatabaseName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl fmt::Display for DatabaseName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// One unpublished encrypted owner. Provider internals and paths are always redacted.
pub struct EncryptedDatabaseRegistration {
    name: DatabaseName,
    config: DatabaseConfig,
    provider: Arc<dyn KeyProvider>,
}

impl EncryptedDatabaseRegistration {
    pub fn new(name: DatabaseName, config: DatabaseConfig, provider: Arc<dyn KeyProvider>) -> Self {
        Self {
            name,
            config,
            provider,
        }
    }

    pub fn name(&self) -> &DatabaseName {
        &self.name
    }
}

impl fmt::Debug for EncryptedDatabaseRegistration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedDatabaseRegistration")
            .field("name", &self.name)
            .field("database", &"[REDACTED]")
            .field("provider", &"[REDACTED]")
            .finish()
    }
}

/// Fully opened immutable registry. No request-controlled database selection is provided.
pub struct EncryptedDatabaseRegistry {
    databases: BTreeMap<DatabaseName, Arc<EncryptedDatabase>>,
    declared_retained_memory_bytes: usize,
}

impl fmt::Debug for EncryptedDatabaseRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedDatabaseRegistry")
            .field("database_count", &self.databases.len())
            .field(
                "declared_retained_memory_bytes",
                &self.declared_retained_memory_bytes,
            )
            .finish_non_exhaustive()
    }
}

impl EncryptedDatabaseRegistry {
    pub fn open(
        registrations: Vec<EncryptedDatabaseRegistration>,
        shared_runtime: DatabaseRuntime,
        aggregate_retained_memory_hard_bytes: usize,
    ) -> Result<Self> {
        if shared_runtime.encryption_key_provider().is_some() {
            return Err(invalid(
                "encrypted database registry runtime must not have a bound key provider",
            ));
        }
        let declared_retained_memory_bytes =
            preflight(&registrations, aggregate_retained_memory_hard_bytes)?;
        let mut databases = BTreeMap::new();
        for registration in registrations {
            let runtime = shared_runtime
                .clone()
                .with_encryption_key_provider(registration.provider)?;
            let database = Arc::new(EncryptedDatabase::open(registration.config, runtime)?);
            let replaced = databases.insert(registration.name, database);
            debug_assert!(replaced.is_none(), "names were checked before opening");
        }
        Ok(Self {
            databases,
            declared_retained_memory_bytes,
        })
    }

    pub fn get(&self, name: &DatabaseName) -> Option<Arc<EncryptedDatabase>> {
        self.databases.get(name).cloned()
    }

    pub fn len(&self) -> usize {
        self.databases.len()
    }

    pub fn is_empty(&self) -> bool {
        self.databases.is_empty()
    }

    pub fn declared_retained_memory_bytes(&self) -> usize {
        self.declared_retained_memory_bytes
    }
}

fn preflight(
    registrations: &[EncryptedDatabaseRegistration],
    aggregate_retained_memory_hard_bytes: usize,
) -> Result<usize> {
    if registrations.is_empty() || registrations.len() > MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES {
        return Err(invalid("encrypted database registry size is invalid"));
    }
    if aggregate_retained_memory_hard_bytes == 0
        || aggregate_retained_memory_hard_bytes > isize::MAX as usize
    {
        return Err(invalid(
            "encrypted database registry aggregate memory limit is invalid",
        ));
    }

    let mut names = BTreeSet::new();
    let mut database_ids = BTreeSet::new();
    let mut security_domains = BTreeSet::new();
    let mut roots = Vec::with_capacity(registrations.len());
    let mut retained_memory = 0_usize;
    for registration in registrations {
        if !names.insert(registration.name.clone()) {
            return Err(invalid("encrypted database registry name is duplicated"));
        }
        let encryption = registration.config.encryption.as_ref().ok_or_else(|| {
            invalid("encrypted database registry entry requires an encryption profile")
        })?;
        if !database_ids.insert(encryption.database_id()) {
            return Err(invalid(
                "encrypted database registry database identity is duplicated",
            ));
        }
        if !security_domains.insert(encryption.security_domain()) {
            return Err(invalid(
                "encrypted database registry security domain is duplicated",
            ));
        }
        roots.push(normalize_target_root(&registration.config.data_dir)?);
        retained_memory = retained_memory
            .checked_add(registration.config.resources.retained_memory_hard_bytes)
            .ok_or_else(|| invalid("encrypted database registry memory limit overflow"))?;
    }

    roots.sort();
    for pair in roots.windows(2) {
        if pair[1].starts_with(&pair[0]) {
            return Err(invalid("encrypted database registry data roots overlap"));
        }
    }
    if retained_memory > aggregate_retained_memory_hard_bytes {
        return Err(Error::Backpressure {
            code: "MULTI_DATABASE_MEMORY_LIMIT_EXCEEDED".into(),
            message: "encrypted database registry declared memory exceeds its process limit".into(),
        });
    }
    Ok(retained_memory)
}

fn normalize_target_root(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::RootDir | Component::Normal(_)))
    {
        return Err(invalid(
            "encrypted database registry data root must be an absolute normalized path",
        ));
    }

    let mut observed = PathBuf::new();
    for component in path.components() {
        observed.push(component.as_os_str());
        match std::fs::symlink_metadata(&observed) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(invalid(
                    "encrypted database registry data root contains a symbolic link",
                ));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(invalid(
                    "encrypted database registry data root ancestor is not a directory",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => {
                return Err(invalid(
                    "encrypted database registry data root cannot be inspected",
                ));
            }
        }
    }

    let mut existing = path.to_path_buf();
    let mut suffix = Vec::<OsString>::new();
    loop {
        match std::fs::symlink_metadata(&existing) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(invalid(
                        "encrypted database registry data root ancestor is invalid",
                    ));
                }
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let leaf = existing.file_name().ok_or_else(|| {
                    invalid("encrypted database registry data root has no existing ancestor")
                })?;
                suffix.push(leaf.to_os_string());
                if !existing.pop() {
                    return Err(invalid(
                        "encrypted database registry data root has no existing ancestor",
                    ));
                }
            }
            Err(_) => {
                return Err(invalid(
                    "encrypted database registry data root cannot be inspected",
                ));
            }
        }
    }
    let mut normalized = std::fs::canonicalize(existing)
        .map_err(|_| invalid("encrypted database registry data root cannot be canonicalized"))?;
    for component in suffix.into_iter().rev() {
        normalized.push(component);
    }
    Ok(normalized)
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
    use zeroize::Zeroizing;

    use super::*;
    use crate::DatabaseEncryptionConfig;
    use crate::model::{MemoryKind, MemoryWriteRequest};

    struct TestProvider {
        key_id: String,
        calls: AtomicUsize,
    }

    impl TestProvider {
        fn new(key_id: &str) -> Self {
            Self {
                key_id: key_id.into(),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl KeyProvider for TestProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if expected_key_id != self.key_id {
                return Err(KeyProviderError::AccessDenied);
            }
            GeneratedDataKey::new(self.key_id.clone(), vec![7], Zeroizing::new([7; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped_key: &[u8],
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if expected_key_id != self.key_id || wrapped_key != [7] {
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(Zeroizing::new([7; 32]))
        }
    }

    fn registration(
        parent: &Path,
        name: &str,
        identity: u8,
    ) -> (EncryptedDatabaseRegistration, Arc<TestProvider>) {
        let key_id = format!("registry-test-key-{identity}");
        let provider = Arc::new(TestProvider::new(&key_id));
        let config = DatabaseConfig::new(parent.join(name)).with_encryption(
            DatabaseEncryptionConfig::new([identity; 16], [identity + 64; 16], key_id).unwrap(),
        );
        (
            EncryptedDatabaseRegistration::new(
                DatabaseName::parse(name).unwrap(),
                config,
                provider.clone(),
            ),
            provider,
        )
    }

    #[test]
    fn names_are_strict_and_debug_redacts_registration() {
        for invalid_name in ["", "1db", "UPPER", "under_score", "a/child"] {
            assert!(DatabaseName::parse(invalid_name).is_err());
        }
        assert!(DatabaseName::parse("a".repeat(63)).is_ok());
        assert!(DatabaseName::parse("a".repeat(64)).is_err());

        let parent = tempfile::tempdir().unwrap();
        let (registration, _) = registration(parent.path(), "alpha", 1);
        let debug = format!("{registration:?}");
        assert!(debug.contains("alpha"));
        assert!(!debug.contains(parent.path().to_string_lossy().as_ref()));
        assert!(!debug.contains("registry-test-key"));
    }

    #[test]
    fn preflight_rejects_duplicates_overlap_and_memory_without_provider_calls() {
        let parent = tempfile::tempdir().unwrap();
        let (first, first_provider) = registration(parent.path(), "alpha", 1);
        let (mut second, second_provider) = registration(parent.path(), "beta", 2);
        second.config.data_dir = first.config.data_dir.join("nested");
        let limit = first
            .config
            .resources
            .retained_memory_hard_bytes
            .checked_mul(2)
            .unwrap();
        assert!(
            EncryptedDatabaseRegistry::open(
                vec![first, second],
                DatabaseRuntime::default(),
                limit,
            )
            .is_err()
        );
        assert_eq!(first_provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(second_provider.calls.load(Ordering::SeqCst), 0);
        assert!(!parent.path().join("alpha").exists());

        let (first, first_provider) = registration(parent.path(), "alpha", 3);
        let one_less = first.config.resources.retained_memory_hard_bytes - 1;
        assert!(
            EncryptedDatabaseRegistry::open(vec![first], DatabaseRuntime::default(), one_less,)
                .is_err()
        );
        assert_eq!(first_provider.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn preflight_enforces_entry_and_identity_boundaries_without_opening() {
        let parent = tempfile::tempdir().unwrap();
        let mut registrations = Vec::new();
        let mut providers = Vec::new();
        for identity in 1..=MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES {
            let (registration, provider) = registration(
                parent.path(),
                &format!("database-{identity}"),
                u8::try_from(identity).unwrap(),
            );
            registrations.push(registration);
            providers.push(provider);
        }
        let per_database = registrations[0].config.resources.retained_memory_hard_bytes;
        let limit = per_database
            .checked_mul(MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES)
            .unwrap();
        assert_eq!(preflight(&registrations, limit).unwrap(), limit);
        assert!(
            providers
                .iter()
                .all(|provider| provider.calls.load(Ordering::SeqCst) == 0)
        );

        let (extra, extra_provider) = registration(parent.path(), "database-extra", 63);
        registrations.push(extra);
        assert!(preflight(&registrations, usize::MAX / 2).is_err());
        assert_eq!(extra_provider.calls.load(Ordering::SeqCst), 0);

        let (first, first_provider) = registration(parent.path(), "first", 80);
        let (mut duplicate, duplicate_provider) = registration(parent.path(), "second", 81);
        duplicate.config.encryption = first.config.encryption.clone();
        assert!(preflight(&[first, duplicate], usize::MAX / 2).is_err());
        assert_eq!(first_provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(duplicate_provider.calls.load(Ordering::SeqCst), 0);
    }

    #[cfg(unix)]
    #[test]
    fn preflight_rejects_symlinked_root_without_side_effects() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let real = parent.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = parent.path().join("link");
        symlink(&real, &link).unwrap();
        let (mut registration, provider) = registration(parent.path(), "alpha", 1);
        registration.config.data_dir = link.join("database");
        let limit = registration.config.resources.retained_memory_hard_bytes;
        assert!(
            EncryptedDatabaseRegistry::open(vec![registration], DatabaseRuntime::default(), limit,)
                .is_err()
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(!real.join("database").exists());
    }

    #[test]
    fn two_databases_open_with_distinct_roots_and_shared_device_registry() {
        let parent = tempfile::tempdir().unwrap();
        let (first, first_provider) = registration(parent.path(), "alpha", 1);
        let (second, second_provider) = registration(parent.path(), "beta", 2);
        let per_database = first.config.resources.retained_memory_hard_bytes;
        let runtime = DatabaseRuntime::default();
        let registry = EncryptedDatabaseRegistry::open(
            vec![first, second],
            runtime.clone(),
            per_database.checked_mul(2).unwrap(),
        )
        .unwrap();
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.declared_retained_memory_bytes(), per_database * 2);
        assert_eq!(
            registry
                .get(&DatabaseName::parse("alpha").unwrap())
                .unwrap()
                .commit_seq()
                .unwrap(),
            0
        );
        assert_eq!(
            registry
                .get(&DatabaseName::parse("beta").unwrap())
                .unwrap()
                .commit_seq()
                .unwrap(),
            0
        );
        assert!(first_provider.calls.load(Ordering::SeqCst) > 0);
        assert!(second_provider.calls.load(Ordering::SeqCst) > 0);
        assert_eq!(runtime.snapshot().unwrap().devices.len(), 1);
        assert!(parent.path().join("alpha").join("FORMAT").is_file());
        assert!(parent.path().join("beta").join("FORMAT").is_file());
    }

    #[test]
    fn same_tenant_and_memory_identity_remain_isolated_between_databases() {
        let parent = tempfile::tempdir().unwrap();
        let (first, _) = registration(parent.path(), "alpha", 1);
        let (second, _) = registration(parent.path(), "beta", 2);
        let limit = first
            .config
            .resources
            .retained_memory_hard_bytes
            .checked_mul(2)
            .unwrap();
        let registry =
            EncryptedDatabaseRegistry::open(vec![first, second], DatabaseRuntime::default(), limit)
                .unwrap();
        let alpha = registry
            .get(&DatabaseName::parse("alpha").unwrap())
            .unwrap();
        let beta = registry.get(&DatabaseName::parse("beta").unwrap()).unwrap();
        let request = |marker: &str| MemoryWriteRequest {
            id: Some("shared-memory".into()),
            kind: MemoryKind::Episodic,
            agent_id: "shared-agent".into(),
            content: serde_json::json!({"database": marker}),
            text: format!("isolated {marker}"),
            source_digest: Some(format!(
                "sha256:{}",
                if marker == "alpha" { "a" } else { "b" }.repeat(64)
            )),
            provenance_ids: Vec::new(),
            event_time: Some(1),
            expires_at: None,
            expected_version: None,
        };
        alpha
            .upsert_memory("shared-tenant", "alpha-write", &request("alpha"))
            .unwrap();
        assert_eq!(alpha.memories("shared-tenant", None).unwrap().len(), 1);
        assert!(beta.memories("shared-tenant", None).unwrap().is_empty());

        beta.upsert_memory("shared-tenant", "beta-write", &request("beta"))
            .unwrap();
        let alpha_rows = alpha.memories("shared-tenant", None).unwrap();
        let beta_rows = beta.memories("shared-tenant", None).unwrap();
        assert_eq!(alpha_rows[0].id, beta_rows[0].id);
        assert_eq!(alpha_rows[0].content["database"], "alpha");
        assert_eq!(beta_rows[0].content["database"], "beta");
        assert_eq!(alpha.commit_seq().unwrap(), 1);
        assert_eq!(beta.commit_seq().unwrap(), 1);
    }

    #[test]
    fn partial_open_failure_releases_prior_locks_and_identity_mismatch_fails_closed() {
        let parent = tempfile::tempdir().unwrap();
        let (first, _) = registration(parent.path(), "alpha", 1);
        let per_database = first.config.resources.retained_memory_hard_bytes;
        let (mut failing, failing_provider) = registration(parent.path(), "beta", 2);
        failing.config.encryption =
            Some(DatabaseEncryptionConfig::new([2; 16], [66; 16], "provider-will-reject").unwrap());
        assert!(
            EncryptedDatabaseRegistry::open(
                vec![first, failing],
                DatabaseRuntime::default(),
                per_database * 2,
            )
            .is_err()
        );
        assert!(parent.path().join("alpha").is_dir());
        assert!(failing_provider.calls.load(Ordering::SeqCst) > 0);

        let (correct, _) = registration(parent.path(), "alpha", 1);
        let reopened = EncryptedDatabaseRegistry::open(
            vec![correct],
            DatabaseRuntime::default(),
            per_database,
        )
        .unwrap();
        assert_eq!(reopened.len(), 1);
        drop(reopened);

        let provider = Arc::new(TestProvider::new("registry-test-key-1"));
        let wrong_identity = DatabaseConfig::new(parent.path().join("alpha")).with_encryption(
            DatabaseEncryptionConfig::new([9; 16], [73; 16], "registry-test-key-1").unwrap(),
        );
        let wrong = EncryptedDatabaseRegistration::new(
            DatabaseName::parse("alpha").unwrap(),
            wrong_identity,
            provider,
        );
        assert!(
            EncryptedDatabaseRegistry::open(vec![wrong], DatabaseRuntime::default(), per_database,)
                .is_err()
        );
    }
}
