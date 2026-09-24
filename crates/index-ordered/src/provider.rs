use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::sync::{Arc, RwLock};

use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_types::{CommitSeq, ProviderId};

use crate::{OrderedIdentity, OrderedIdentityDirectory, OrderedIdentityIndex};

pub const BUILTIN_ORDERED_IDENTITY_PROVIDER: &str = "builtin.ordered.persistent-avl@1";
const MAX_PROVIDER_ID_BYTES: usize = 128;
const MAX_PROVIDERS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderedIdentityProviderKey {
    id: ProviderId,
    version: u32,
}

impl OrderedIdentityProviderKey {
    pub fn new(id: ProviderId, version: u32) -> Result<Self> {
        let value = id.as_str();
        if version == 0
            || value.len() > MAX_PROVIDER_ID_BYTES
            || value.trim() != value
            || value.chars().any(char::is_control)
            || value.contains('@')
        {
            return Err(invalid_key());
        }
        Ok(Self { id, version })
    }

    pub fn parse(value: &str) -> Result<Self> {
        if value.trim() != value {
            return Err(invalid_key());
        }
        let (id, version) = value.rsplit_once('@').ok_or_else(invalid_key)?;
        let version = version.parse::<u32>().map_err(|_| invalid_key())?;
        Self::new(ProviderId::parse(id).map_err(|_| invalid_key())?, version)
    }

    pub fn builtin() -> Self {
        Self::parse(BUILTIN_ORDERED_IDENTITY_PROVIDER)
            .expect("built-in ordered identity provider key is valid")
    }

    pub fn id(&self) -> &ProviderId {
        &self.id
    }

    pub const fn version(&self) -> u32 {
        self.version
    }
}

impl Display for OrderedIdentityProviderKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}@{}", self.id.as_str(), self.version)
    }
}

pub trait OrderedIdentityProvider: std::fmt::Debug + Send + Sync {
    fn key(&self) -> OrderedIdentityProviderKey;

    fn empty(&self, memory: SharedMemoryBudget) -> Result<Arc<dyn OrderedIdentityDirectory>>;

    fn rebuild_fallible(
        &self,
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: &mut dyn Iterator<Item = Result<OrderedIdentity>>,
    ) -> Result<Arc<dyn OrderedIdentityDirectory>>;
}

#[derive(Debug, Default)]
pub struct PersistentAvlOrderedIdentityProvider;

impl OrderedIdentityProvider for PersistentAvlOrderedIdentityProvider {
    fn key(&self) -> OrderedIdentityProviderKey {
        OrderedIdentityProviderKey::builtin()
    }

    fn empty(&self, memory: SharedMemoryBudget) -> Result<Arc<dyn OrderedIdentityDirectory>> {
        Ok(Arc::new(OrderedIdentityIndex::empty_for_provider(
            memory,
            self.key(),
        )))
    }

    fn rebuild_fallible(
        &self,
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: &mut dyn Iterator<Item = Result<OrderedIdentity>>,
    ) -> Result<Arc<dyn OrderedIdentityDirectory>> {
        Ok(Arc::new(OrderedIdentityIndex::rebuild_for_provider(
            memory,
            self.key(),
            watermark,
            identities,
        )?))
    }
}

#[derive(Default)]
pub struct OrderedIdentityProviderRegistry {
    providers: RwLock<BTreeMap<OrderedIdentityProviderKey, Arc<dyn OrderedIdentityProvider>>>,
}

impl std::fmt::Debug for OrderedIdentityProviderRegistry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let count = self.providers.read().map_or(0, |providers| providers.len());
        formatter
            .debug_struct("OrderedIdentityProviderRegistry")
            .field("provider_count", &count)
            .finish()
    }
}

impl OrderedIdentityProviderRegistry {
    pub fn with_builtins() -> Result<Self> {
        let registry = Self::default();
        registry.register(Arc::new(PersistentAvlOrderedIdentityProvider))?;
        Ok(registry)
    }

    pub fn register(&self, provider: Arc<dyn OrderedIdentityProvider>) -> Result<()> {
        let key = provider.key();
        OrderedIdentityProviderKey::new(key.id().clone(), key.version())?;
        let mut providers = self.providers.write().map_err(lock_error)?;
        if providers.contains_key(&key) {
            return Err(StableError::new(
                "DUPLICATE_ORDERED_IDENTITY_PROVIDER",
                format!("ordered identity provider {key} is already registered"),
            ));
        }
        if providers.len() == MAX_PROVIDERS {
            return Err(StableError::new(
                "ORDERED_IDENTITY_PROVIDER_LIMIT",
                "ordered identity provider registry is full",
            ));
        }
        providers.insert(key, provider);
        Ok(())
    }

    pub fn provider(
        &self,
        key: &OrderedIdentityProviderKey,
    ) -> Result<Arc<dyn OrderedIdentityProvider>> {
        self.providers
            .read()
            .map_err(lock_error)?
            .get(key)
            .cloned()
            .ok_or_else(|| {
                StableError::new(
                    "ORDERED_IDENTITY_PROVIDER_UNAVAILABLE",
                    format!("ordered identity provider {key} is not registered"),
                )
            })
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.providers.read().map_err(lock_error)?.is_empty())
    }
}

fn invalid_key() -> StableError {
    StableError::new(
        "INVALID_ORDERED_IDENTITY_PROVIDER",
        "ordered identity provider must be a 1..128 byte ID followed by @ and a non-zero u32 version",
    )
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    StableError::new(
        "ORDERED_IDENTITY_PROVIDER_LOCK_POISONED",
        "ordered identity provider registry lock poisoned",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct AliasProvider {
        key: OrderedIdentityProviderKey,
    }

    impl OrderedIdentityProvider for AliasProvider {
        fn key(&self) -> OrderedIdentityProviderKey {
            self.key.clone()
        }

        fn empty(&self, memory: SharedMemoryBudget) -> Result<Arc<dyn OrderedIdentityDirectory>> {
            Ok(Arc::new(OrderedIdentityIndex::empty_for_provider(
                memory,
                self.key(),
            )))
        }

        fn rebuild_fallible(
            &self,
            memory: SharedMemoryBudget,
            watermark: CommitSeq,
            identities: &mut dyn Iterator<Item = Result<OrderedIdentity>>,
        ) -> Result<Arc<dyn OrderedIdentityDirectory>> {
            Ok(Arc::new(OrderedIdentityIndex::rebuild_for_provider(
                memory,
                self.key(),
                watermark,
                identities,
            )?))
        }
    }

    #[test]
    fn keys_are_canonical_and_versioned() {
        let key = OrderedIdentityProviderKey::parse("example.ordered@7").unwrap();
        assert_eq!(key.id().as_str(), "example.ordered");
        assert_eq!(key.version(), 7);
        assert_eq!(key.to_string(), "example.ordered@7");
        for invalid in ["", "missing-version", "id@0", " id@1", "id@1 ", "id@x"] {
            assert!(
                OrderedIdentityProviderKey::parse(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn registry_rejects_duplicates_and_selects_the_complete_key() {
        let registry = OrderedIdentityProviderRegistry::with_builtins().unwrap();
        let alias = OrderedIdentityProviderKey::parse("example.ordered@2").unwrap();
        let original: Arc<dyn OrderedIdentityProvider> =
            Arc::new(AliasProvider { key: alias.clone() });
        registry.register(original.clone()).unwrap();
        assert_eq!(registry.provider(&alias).unwrap().key(), alias);
        assert!(
            registry
                .provider(&OrderedIdentityProviderKey::parse("example.ordered@1").unwrap())
                .is_err()
        );
        assert!(
            registry
                .register(Arc::new(AliasProvider {
                    key: OrderedIdentityProviderKey::parse("example.ordered@2").unwrap(),
                }))
                .is_err()
        );
        assert!(Arc::ptr_eq(&registry.provider(&alias).unwrap(), &original));
    }

    #[test]
    fn registry_capacity_and_poisoning_fail_closed() {
        let registry = OrderedIdentityProviderRegistry::with_builtins().unwrap();
        for ordinal in 0..(MAX_PROVIDERS - 1) {
            let key =
                OrderedIdentityProviderKey::parse(&format!("test.provider-{ordinal}@1")).unwrap();
            registry.register(Arc::new(AliasProvider { key })).unwrap();
        }
        let overflow = OrderedIdentityProviderKey::parse("test.provider-overflow@1").unwrap();
        assert_eq!(
            registry
                .register(Arc::new(AliasProvider { key: overflow }))
                .unwrap_err()
                .code,
            "ORDERED_IDENTITY_PROVIDER_LIMIT"
        );

        let poisoned = Arc::new(OrderedIdentityProviderRegistry::default());
        let worker = poisoned.clone();
        assert!(
            std::thread::spawn(move || {
                let _guard = worker.providers.write().unwrap();
                panic!("poison ordered provider registry");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            poisoned.is_empty().unwrap_err().code,
            "ORDERED_IDENTITY_PROVIDER_LOCK_POISONED"
        );
    }
}
