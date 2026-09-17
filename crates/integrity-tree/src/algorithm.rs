use std::{collections::BTreeMap, fmt::Debug, sync::Arc};

use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{invalid, limit};

pub const BLAKE3_BINARY_ALGORITHM_ID: u16 = 1;
pub const BUILTIN_ALGORITHM_VERSION: u16 = 1;
pub const FIRST_EXTENSION_ALGORITHM_ID: u16 = 1024;
const MAXIMUM_REGISTERED_ALGORITHMS: usize = 64;
const MAXIMUM_ALGORITHM_NAME_BYTES: usize = 48;
const MAXIMUM_ALGORITHM_CONFIG_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct AlgorithmKey {
    pub id: u16,
    pub version: u16,
}

impl AlgorithmKey {
    pub const fn new(id: u16, version: u16) -> Self {
        Self { id, version }
    }

    pub const fn blake3_binary_v1() -> Self {
        Self::new(BLAKE3_BINARY_ALGORITHM_ID, BUILTIN_ALGORITHM_VERSION)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TreeConfiguration {
    pub algorithm: AlgorithmKey,
    pub leaf_bytes: u32,
    pub algorithm_config: Vec<u8>,
}

impl TreeConfiguration {
    pub fn new(
        algorithm: AlgorithmKey,
        leaf_bytes: u32,
        algorithm_config: Vec<u8>,
    ) -> Result<Self> {
        let value = Self {
            algorithm,
            leaf_bytes,
            algorithm_config,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        if self.algorithm.id == 0 || self.algorithm.version == 0 {
            return Err(invalid(
                "integrity algorithm ID and version must be nonzero",
            ));
        }
        if self.algorithm_config.len() > MAXIMUM_ALGORITHM_CONFIG_BYTES {
            return Err(limit("integrity algorithm configuration is too large"));
        }
        if self.leaf_bytes < crate::MINIMUM_LEAF_BYTES
            || self.leaf_bytes > crate::MAXIMUM_LEAF_BYTES
            || !self.leaf_bytes.is_power_of_two()
        {
            return Err(invalid(
                "integrity leaf bytes must be a power of two in the supported range",
            ));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-integrity-tree-config-v1\0");
        hasher.update(&self.algorithm.id.to_be_bytes());
        hasher.update(&self.algorithm.version.to_be_bytes());
        hasher.update(&self.leaf_bytes.to_be_bytes());
        hasher.update(&(self.algorithm_config.len() as u64).to_be_bytes());
        hasher.update(&self.algorithm_config);
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    pub(crate) fn canonical_digest_bytes(&self) -> [u8; 32] {
        *blake3::Hash::from_hex(&self.canonical_digest().value)
            .expect("canonical digest is valid hexadecimal")
            .as_bytes()
    }
}

pub trait IntegrityTreeAlgorithm: Debug + Send + Sync {
    fn key(&self) -> AlgorithmKey;
    fn name(&self) -> &'static str;
    fn session_memory_bound(&self, leaf_bytes: usize, config: &[u8]) -> Result<usize>;
    fn validate_config(&self, config: &[u8]) -> Result<()>;
    fn hash_leaf(&self, config_digest: &[u8; 32], ordinal: u64, payload: &[u8]) -> [u8; 32];
    fn hash_parent(
        &self,
        config_digest: &[u8; 32],
        level: u32,
        ordinal: u64,
        left: &[u8; 32],
        right: Option<&[u8; 32]>,
    ) -> [u8; 32];
}

#[derive(Debug, Clone)]
pub struct IntegrityTreeRegistry {
    algorithms: BTreeMap<AlgorithmKey, Arc<dyn IntegrityTreeAlgorithm>>,
    maximum_algorithms: usize,
}

impl Default for IntegrityTreeRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl IntegrityTreeRegistry {
    pub fn new() -> Self {
        Self {
            algorithms: BTreeMap::new(),
            maximum_algorithms: MAXIMUM_REGISTERED_ALGORITHMS,
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .register_builtin(Arc::new(Blake3BinaryV1))
            .expect("built-in integrity algorithm is valid");
        registry
    }

    pub fn register(&mut self, algorithm: Arc<dyn IntegrityTreeAlgorithm>) -> Result<()> {
        if algorithm.key().id < FIRST_EXTENSION_ALGORITHM_ID {
            return Err(invalid(
                "extension integrity algorithm ID is reserved for built-ins",
            ));
        }
        self.register_checked(algorithm)
    }

    pub fn require(&self, key: AlgorithmKey) -> Result<&dyn IntegrityTreeAlgorithm> {
        self.algorithms.get(&key).map(Arc::as_ref).ok_or_else(|| {
            cognivium_common::StableError::new(
                "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE",
                format!(
                    "integrity algorithm ({}, {}) is not registered",
                    key.id, key.version
                ),
            )
        })
    }

    pub(crate) fn resolve(&self, key: AlgorithmKey) -> Result<Arc<dyn IntegrityTreeAlgorithm>> {
        self.algorithms.get(&key).cloned().ok_or_else(|| {
            cognivium_common::StableError::new(
                "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE",
                format!(
                    "integrity algorithm ({}, {}) is not registered",
                    key.id, key.version
                ),
            )
        })
    }

    pub fn len(&self) -> usize {
        self.algorithms.len()
    }

    pub fn is_empty(&self) -> bool {
        self.algorithms.is_empty()
    }

    fn register_builtin(&mut self, algorithm: Arc<dyn IntegrityTreeAlgorithm>) -> Result<()> {
        self.register_checked(algorithm)
    }

    fn register_checked(&mut self, algorithm: Arc<dyn IntegrityTreeAlgorithm>) -> Result<()> {
        let key = algorithm.key();
        if key.id == 0 || key.version == 0 {
            return Err(invalid(
                "integrity algorithm ID and version must be nonzero",
            ));
        }
        let name = algorithm.name();
        if name.is_empty()
            || name.len() > MAXIMUM_ALGORITHM_NAME_BYTES
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(invalid("integrity algorithm name is invalid"));
        }
        if self.algorithms.len() >= self.maximum_algorithms {
            return Err(limit("integrity algorithm registry is full"));
        }
        if self.algorithms.contains_key(&key) {
            return Err(invalid("integrity algorithm is already registered"));
        }
        self.algorithms.insert(key, algorithm);
        Ok(())
    }
}

#[derive(Debug)]
struct Blake3BinaryV1;

impl IntegrityTreeAlgorithm for Blake3BinaryV1 {
    fn key(&self) -> AlgorithmKey {
        AlgorithmKey::blake3_binary_v1()
    }

    fn name(&self) -> &'static str {
        "blake3-binary"
    }

    fn session_memory_bound(&self, _leaf_bytes: usize, config: &[u8]) -> Result<usize> {
        self.validate_config(config)?;
        Ok(std::mem::size_of::<blake3::Hasher>())
    }

    fn validate_config(&self, config: &[u8]) -> Result<()> {
        if config.is_empty() {
            Ok(())
        } else {
            Err(invalid(
                "blake3-binary-v1 does not accept algorithm configuration bytes",
            ))
        }
    }

    fn hash_leaf(&self, config_digest: &[u8; 32], ordinal: u64, payload: &[u8]) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-integrity-leaf-v1\0");
        hasher.update(config_digest);
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(&(payload.len() as u32).to_be_bytes());
        hasher.update(payload);
        *hasher.finalize().as_bytes()
    }

    fn hash_parent(
        &self,
        config_digest: &[u8; 32],
        level: u32,
        ordinal: u64,
        left: &[u8; 32],
        right: Option<&[u8; 32]>,
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-integrity-parent-v1\0");
        hasher.update(config_digest);
        hasher.update(&level.to_be_bytes());
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(&[if right.is_some() { 2 } else { 1 }]);
        hasher.update(left);
        if let Some(right) = right {
            hasher.update(right);
        }
        *hasher.finalize().as_bytes()
    }
}
