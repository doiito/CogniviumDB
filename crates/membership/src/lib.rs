//! Versioned, optional full-key membership algorithms. Never an authority store.
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};

mod blocked;
pub use blocked::BlockedBloom12;

pub const HEADER_BYTES: usize = 32;
pub const MAX_ENCODED_BYTES: usize = HEADER_BYTES + 1024 * 1024;
pub const HASH_BLAKE3_128: u16 = 1;
const MAGIC: &[u8; 8] = b"CVMBFL01";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fingerprint {
    low: u64,
    high: u64,
}

impl Fingerprint {
    /// Canonical, architecture-independent bytes for registered algorithms.
    /// Construction remains coupled to the complete key and fixed hash domain.
    pub fn to_le_bytes(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.low.to_le_bytes());
        bytes[8..].copy_from_slice(&self.high.to_le_bytes());
        bytes
    }

    pub fn for_key(key: &[u8]) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-membership-full-key-v1\0");
        hasher.update(key);
        let hash = hasher.finalize();
        Self {
            low: u64::from_le_bytes(hash.as_bytes()[..8].try_into().expect("fixed digest")),
            high: u64::from_le_bytes(hash.as_bytes()[8..16].try_into().expect("fixed digest")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Envelope {
    pub algorithm_id: u16,
    pub algorithm_version: u16,
    pub hash_id: u16,
    pub key_count: u64,
    pub body_bytes: usize,
}

impl Envelope {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_BYTES
            || bytes.len() > MAX_ENCODED_BYTES
            || bytes.get(..8) != Some(MAGIC.as_slice())
        {
            return Err(corrupt("membership envelope magic or length is invalid"));
        }
        let read16 = |offset| {
            u16::from_le_bytes(bytes[offset..offset + 2].try_into().expect("header bounds"))
        };
        let body_bytes =
            u32::from_le_bytes(bytes[24..28].try_into().expect("header bounds")) as usize;
        let value = Self {
            algorithm_id: read16(8),
            algorithm_version: read16(10),
            hash_id: read16(12),
            key_count: u64::from_le_bytes(bytes[16..24].try_into().expect("header bounds")),
            body_bytes,
        };
        if value.algorithm_id == 0
            || value.algorithm_version == 0
            || value.hash_id == 0
            || read16(14) != 0
            || bytes[28..32] != [0; 4]
            || body_bytes.checked_add(HEADER_BYTES) != Some(bytes.len())
        {
            return Err(corrupt("membership envelope fields are noncanonical"));
        }
        Ok(value)
    }

    /// Allocates exactly once; algorithms fill the initially zeroed body in place.
    pub fn allocate(self, maximum: usize) -> Result<Vec<u8>> {
        let length = self
            .body_bytes
            .checked_add(HEADER_BYTES)
            .filter(|n| *n <= maximum && *n <= MAX_ENCODED_BYTES)
            .ok_or_else(|| limit("membership encoded size exceeds its bound"))?;
        if self.algorithm_id == 0 || self.algorithm_version == 0 || self.hash_id == 0 {
            return Err(corrupt("membership IDs must be nonzero"));
        }
        let mut bytes = vec![0; length];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..10].copy_from_slice(&self.algorithm_id.to_le_bytes());
        bytes[10..12].copy_from_slice(&self.algorithm_version.to_le_bytes());
        bytes[12..14].copy_from_slice(&self.hash_id.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.key_count.to_le_bytes());
        bytes[24..28].copy_from_slice(&(self.body_bytes as u32).to_le_bytes());
        Ok(bytes)
    }
}

/// Implementations must be deterministic and never reject an inserted key.
/// Registered code is trusted and must preserve its persistent ID/version.
/// Build must stream keys within `maximum` owned/scratch bytes, with no full
/// key/hash collection. Extra scratch requires a separately reserved extension.
/// Validate/contains must use bounded, allocation-free
/// probing in production. A false return is permitted only for an absent key.
pub trait FilterAlgorithm: Debug + Send + Sync {
    fn id(&self) -> u16;
    fn version(&self) -> u16;
    fn encoded_len(&self, key_count: usize) -> Result<usize>;
    fn build(
        &self,
        keys: &mut dyn Iterator<Item = &[u8]>,
        key_count: usize,
        maximum: usize,
    ) -> Result<Vec<u8>>;
    fn validate(&self, bytes: &[u8]) -> Result<()>;
    fn contains(&self, bytes: &[u8], key: Fingerprint) -> Result<bool>;
}

#[derive(Debug, Clone, Default)]
pub struct FilterRegistry {
    algorithms: BTreeMap<(u16, u16), Arc<dyn FilterAlgorithm>>,
}

impl FilterRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .register(Arc::new(BlockedBloom12))
            .expect("unique built-in algorithm");
        registry
    }
    pub fn register(&mut self, algorithm: Arc<dyn FilterAlgorithm>) -> Result<()> {
        let key = (algorithm.id(), algorithm.version());
        if key.0 == 0 || key.1 == 0 || self.algorithms.contains_key(&key) {
            return Err(StableError::new(
                "INVALID_FILTER_REGISTRY",
                "membership algorithm ID/version must be unique and nonzero",
            ));
        }
        self.algorithms.insert(key, algorithm);
        Ok(())
    }
    pub fn algorithm(&self, id: u16, version: u16) -> Option<&Arc<dyn FilterAlgorithm>> {
        self.algorithms.get(&(id, version))
    }
    /// Unknown optional capabilities produce no absence proof, never false.
    pub fn view<'a>(&'a self, bytes: &'a [u8]) -> Result<Option<FilterView<'a>>> {
        let envelope = Envelope::parse(bytes)?;
        if envelope.hash_id != HASH_BLAKE3_128 {
            return Ok(None);
        }
        let Some(algorithm) = self.algorithm(envelope.algorithm_id, envelope.algorithm_version)
        else {
            return Ok(None);
        };
        algorithm.validate(bytes)?;
        Ok(Some(FilterView {
            algorithm: algorithm.as_ref(),
            bytes,
            envelope,
        }))
    }
}

#[derive(Debug)]
pub struct FilterView<'a> {
    algorithm: &'a dyn FilterAlgorithm,
    bytes: &'a [u8],
    envelope: Envelope,
}
impl FilterView<'_> {
    pub const fn envelope(&self) -> Envelope {
        self.envelope
    }
    pub fn may_contain(&self, key: Fingerprint) -> Result<bool> {
        self.algorithm.contains(self.bytes, key)
    }
}

fn corrupt(message: &'static str) -> StableError {
    StableError::new("MEMBERSHIP_CORRUPT", message)
}
fn limit(message: &'static str) -> StableError {
    StableError::new("MEMBERSHIP_LIMIT", message)
}

#[cfg(test)]
mod tests;
