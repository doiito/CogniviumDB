use std::fmt;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::ResourceGovernorConfig;
use serde::{Deserialize, Serialize};

use crate::engine::LearnedSparseRuntimeConfig;

pub const LEARNED_SPARSE_CONFIG_SCHEMA_VERSION: u16 = 1;
pub const MAX_LEARNED_SPARSE_CONFIG_BYTES: usize = 256 * 1024;
const DOMAIN: &[u8] = b"CogniviumDB.LearnedSparseRuntimeConfig.v1\0";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    schema_version: u16,
    runtime: LearnedSparseRuntimeConfig,
}

#[derive(PartialEq, Eq)]
struct Document {
    runtime: LearnedSparseRuntimeConfig,
    canonical: Vec<u8>,
    digest: [u8; 32],
}

/// An immutable, statically validated snapshot. Loading it does not read model
/// files, load a native runtime, create a database, or contact the network.
#[derive(Clone, PartialEq, Eq)]
pub struct LearnedSparseConfigDocument(Arc<Document>);

impl fmt::Debug for LearnedSparseConfigDocument {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LearnedSparseConfigDocument")
            .field("schema_version", &LEARNED_SPARSE_CONFIG_SCHEMA_VERSION)
            .field("digest", &Digest::from_blake3_bytes(self.0.digest))
            .field("runtime", &"<redacted>")
            .finish()
    }
}

impl LearnedSparseConfigDocument {
    pub fn new(
        runtime: LearnedSparseRuntimeConfig,
        resources: &ResourceGovernorConfig,
    ) -> Result<Self> {
        Self::validated(
            Wire {
                schema_version: LEARNED_SPARSE_CONFIG_SCHEMA_VERSION,
                runtime,
            },
            resources,
        )
    }

    pub fn parse(bytes: &[u8], resources: &ResourceGovernorConfig) -> Result<Self> {
        if bytes.is_empty() || bytes.len() > MAX_LEARNED_SPARSE_CONFIG_BYTES {
            return Err(invalid(
                "SPARSE_CONFIG_LIMIT",
                "sparse configuration size is invalid",
            ));
        }
        let wire = serde_json::from_slice(bytes).map_err(|error| {
            invalid(
                "SPARSE_CONFIG_JSON",
                format!(
                    "sparse configuration JSON is invalid at line {} column {}",
                    error.line(),
                    error.column()
                ),
            )
        })?;
        Self::validated(wire, resources)
    }

    pub fn load(path: &Path, resources: &ResourceGovernorConfig) -> Result<Self> {
        let bytes = super::bounded_file::read(path, MAX_LEARNED_SPARSE_CONFIG_BYTES)?;
        Self::parse(&bytes, resources)
    }

    fn validated(wire: Wire, resources: &ResourceGovernorConfig) -> Result<Self> {
        if wire.schema_version != LEARNED_SPARSE_CONFIG_SCHEMA_VERSION {
            return Err(invalid(
                "SPARSE_CONFIG_VERSION",
                "unsupported sparse configuration schema",
            ));
        }
        resources
            .validate()
            .map_err(|_| invalid("SPARSE_CONFIG_INVALID", "parent resource policy is invalid"))?;
        wire.runtime.validate(resources).map_err(|_| {
            invalid(
                "SPARSE_CONFIG_INVALID",
                "sparse runtime limits, paths or provider configuration are invalid",
            )
        })?;
        let canonical = serde_json::to_vec(&wire).map_err(|_| {
            invalid(
                "SPARSE_CONFIG_JSON",
                "sparse configuration cannot be encoded",
            )
        })?;
        if canonical.len() > MAX_LEARNED_SPARSE_CONFIG_BYTES {
            return Err(invalid(
                "SPARSE_CONFIG_LIMIT",
                "canonical sparse configuration exceeds its limit",
            ));
        }
        let mut hash = blake3::Hasher::new();
        hash.update(DOMAIN);
        hash.update(&canonical);
        Ok(Self(Arc::new(Document {
            runtime: wire.runtime,
            canonical,
            digest: *hash.finalize().as_bytes(),
        })))
    }

    pub fn runtime(&self) -> &LearnedSparseRuntimeConfig {
        &self.0.runtime
    }

    /// Explicit configuration export; unlike Debug this contains operator paths.
    pub fn canonical_json(&self) -> &[u8] {
        &self.0.canonical
    }

    pub fn digest(&self) -> [u8; 32] {
        self.0.digest
    }
}

fn invalid(code: &str, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

/// One strong-typed serde bridge, not a second provider configuration schema.
pub(crate) mod provider {
    use cognivium_index_sparse_paged::PagedSparseConfig;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        let config: PagedSparseConfig = serde_json::from_slice(bytes)
            .map_err(|_| serde::ser::Error::custom("invalid sparse provider configuration"))?;
        config.serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let config = PagedSparseConfig::deserialize(deserializer)?;
        serde_json::to_vec(&config)
            .map_err(|_| serde::de::Error::custom("invalid sparse provider configuration"))
    }
}

#[cfg(test)]
mod tests;
