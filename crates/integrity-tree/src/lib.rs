//! Versioned, provider-neutral chunk integrity trees.
mod algorithm;
mod builder;
mod builder_external;
mod format;
mod plan;
mod proof;
mod reader;

pub use algorithm::{
    AlgorithmKey, BLAKE3_BINARY_ALGORITHM_ID, BUILTIN_ALGORITHM_VERSION,
    FIRST_EXTENSION_ALGORITHM_ID, IntegrityTreeAlgorithm, IntegrityTreeRegistry, TreeConfiguration,
};
pub use builder::{TreeBuildReceipt, build_tree};
pub use builder_external::{TreeBuildWorkspace, build_tree_external};
pub use plan::{
    FORMAT_VERSION, MAXIMUM_LEAF_BYTES, MINIMUM_LEAF_BYTES, TreeBuildPlan, TreeExternalBuildPlan,
    TreeLimits, TreePageCacheConfig, TreeReadPlan, TreeShapePlan,
};
pub use proof::{
    AuthenticatedRangeProof, FullPayloadProof, LeafRange, ProgressiveRangeProof,
    TreeDifferenceLimits, TreeDifferenceReport,
};
pub use reader::TreeIndex;

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TreeDescriptor {
    pub format_version: u16,
    pub algorithm: AlgorithmKey,
    pub algorithm_config: Vec<u8>,
    pub algorithm_config_digest: Digest,
    pub leaf_bytes: u32,
    pub payload_bytes: u64,
    pub leaf_count: u64,
    pub node_count: u64,
    pub level_count: u32,
    pub root_digest: Digest,
    pub file_digest: Digest,
}

impl TreeDescriptor {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != FORMAT_VERSION {
            return Err(invalid("integrity tree format version is unsupported"));
        }
        let config = TreeConfiguration::new(
            self.algorithm,
            self.leaf_bytes,
            self.algorithm_config.clone(),
        )?;
        if config.canonical_digest() != self.algorithm_config_digest {
            return Err(corrupt(
                "integrity tree algorithm configuration digest differs",
            ));
        }
        validate_digest(&self.root_digest, "root")?;
        validate_digest(&self.file_digest, "file")?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TreeEnvelope {
    pub descriptor: TreeDescriptor,
    pub sidecar_bytes: u64,
    pub sidecar_digest: Digest,
}

impl TreeEnvelope {
    pub fn validate(&self) -> Result<()> {
        self.descriptor.validate()?;
        validate_digest(&self.sidecar_digest, "sidecar")?;
        if self.sidecar_bytes == 0 {
            return Err(corrupt("integrity tree sidecar is empty"));
        }
        Ok(())
    }
}

fn validate_digest(digest: &Digest, label: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(corrupt(format!("integrity tree {label} digest is invalid")));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_INTEGRITY_TREE", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("INTEGRITY_TREE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INTEGRITY_TREE_LIMIT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    cognivium_common::io_errors::stable_io_error("INTEGRITY_TREE_IO", error)
}

#[cfg(test)]
mod builder_external_tests;
#[cfg(test)]
mod difference_tests;
#[cfg(test)]
mod tests;
