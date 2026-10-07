//! Identity-free options. Durable identity is always supplied by the server.

use cognivium_common::{Result, StableError};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::{CommitSeq, Generation};
use serde::{Deserialize, Serialize};

use crate::build::{
    LocatorScratchConfig, RetentionGenerationBuildConfig, RetentionTableBuildConfig,
};
use crate::format::{
    DataConfig, DataReadLimits, NodeLimits, PageLimits, RetentionTable, TreeConfig, TreeReadLimits,
};
use crate::generation::{RetentionGenerationScrubConfig, RetentionRelationshipScrubConfig};
use crate::provider::{PagedRetentionProviderConfig, PagedRetentionQueryLimits};
use crate::query::RetentionRangeLimits;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagedRetentionOptions {
    pub version: u16,
    #[serde(default)]
    pub data: RetentionDataOptions,
    #[serde(default)]
    pub tree: RetentionTreeOptions,
    #[serde(default)]
    pub locator: RetentionLocatorOptions,
    #[serde(default = "default_queries")]
    pub queries: PagedRetentionQueryLimits,
    #[serde(default)]
    pub verification: RetentionVerificationOptions,
}

impl Default for PagedRetentionOptions {
    fn default() -> Self {
        Self {
            version: 1,
            data: RetentionDataOptions::default(),
            tree: RetentionTreeOptions::default(),
            locator: RetentionLocatorOptions::default(),
            queries: default_queries(),
            verification: RetentionVerificationOptions::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionDataOptions {
    pub target_decoded_page_bytes: usize,
    pub codec: PageCodecKey,
    pub page_limits: PageLimits,
    pub maximum_pages: u64,
    pub maximum_records: u64,
    pub maximum_file_bytes: u64,
}

impl Default for RetentionDataOptions {
    fn default() -> Self {
        Self {
            target_decoded_page_bytes: 64 * 1024,
            codec: PageCodecKey::lz4_fast(),
            page_limits: PageLimits {
                maximum_records: 128,
                ..PageLimits::default()
            },
            maximum_pages: 65_536,
            maximum_records: 1_000_000,
            maximum_file_bytes: 4 * 1024 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionTreeOptions {
    pub node_limits: NodeLimits,
    pub maximum_levels: u8,
    pub maximum_nodes: u64,
    pub maximum_file_bytes: u64,
}

impl Default for RetentionTreeOptions {
    fn default() -> Self {
        Self {
            node_limits: NodeLimits {
                maximum_entries: 512,
                ..NodeLimits::default()
            },
            maximum_levels: 16,
            maximum_nodes: 65_536,
            maximum_file_bytes: 1024 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionLocatorOptions {
    pub target_block_bytes: usize,
    pub maximum_block_bytes: usize,
    pub maximum_locators_per_block: u32,
    pub maximum_file_bytes: u64,
}

impl Default for RetentionLocatorOptions {
    fn default() -> Self {
        Self {
            target_block_bytes: 256 * 1024,
            maximum_block_bytes: 1024 * 1024,
            maximum_locators_per_block: 8192,
            // Permitted cap, not allocation: the existing planner derives the
            // exact worst-case locator bytes from the declared page count.
            maximum_file_bytes: 8 * 1024 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionVerificationOptions {
    pub tree_reads: TreeReadLimits,
    pub data_reads: DataReadLimits,
    pub artifact_hash_buffer_bytes: usize,
    pub relationships: RetentionRelationshipScrubConfig,
}

impl Default for RetentionVerificationOptions {
    fn default() -> Self {
        let queries = default_queries();
        Self {
            tree_reads: queries.tree_reads,
            data_reads: queries.data_reads,
            artifact_hash_buffer_bytes: 64 * 1024,
            relationships: RetentionRelationshipScrubConfig {
                tree_reads: queries.tree_reads,
                data_reads: queries.data_reads,
                range: queries.range,
            },
        }
    }
}

fn default_queries() -> PagedRetentionQueryLimits {
    PagedRetentionQueryLimits {
        maximum_due_results: 256,
        maximum_dependencies: 1024,
        tree_reads: TreeReadLimits {
            maximum_read_calls: 100_000,
            maximum_read_bytes: 2 * 1024 * 1024 * 1024,
        },
        data_reads: DataReadLimits {
            maximum_read_calls: 100_000,
            maximum_read_bytes: 2 * 1024 * 1024 * 1024,
        },
        range: RetentionRangeLimits {
            maximum_pages: 4096,
            maximum_records: 65_536,
            maximum_coalesced_pages: 4,
            maximum_coalesced_bytes: 512 * 1024,
        },
    }
}

impl PagedRetentionOptions {
    pub fn bind(
        self,
        generation: Generation,
        base_seq: CommitSeq,
    ) -> Result<PagedRetentionProviderConfig> {
        if self.version != 1 || generation.0 == 0 || base_seq.0 == 0 {
            return Err(StableError::new(
                "PAGED_RETENTION_OPTIONS",
                "retention options version or server identity is invalid",
            ));
        }
        let table = |table| RetentionTableBuildConfig {
            data: DataConfig {
                table,
                generation: generation.0,
                base_seq: base_seq.0,
                delta_seq: base_seq.0,
                target_decoded_page_bytes: self.data.target_decoded_page_bytes,
                codec: self.data.codec,
                page_limits: self.data.page_limits,
                maximum_pages: self.data.maximum_pages,
                maximum_records: self.data.maximum_records,
                maximum_file_bytes: self.data.maximum_file_bytes,
            },
            tree: TreeConfig {
                table,
                generation: generation.0,
                base_seq: base_seq.0,
                delta_seq: base_seq.0,
                node_limits: self.tree.node_limits,
                maximum_levels: self.tree.maximum_levels,
                maximum_nodes: self.tree.maximum_nodes,
                maximum_file_bytes: self.tree.maximum_file_bytes,
            },
            scratch: LocatorScratchConfig {
                table,
                generation: generation.0,
                base_seq: base_seq.0,
                delta_seq: base_seq.0,
                target_block_bytes: self.locator.target_block_bytes,
                maximum_block_bytes: self.locator.maximum_block_bytes,
                maximum_locators_per_block: self.locator.maximum_locators_per_block,
                maximum_file_bytes: self.locator.maximum_file_bytes,
            },
        };
        let generation = RetentionGenerationBuildConfig {
            schedule: table(RetentionTable::Schedule),
            chunk: table(RetentionTable::Chunk),
            evidence: table(RetentionTable::Evidence),
            claim: table(RetentionTable::Claim),
        };
        let config = PagedRetentionProviderConfig {
            generation,
            queries: self.queries,
            verification: RetentionGenerationScrubConfig {
                generation,
                tree_reads: self.verification.tree_reads,
                data_reads: self.verification.data_reads,
                artifact_hash_buffer_bytes: self.verification.artifact_hash_buffer_bytes,
                relationships: self.verification.relationships,
            },
        };
        config.validate()?;
        Ok(config)
    }
}
