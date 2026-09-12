use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::PagedVectorConfig;
use crate::build::external::layout::{LayoutReader, LayoutSummary};
use crate::build::external::run::RunSpec;
use crate::config::DIRECT_ROOT_TARGET_BYTES;
use crate::format::{DataPlan, DirectoryStreamSummary, write_direct_directory_cursor};

const DIRECTORY_HEADER_BYTES: u64 = 96;
const ROOT_ENTRY_BYTES: u64 = 88;

#[derive(Debug)]
pub(crate) struct DirectFinalDirectoryEmitter {
    layout_source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
    expected: LayoutSummary,
    maximum_bytes: u64,
    summary: Option<DirectoryStreamSummary>,
}

impl DirectFinalDirectoryEmitter {
    pub(crate) fn new(
        layout_source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
        expected: LayoutSummary,
    ) -> Result<Self> {
        if expected.data.plan != plan {
            return Err(contract("directory layout and data plans disagree"));
        }
        let root_bytes = expected
            .leaf_count
            .checked_mul(ROOT_ENTRY_BYTES)
            .ok_or_else(|| limit("directory root byte count overflow"))?;
        if root_bytes > DIRECT_ROOT_TARGET_BYTES as u64 {
            return Err(limit("directory requires hierarchical final emission"));
        }
        let maximum_bytes = DIRECTORY_HEADER_BYTES
            .checked_add(root_bytes)
            .and_then(|bytes| bytes.checked_add(expected.leaf_bytes))
            .ok_or_else(|| limit("directory final byte count overflow"))?;
        Ok(Self {
            layout_source,
            spec,
            plan,
            config: config.clone(),
            expected,
            maximum_bytes,
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<DirectoryStreamSummary> {
        self.summary
    }

    fn open_layout(&self) -> Result<LayoutReader> {
        let reader = LayoutReader::open(
            self.layout_source.clone(),
            self.spec,
            self.plan,
            &self.config,
        )?;
        if reader.summary() != self.expected {
            return Err(corrupt("directory layout scratch changed before emission"));
        }
        Ok(reader)
    }
}

impl ArtifactFileEmitter for DirectFinalDirectoryEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("final directory emitter cannot be consumed twice"));
        }
        let mut root_source = self.open_layout()?;
        let mut leaf_source = self.open_layout()?;
        let summary = write_direct_directory_cursor(
            &mut root_source,
            &mut leaf_source,
            self.expected.leaf_count,
            self.expected.leaf_bytes,
            self.plan.tenant_count,
            self.plan.record_count,
            &self.config,
            output,
        )?;
        if summary.file_bytes != self.maximum_bytes {
            return Err(corrupt(
                "final directory bytes disagree with its frozen layout",
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
