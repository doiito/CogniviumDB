use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::PagedVectorConfig;
use crate::build::external::branches::{BranchReader, BranchSummary};
use crate::build::external::layout::{LayoutReader, LayoutSummary};
use crate::build::external::run::RunSpec;
use crate::config::DIRECT_ROOT_TARGET_BYTES;
use crate::format::{
    DataPlan, DirectoryStreamSummary, write_direct_directory_cursor,
    write_hierarchical_directory_cursor,
};

const DIRECTORY_HEADER_BYTES: u64 = 96;
const ROOT_ENTRY_BYTES: u64 = 88;

pub(crate) fn requires_hierarchical(layout: LayoutSummary) -> Result<bool> {
    let root_bytes = layout
        .leaf_count
        .checked_mul(ROOT_ENTRY_BYTES)
        .ok_or_else(|| limit("directory root byte count overflow"))?;
    Ok(root_bytes > DIRECT_ROOT_TARGET_BYTES as u64)
}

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
            self.expected.route.is_some(),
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

#[derive(Debug)]
pub(crate) struct HierarchicalFinalDirectoryEmitter {
    layout_source: Arc<dyn ArtifactByteSource>,
    branch_source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
    layout: LayoutSummary,
    branches: BranchSummary,
    maximum_bytes: u64,
    summary: Option<DirectoryStreamSummary>,
}

impl HierarchicalFinalDirectoryEmitter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        layout_source: Arc<dyn ArtifactByteSource>,
        branch_source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
        layout: LayoutSummary,
        branches: BranchSummary,
    ) -> Result<Self> {
        if layout.data.plan != plan
            || branches.leaf_count != layout.leaf_count
            || branches.leaf_start
                != DIRECTORY_HEADER_BYTES
                    .checked_add(
                        branches
                            .branch_count
                            .checked_mul(ROOT_ENTRY_BYTES)
                            .ok_or_else(|| limit("directory root byte count overflow"))?,
                    )
                    .and_then(|bytes| bytes.checked_add(branches.branch_bytes))
                    .ok_or_else(|| limit("directory leaf start overflow"))?
        {
            return Err(contract("hierarchical directory inputs disagree"));
        }
        let maximum_bytes = branches
            .leaf_start
            .checked_add(layout.leaf_bytes)
            .ok_or_else(|| limit("hierarchical directory bytes overflow"))?;
        Ok(Self {
            layout_source,
            branch_source,
            spec,
            plan,
            config: config.clone(),
            layout,
            branches,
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
        if reader.summary() != self.layout {
            return Err(corrupt("hierarchical layout changed before emission"));
        }
        Ok(reader)
    }

    fn open_branches(&self) -> Result<BranchReader> {
        BranchReader::open(
            self.branch_source.clone(),
            self.spec,
            self.branches,
            &self.config,
        )
    }
}

impl ArtifactFileEmitter for HierarchicalFinalDirectoryEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt(
                "hierarchical directory emitter cannot be consumed twice",
            ));
        }
        let mut root_source = self.open_branches()?;
        let mut branch_source = self.open_branches()?;
        let mut leaf_source = self.open_layout()?;
        let summary = write_hierarchical_directory_cursor(
            &mut root_source,
            &mut branch_source,
            &mut leaf_source,
            self.branches.branch_count,
            self.branches.branch_bytes,
            self.layout.leaf_count,
            self.layout.leaf_bytes,
            self.plan.tenant_count,
            self.plan.record_count,
            &self.config,
            self.layout.route.is_some(),
            output,
        )?;
        if summary.file_bytes != self.maximum_bytes {
            return Err(corrupt(
                "hierarchical directory bytes disagree with frozen geometry",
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
