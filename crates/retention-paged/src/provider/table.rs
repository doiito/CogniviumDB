use cognivium_common::{ResourceBudget, Result};
use cognivium_page_codec::PageCodecRuntime;

use crate::build::RetentionTableBuildConfig;
use crate::format::{
    DataIndex, DataReadLimits, DataReadSession, TreeIndex, TreeReadLimits, TreeReadSession,
};
use crate::generation::RetentionGenerationFiles;
use crate::query::{RetentionRange, RetentionRangeCursor, RetentionRangeLimits};

#[derive(Debug)]
pub(super) struct ProviderTable {
    pub(super) tree: TreeIndex,
    pub(super) data: DataIndex,
    pub(super) config: RetentionTableBuildConfig,
}

impl ProviderTable {
    pub(super) fn open(
        files: &RetentionGenerationFiles,
        config: RetentionTableBuildConfig,
        budget: &mut ResourceBudget,
        tree_reads: &mut TreeReadSession,
        data_reads: &mut DataReadSession,
    ) -> Result<Self> {
        let tree = TreeIndex::open(
            files.tree(config.data.table),
            config.tree,
            budget,
            tree_reads,
        )?;
        let data = DataIndex::open(
            files.data(config.data.table),
            config.data,
            budget,
            data_reads,
        )?;
        if tree.header().data_page_count != data.header().page_count {
            return Err(super::config::contract(
                "paged retention tree and data page counts disagree",
            ));
        }
        Ok(Self { tree, data, config })
    }

    pub(super) fn sessions(
        &self,
        codecs: PageCodecRuntime,
        tree_limits: TreeReadLimits,
        data_limits: DataReadLimits,
    ) -> Result<(TreeReadSession, DataReadSession)> {
        Ok((
            TreeReadSession::new(tree_limits)?,
            DataReadSession::new(data_limits, codecs, self.config.data)?,
        ))
    }

    pub(super) fn cursor<'a>(
        &'a self,
        range: RetentionRange,
        budget: &mut ResourceBudget,
        tree_reads: &'a mut TreeReadSession,
        data_reads: &'a mut DataReadSession,
        limits: RetentionRangeLimits,
    ) -> Result<RetentionRangeCursor<'a>> {
        RetentionRangeCursor::open(
            range, &self.tree, &self.data, budget, tree_reads, data_reads, limits,
        )
    }
}
