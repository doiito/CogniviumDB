use cognivium_common::Result;
use cognivium_index_api::{ArtifactReadWriteSeek, ArtifactSeekableFileEmitter};

use crate::partition_directory::{
    PartitionDirectoryBuildPlan, PartitionDirectoryFileIdentity, PartitionDirectoryFileSummary,
    PartitionDirectoryStreamWriter,
};

use super::source::PartitionDirectoryRecordSource;

#[derive(Debug)]
pub struct PartitionDirectorySeekableEmitter<S> {
    source: S,
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
    plan: PartitionDirectoryBuildPlan,
    summary: Option<PartitionDirectoryFileSummary>,
    consumed: bool,
}

impl<S: PartitionDirectoryRecordSource> PartitionDirectorySeekableEmitter<S> {
    pub fn new(
        source: S,
        maximum_node_bytes: usize,
        identity: PartitionDirectoryFileIdentity,
        plan: PartitionDirectoryBuildPlan,
    ) -> Result<Self> {
        if plan
            != crate::partition_directory::plan_partition_directory_build(
                plan.shape,
                maximum_node_bytes,
            )?
        {
            return Err(super::corrupt(
                "partition-directory seekable plan is not canonical",
            ));
        }
        Ok(Self {
            source,
            maximum_node_bytes,
            identity,
            plan,
            summary: None,
            consumed: false,
        })
    }

    pub const fn summary(&self) -> Option<PartitionDirectoryFileSummary> {
        self.summary
    }

    pub const fn source(&self) -> &S {
        &self.source
    }
}

impl<S: PartitionDirectoryRecordSource> ArtifactSeekableFileEmitter
    for PartitionDirectorySeekableEmitter<S>
{
    fn maximum_bytes(&self) -> u64 {
        self.plan.final_bytes_upper_bound
    }

    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        u64::from(self.plan.maximum_height)
            .checked_add(2)
            .and_then(|nodes| nodes.checked_mul(self.maximum_node_bytes as u64))
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        if self.consumed {
            return Err(super::corrupt(
                "partition-directory seekable emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        let mut writer = PartitionDirectoryStreamWriter::new(
            output,
            self.maximum_node_bytes,
            self.identity,
            self.plan,
        )?;
        while let Some(record) = self.source.next_record()? {
            writer.push(record)?;
        }
        let result = writer.finish()?;
        self.summary = Some(result.summary);
        Ok(())
    }
}
