//! Logical record streams shared by retention generation algorithms.

use std::fmt::Debug;

use cognivium_common::{Deadline, Result, SharedMemoryBudget};

use crate::{RetentionAuthorityBinding, RetentionRecord, RetentionTable};

#[cfg(test)]
mod tests;

pub trait RetentionRecordCursor: Debug + Send {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>>;
}

pub trait RetentionRecordSource: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>>;
}

/// `false` stops a scan successfully; an error must be returned unchanged.
pub type RetentionExternalRecordSink<'a> = dyn FnMut(RetentionRecord) -> Result<bool> + Send + 'a;

pub trait RetentionExternalRecordSource: Debug + Send + Sync {
    /// Check the supplied deadline and obey the sink's stop/error result.
    /// Implementations must not silently substitute a newer source snapshot.
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()>;
}

/// One pinned authority generation. Implementations own their source pin and
/// metadata charge; callers must not substitute a later snapshot when replaying.
pub trait RetentionGenerationSource: Debug + Send + Sync {
    fn authority(&self) -> &RetentionAuthorityBinding;
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool;

    /// Optional read-only check of known necessary replay conditions.
    /// No source scan, I/O, budget consumption or deadline renewal. Successful
    /// resident checks must not allocate; refusal may own a bounded error.
    /// Success is not a reservation or health proof: every actual scan must
    /// still perform its original admission, charging and validation.
    fn preflight_replay(&self, deadline: Deadline) -> Result<()> {
        deadline.check()
    }

    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()>;

    /// Visits every logical record once. Table order is unspecified; false
    /// stops the entire generation, including tables that have not started.
    /// Providers may fuse shared upstream traversals without changing records.
    fn scan_all(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        for table in [
            RetentionTable::Schedule,
            RetentionTable::Chunk,
            RetentionTable::Evidence,
            RetentionTable::Claim,
        ] {
            let mut stopped = false;
            self.scan_table(table, deadline, &mut |record| {
                deadline.check()?;
                stopped = !sink(record)?;
                Ok(!stopped)
            })?;
            deadline.check()?;
            if stopped {
                return Ok(());
            }
        }
        Ok(())
    }
}
