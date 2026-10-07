//! Logical record streams shared by retention generation algorithms.

use std::fmt::Debug;

use cognivium_common::{Deadline, Result};

use crate::RetentionRecord;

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
