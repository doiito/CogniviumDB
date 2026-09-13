use std::fmt::Debug;

use cognivium_common::Result;

use crate::format::RetentionRecord;

pub trait RetentionRecordCursor: Debug + Send {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>>;
}

pub trait RetentionRecordSource: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>>;
}
