use std::fmt::Debug;

use cognivium_common::Result;

use crate::format::{DataPageLocator, RetentionRecord};

pub trait RetentionRecordCursor: Debug + Send {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>>;
}

pub trait RetentionRecordSource: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>>;
}

pub trait DataPageLocatorCursor: Debug + Send {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>>;
}

pub trait DataPageLocatorSource: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>>;
}
