use std::fmt::Debug;

use cognivium_common::Result;

use crate::format::DataPageLocator;

pub use cognivium_retention_api::source::{RetentionRecordCursor, RetentionRecordSource};

pub trait DataPageLocatorCursor: Debug + Send {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>>;
}

pub trait DataPageLocatorSource: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>>;
}
