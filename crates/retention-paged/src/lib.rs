#![forbid(unsafe_code)]

pub mod format;
mod source;

pub use source::{
    DataPageLocatorCursor, DataPageLocatorSource, RetentionRecordCursor, RetentionRecordSource,
};
