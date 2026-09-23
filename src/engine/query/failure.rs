use super::*;
use std::fmt;

pub const QUERY_FAILURE_RECEIPT_VERSION: u16 = 1;

#[derive(Debug)]
pub struct QueryFailure {
    pub error: Error,
    pub receipt: Option<Box<QueryFailureReceipt>>,
}

impl QueryFailure {
    pub(crate) fn without_receipt(error: Error) -> Self {
        Self {
            error,
            receipt: None,
        }
    }

    pub(crate) fn with_receipt(error: Error, receipt: QueryFailureReceipt) -> Self {
        Self {
            error,
            receipt: Some(Box::new(receipt)),
        }
    }
}

impl From<Error> for QueryFailure {
    fn from(error: Error) -> Self {
        Self::without_receipt(error)
    }
}

impl fmt::Display for QueryFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for QueryFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

#[derive(Debug)]
pub(super) struct ExecutionFailure {
    pub error: Box<Error>,
    pub stage: QueryFailureStage,
    pub completed_pages: u64,
    pub failed_page_ordinal: Option<u64>,
    pub scanned_rows: Option<usize>,
    pub discarded_rows: Option<usize>,
    pub storage_typed_scan: Option<Box<StorageTypedScanTrace>>,
}

impl ExecutionFailure {
    pub(super) fn plain(error: Error) -> Self {
        Self {
            error: Box::new(error),
            stage: QueryFailureStage::Execution,
            completed_pages: 0,
            failed_page_ordinal: None,
            scanned_rows: None,
            discarded_rows: None,
            storage_typed_scan: None,
        }
    }
}
