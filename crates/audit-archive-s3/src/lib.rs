#![forbid(unsafe_code)]

//! Remote S3 Object Lock delivery for locally staged audit batches.

mod ledger;
mod s3;

pub use ledger::S3Ledger;
pub use s3::{DeliveryReport, S3Delivery, S3Policy, S3Receipt};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum DeliveryError {
    #[error("delivery ledger I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("delivery ledger JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("local archive failed: {0}")]
    Archive(#[from] cognivium_audit_archive::ArchiveError),
    #[error("S3 archive policy is invalid: {0}")]
    Invalid(&'static str),
    #[error("S3 archive operation failed: {0}")]
    Remote(&'static str),
}
