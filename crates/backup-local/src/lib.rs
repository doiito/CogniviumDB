//! Physical backup publication. Callers must pin all sources and exclusively own
//! the destination namespace; this is not a sandbox against hostile local writers.
#![forbid(unsafe_code)]

mod faults;
mod model;
mod paths;
mod publisher;
mod verifier;
#[cfg(any(test, feature = "fault-injection"))]
pub use faults::{FaultAction, FaultController, FaultPoint};
pub use model::{BackupFile, BackupLimits, BackupManifest, BackupPlan, BackupSource};
pub use publisher::publish;
#[cfg(any(test, feature = "fault-injection"))]
pub use publisher::publish_with_faults;
pub use verifier::{BackupVerification, verify};

pub const MANIFEST: &str = "BACKUP-MANIFEST.json";
const TEMPORARY: &str = "BACKUP-MANIFEST.json.tmp";
use cognivium_common::StableError;
fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("BACKUP_CORRUPT", message)
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("BACKUP_LIMIT", message)
}
fn io_error(error: std::io::Error) -> StableError {
    StableError::new("BACKUP_IO_ERROR", error.to_string())
}

#[cfg(test)]
mod tests;
