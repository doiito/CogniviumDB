//! Physical backup publication. Callers must pin all sources and exclusively own
//! the destination namespace; this is not a sandbox against hostile local writers.
#![forbid(unsafe_code)]

mod capacity;
mod faults;
#[cfg(test)]
mod metadata_tests;
mod model;
mod paths;
mod pinned_inputs;
mod publisher;
mod restore;
mod seed;
pub use restore::StagedRestore;
mod source_io;
mod source_owners;
mod verifier;
pub use capacity::BackupCapacityPlan;
#[cfg(any(test, feature = "fault-injection"))]
pub use faults::{FaultAction, FaultController, FaultPoint};
pub use model::{
    BackupFile, BackupIo, BackupLimits, BackupManifest, BackupPlan, BackupSource,
    EncryptedReplicationBackup, EncryptedReplicationBackupMode,
};
pub use pinned_inputs::{BackupReadSource, BackupSourceExtent};
pub use publisher::{publish, publish_with_io};
#[cfg(any(test, feature = "fault-injection"))]
pub use publisher::{publish_with_faults, publish_with_faults_and_io};
#[cfg(any(test, feature = "fault-injection"))]
pub use seed::seed_verified_snapshot_with_faults;
pub use seed::{seed_verified_snapshot, seed_verified_snapshot_with_io};
pub use verifier::{
    BackupVerification, verify, verify_files_without_manifest_with_governor, verify_with_governor,
    verify_with_manifest_and_governor,
};

pub const MANIFEST: &str = "BACKUP-MANIFEST.json";
pub const BACKUP_FORMAT_V1: u16 = 1;
pub const BACKUP_FORMAT_V2: u16 = 2;
pub const DEFAULT_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;
const TEMPORARY: &str = "BACKUP-MANIFEST.json.tmp";
use cognivium_common::StableError;

pub fn validate_backup_capacity_emergency_reserve_bytes(
    bytes: u64,
) -> cognivium_common::Result<()> {
    if bytes == 0 {
        return Err(StableError::new(
            "BACKUP_CAPACITY_CONFIG",
            "backup capacity emergency reserve must be nonzero",
        ));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("BACKUP_CORRUPT", message)
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("BACKUP_LIMIT", message)
}
fn io_error(error: std::io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    StableError::new("BACKUP_IO_ERROR", error.to_string())
}

fn governed_io_error(error: StableError) -> StableError {
    if error.code == "IO_ERROR" {
        StableError::new("BACKUP_IO_ERROR", error.message)
    } else {
        error
    }
}

fn default_governor() -> cognivium_common::Result<cognivium_resource_governor::DeviceIoGovernor> {
    cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
}

#[cfg(test)]
mod pinned_input_tests;
#[cfg(test)]
mod tests;
