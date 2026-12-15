#![forbid(unsafe_code)]

//! Ciphertext-only local physical packages for the common replication codec.
//!
//! This crate owns encrypted package bytes, durable source authority and
//! lease-pinned tail backup views. Logical batch formation, receiver state and
//! installation remain in the common replication crates.

mod config;
mod control;
#[allow(
    dead_code,
    reason = "remaining 4C2b.2c retention and full backup/restore codecs are consumed by later owner slices"
)]
mod control_model;
mod error;
mod fault;
mod framed_object;
mod io;
mod model;
mod source;
mod store;
#[cfg(test)]
mod test_root;

pub use config::EncryptedReplicationConfig;
pub use control::{
    EncryptedReclamationReceipt, EncryptedReplicationExportRequest,
    EncryptedReplicationKeyDependencyCapture, EncryptedReplicationKeyDependencySnapshot,
    EncryptedRetentionStateHandle, EncryptedSourceBackupFile, EncryptedSourceBackupInput,
    EncryptedSourceBackupReceipt, EncryptedSourceBackupResources, EncryptedSourceBackupSnapshot,
    EncryptedSourceBackupView, EncryptedSourceCatalogSnapshot, EncryptedSourceControl,
    EncryptedSourceControlSnapshot, EncryptedSourceExportReceipt, EncryptedSourceExportSession,
    EncryptedSourceRestoreReceipt, EncryptedSourceStateHandle, minimum_source_control_memory_bytes,
    minimum_source_retained_backup_memory_bytes,
    minimum_source_retained_backup_memory_bytes_for_entries,
    minimum_source_retention_control_memory_bytes, minimum_source_tail_backup_memory_bytes,
    minimum_source_tail_restore_memory_bytes, restore_source_tail_backup_with_resources,
    verify_restored_source_tail_backup_with_resources, verify_source_tail_backup_with_resources,
};
pub use control_model::BackupAvailabilityMode as EncryptedSourceBackupMode;
pub use framed_object::{
    FRAMED_OBJECT_MEMORY_HARD_BYTES, FramedObjectBinding, maximum_physical_bytes,
};
pub use model::EncryptedPackageReference;
pub use source::EncryptedPackageSource;
pub use store::{
    EncryptedPackageExportSession, EncryptedPackagePublication, EncryptedPackageStore,
    minimum_package_store_open_memory_bytes,
};
