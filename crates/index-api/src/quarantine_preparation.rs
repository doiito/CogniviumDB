//! Operation-owned cleanup admission, distinct from an acquired reclamation lock.
use cognivium_common::Result;

use crate::{ArtifactKey, ArtifactQuarantineReceipt};

/// Prepaid cleanup for one exact key, retained before publication can consume
/// the parent pool. Preparation does not acquire a lock or certify integrity.
pub trait ArtifactQuarantinePreparation: std::fmt::Debug + Send {
    fn key(&self) -> &ArtifactKey;
    fn reserved_memory_bytes(&self) -> usize;

    /// Consumes the preparation; conflicting readers still prevent movement.
    fn quarantine(self: Box<Self>, reason: &str) -> Result<ArtifactQuarantineReceipt>;
}
