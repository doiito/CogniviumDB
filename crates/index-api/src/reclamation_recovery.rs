//! Bounded physical compensation for already-durable Catalog reclamation debt.
use cognivium_common::{Digest, Result};

use crate::{ArtifactKey, ArtifactQuarantineReceipt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactReclamationOutcome {
    /// Source was absent after a successful, protected two-parent durability
    /// barrier. Not a new quarantine receipt or proof of payload health/purge.
    AbsentAfterBarrier,
    Quarantined(ArtifactQuarantineReceipt),
}

/// Holds real namespace protection and borrows the caller's cumulative budget
/// for its entire lifetime. It cannot be cloned/deserialized or refilled per key.
/// Caller supplies only identities already marked Reclaimed by durable authority.
pub trait ArtifactReclamationRecovery: std::fmt::Debug + Send {
    fn reserved_memory_bytes(&self) -> usize;

    fn reconcile(
        &mut self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
        reason: &str,
    ) -> Result<ArtifactReclamationOutcome>;
}
