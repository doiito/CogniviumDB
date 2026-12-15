//! Real source identity and compensating ownership before the Catalog WAL.
use cognivium_common::Result;
use cognivium_index_api::{ArtifactQuarantinePreparation, ArtifactQuarantineReceipt};

use super::{EncryptedArtifactPublicationReceipt, EncryptedLocalArtifactStore};

/// An authenticated immutable generation that is still before the Catalog
/// WAL publication boundary. Dropping it compensates by quarantining the
/// generation; `begin_catalog_commit` is the explicit irreversible handoff.
pub struct PreparedEncryptedArtifactPublication<'a> {
    source: &'a EncryptedLocalArtifactStore,
    receipt: Option<EncryptedArtifactPublicationReceipt>,
    cleanup: Option<Box<dyn ArtifactQuarantinePreparation + 'a>>,
}

impl std::fmt::Debug for PreparedEncryptedArtifactPublication<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedArtifactPublication")
            .field("armed", &self.cleanup.is_some())
            .finish_non_exhaustive()
    }
}

impl<'a> PreparedEncryptedArtifactPublication<'a> {
    pub(super) fn new(
        source: &'a EncryptedLocalArtifactStore,
        receipt: EncryptedArtifactPublicationReceipt,
        cleanup: Box<dyn ArtifactQuarantinePreparation + 'a>,
    ) -> Self {
        Self {
            source,
            receipt: Some(receipt),
            cleanup: Some(cleanup),
        }
    }

    /// Require the actual publisher instance without opening or reading paths.
    /// Reopening the same path and root identities does not grant ownership.
    pub fn require_original_store(&self, store: &EncryptedLocalArtifactStore) -> Result<()> {
        if !std::ptr::eq(self.source, store) {
            return Err(crate::error(
                "ARTIFACT_PUBLICATION_SOURCE",
                "publication belongs to a different encrypted artifact store",
            ));
        }
        Ok(())
    }

    pub fn receipt(&self) -> &EncryptedArtifactPublicationReceipt {
        self.receipt.as_ref().expect("prepared publication receipt")
    }

    /// Call only after every fallible pre-WAL admission has succeeded and
    /// immediately before invoking the WAL append. From this boundary onward
    /// recovery, rather than an ambiguous append result, decides ownership.
    pub fn begin_catalog_commit(mut self) {
        self.cleanup.take();
        self.receipt.take();
    }

    /// Deterministic rejection before WAL begins. A failed quarantine is
    /// returned to the caller and must not be reported as a clean rollback.
    pub fn quarantine(mut self, reason: &str) -> Result<ArtifactQuarantineReceipt> {
        self.receipt.take();
        self.cleanup
            .take()
            .expect("prepared publication cleanup")
            .quarantine(reason)
    }
}

impl Drop for PreparedEncryptedArtifactPublication<'_> {
    fn drop(&mut self) {
        self.receipt.take();
        if let Some(cleanup) = self.cleanup.take() {
            let _ = cleanup.quarantine("encrypted publication abandoned before catalog WAL");
        }
    }
}
