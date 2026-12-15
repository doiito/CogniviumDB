//! The original admitted publication owner survives its actual durable receipt.
use super::*;

/// A published encrypted head with its original writer exclusion still held.
/// Readers retain normal MVCC visibility. Drop releases the gate and old Delta;
/// it never rolls back the published head or certifies an Engine/WAL lifecycle.
///
/// The storage borrow keeps the original metadata sponsor alive. The existing
/// admitted Box and permit move here; no new allocation follows publication.
///
/// ```compile_fail
/// fn cloneable<T: Clone>() {}
/// cloneable::<cognivium_storage_local::EncryptedPublishedCommit<'static>>();
/// ```
/// ```compile_fail
/// fn serializable<T: serde::Serialize>() {}
/// serializable::<cognivium_storage_local::EncryptedPublishedCommit<'static>>();
/// ```
/// ```compile_fail
/// fn deserializable<T: serde::de::DeserializeOwned>() {}
/// deserializable::<cognivium_storage_local::EncryptedPublishedCommit<'static>>();
/// ```
/// ```compile_fail
/// fn prepared<T: cognivium_storage_api::PreparedWrite>() {}
/// prepared::<cognivium_storage_local::EncryptedPublishedCommit<'static>>();
/// ```
/// ```compile_fail
/// use cognivium_storage_api::{CommitReceipt, PreparedWrite};
/// use cognivium_storage_local::{EncryptedPublishedCommit, LocalStorage};
/// fn escape(storage: LocalStorage, write: Box<dyn PreparedWrite>, receipt: CommitReceipt)
///     -> EncryptedPublishedCommit<'static>
/// {
///     storage.publish_encrypted_commit_held(write, receipt).unwrap()
/// }
/// ```
#[must_use = "retain through the paid certification tail, then drop outside Engine"]
pub struct EncryptedPublishedCommit<'a> {
    // Candidate allocations drop before the permit in Prepared's field order.
    prepared: Box<Prepared>,
    storage: &'a LocalStorage,
}

impl std::fmt::Debug for EncryptedPublishedCommit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EncryptedPublishedCommit { ownership: opaque }")
    }
}

impl EncryptedPublishedCommit<'_> {
    #[cfg(test)]
    pub(crate) fn original_box_address_for_test(&self) -> usize {
        self.prepared.as_ref() as *const Prepared as usize
    }

    pub fn commit_seq(&self) -> CommitSeq {
        self.prepared.seq
    }

    /// Check the actual original instance and installed view without I/O,
    /// allocation admission, a new observer or a renewed deadline.
    pub fn require_current(&self, storage: &LocalStorage) -> Result<()> {
        if !std::ptr::eq(self.storage, storage)
            || !self.prepared.permit.belongs_to(&storage.prepared_gate)
        {
            return Err(stale());
        }
        storage.ensure_write_healthy()?;
        let state = storage.read_state()?;
        if state.head != self.prepared.seq
            || state.file_view.manifest.generation != self.prepared.manifest_generation
        {
            return Err(stale());
        }
        Ok(())
    }
}

impl LocalStorage {
    /// Publish the original admitted write while retaining its original gate
    /// through a caller's paid certification tail. The caller must retain its
    /// own lifecycle fence until that tail completes, release this holder, and
    /// only then start ordinary encrypted maintenance outside Engine.
    pub fn publish_encrypted_commit_held(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
    ) -> Result<EncryptedPublishedCommit<'_>> {
        self.require_encrypted_deferred()?;
        let prepared = self
            .publish_candidate_mode(write, receipt, CandidateMode::HeldDeferredMaintenance)?
            .expect("held publication returns the original admitted owner");
        Ok(EncryptedPublishedCommit {
            prepared,
            storage: self,
        })
    }

    pub(super) fn require_encrypted_deferred(&self) -> Result<()> {
        self.require_writable()?;
        if !self.encrypted {
            return Err(StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "deferred maintenance requires encrypted Storage",
            ));
        }
        Ok(())
    }
}

fn stale() -> StableError {
    StableError::new(
        "STORAGE_PUBLISHED_COMMIT_STALE",
        "published encrypted commit has a different owner, head or manifest",
    )
}
