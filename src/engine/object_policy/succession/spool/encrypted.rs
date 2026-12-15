//! Typed encrypted host surface over the one authenticated chunk state machine.
use super::*;

pub struct EncryptedPreparedObjectSecurityHistory {
    inner: PreparedObjectSecurityHistory,
}
impl std::fmt::Debug for EncryptedPreparedObjectSecurityHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedPreparedObjectSecurityHistory")
            .field("history", &self.inner)
            .finish_non_exhaustive()
    }
}
impl EncryptedPreparedObjectSecurityHistory {
    #[cfg(test)]
    pub(in crate::engine) fn release_cursor_for_test(&mut self) {
        // As in the original plaintext cross-recipe test: release only the
        // exclusive scratch permit while preserving the actual issued chunk.
        drop(self.inner.cursor.take());
    }
    pub(in crate::engine) fn new(inner: PreparedObjectSecurityHistory) -> Self {
        Self { inner }
    }
    pub(in crate::engine) fn into_inner(self) -> PreparedObjectSecurityHistory {
        self.inner
    }
    pub fn stats(&self) -> &ObjectSecurityHistoryStats {
        self.inner.stats()
    }
    pub fn remaining_candidates(&self) -> usize {
        self.inner.remaining_candidates()
    }
    pub fn remaining_io_bytes(&self) -> u64 {
        self.inner.remaining_io_bytes()
    }
    pub fn is_complete(&self) -> bool {
        self.inner.is_complete()
    }
    pub fn next_chunk(
        &mut self,
        db: &EncryptedDatabase,
    ) -> Result<Option<EncryptedObjectSecurityHistoryChunk>> {
        self.inner
            .next_chunk_for_host(db)
            .map(|chunk| chunk.map(|inner| EncryptedObjectSecurityHistoryChunk { inner }))
    }
    pub fn publish_chunk(
        &mut self,
        db: &EncryptedDatabase,
        source: &Arc<cognivium_policy_floor::directory::DirectorySecurityAnchors>,
        chunk: EncryptedObjectSecurityHistoryChunk,
    ) -> Result<cognivium_policy_floor::directory::AnchorPublication> {
        self.inner.publish_for_host(db, source, chunk.inner)
    }
    pub fn acknowledge_published(
        &mut self,
        db: &EncryptedDatabase,
        chunk: EncryptedObjectSecurityHistoryChunk,
    ) -> Result<()> {
        self.inner.acknowledge_for_host(db, chunk.inner)
    }
}

pub struct EncryptedObjectSecurityHistoryChunk {
    inner: ObjectSecurityHistoryChunk,
}
impl std::fmt::Debug for EncryptedObjectSecurityHistoryChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedObjectSecurityHistoryChunk")
            .field("chunk", &self.inner)
            .finish_non_exhaustive()
    }
}
impl EncryptedObjectSecurityHistoryChunk {
    pub fn proof<'a>(&'a self, db: &EncryptedDatabase) -> Result<&'a VerifiedSecuritySuccession> {
        self.inner.proof_for_host(db)
    }
    pub fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    pub fn policy_digest(&self) -> [u8; 32] {
        self.inner.policy_digest()
    }
    pub fn is_last(&self) -> bool {
        self.inner.is_last()
    }
}
