use std::fmt;

use cognivium_common::Result;
use cognivium_index_api::memory::{MemoryEstimator, to_usize};
use cognivium_index_api::sparse::{SparseEmbedding, SparseEntry};

pub(crate) struct DocumentValue {
    pub text: String,
    pub embedding: SparseEmbedding,
}

impl fmt::Debug for DocumentValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DocumentValue([REDACTED])")
    }
}

pub(crate) fn heap_bytes(text: &str, embedding: &SparseEmbedding) -> Result<usize> {
    let mut estimate = MemoryEstimator::new();
    estimate.add_string_len(text.len())?;
    // Includes the identity's inline structure too: conservative, not RSS.
    estimate.add(embedding.identity.cloned_memory_bytes()?)?;
    estimate.add_vec_capacity(embedding.entries.len(), size_of::<SparseEntry>() as u64)?;
    to_usize(estimate.bytes())
}

pub(crate) fn clone_embedding(embedding: &SparseEmbedding) -> Result<SparseEmbedding> {
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(embedding.entries.len())
        .map_err(|_| super::error("document reuse output allocation failed"))?;
    entries.extend_from_slice(&embedding.entries);
    Ok(SparseEmbedding {
        identity: embedding.identity.clone(),
        entries,
        usage: embedding.usage,
    })
}

impl DocumentValue {
    /// Called only after common cache admission covers text and every clone.
    pub fn copy_from(text: &str, embedding: &SparseEmbedding) -> Result<Self> {
        let mut owned_text = String::new();
        owned_text
            .try_reserve_exact(text.len())
            .map_err(|_| super::error("document reuse text allocation failed"))?;
        owned_text.push_str(text);
        Ok(Self {
            text: owned_text,
            embedding: clone_embedding(embedding)?,
        })
    }
}

pub(crate) fn key(text: &str) -> [u8; 32] {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.sparse.document-reuse.v1\0document\0");
    digest.update(&(text.len() as u64).to_le_bytes());
    digest.update(text.as_bytes());
    *digest.finalize().as_bytes()
}
