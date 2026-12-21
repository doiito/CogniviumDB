//! Explicit paired ingestion. The v1 sparse envelope also binds model and text.
use super::*;
use cognivium_learned_sparse_fastembed::bge_m3::BgeM3Row;
use cognivium_learned_sparse_model::bge_m3::dense_digest;
use serde_json::Value;
use std::collections::BTreeMap;

/// Visible integrity metadata for detecting mismatched encoder outputs.
pub const BGE_M3_PAIR_ATTRIBUTE: &str = "cognivium.bge_m3.pair.v1";

fn digest(sparse: &str, dense: &[u8; 32]) -> blake3::Hash {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.bge_m3.pair.v1\0");
    hash.update(dense);
    hash.update(sparse.as_bytes());
    hash.finalize()
}

impl ObservationInput {
    /// Attach both outputs from the same encoder row before hashing the batch.
    /// The target must have no dense vector, sparse encoding or prior binding.
    pub fn attach_bge_m3_pair(&mut self, model: &BgeM3, encoded: BgeM3Row) -> Result<()> {
        if !self.embedding.is_empty() {
            return Err(invalid("existing dense vector on BGE-M3 pair attachment"));
        }
        let dense = dense_digest(&encoded.dense).map_err(runtime_error)?;
        if encoded.sparse.dense_blake3() != Some(&dense) {
            return Err(invalid("missing or inconsistent BGE-M3 dense binding"));
        }
        let sparse = self.sparse_attribute(model, &encoded.sparse)?;
        let seal = digest(&sparse, &dense).to_hex().to_string();
        self.embedding = encoded.dense;
        self.attributes
            .insert(BGE_M3_ATTRIBUTE.into(), Value::String(sparse));
        self.attributes
            .insert(BGE_M3_PAIR_ATTRIBUTE.into(), Value::String(seal));
        Ok(())
    }
}

pub(super) fn verify(
    attributes: &BTreeMap<String, Value>,
    dense: &[f32],
    sparse: &str,
) -> Result<()> {
    if let Some(seal) = attributes.get(BGE_M3_PAIR_ATTRIBUTE) {
        if sparse.is_empty() || seal.as_str().is_none_or(|s| s.len() != 64) {
            return Err(invalid("invalid BGE-M3 pair attachment"));
        }
        let binding = dense_digest(dense).map_err(runtime_error)?;
        if seal.as_str() != Some(digest(sparse, &binding).to_hex().as_str()) {
            return Err(invalid("BGE-M3 pair attachment mismatch"));
        }
    }
    Ok(())
}
