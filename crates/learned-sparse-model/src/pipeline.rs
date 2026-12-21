//! Architecture-independent identity of the complete inference contract.

use super::{
    Digest, ModelBundleLimits, ModelFileRole, Result, SparseModelBundleManifest,
    SparseOutputTransform,
};

const DOMAIN: &[u8] = b"CogniviumDB.SparsePipeline.v1\0";

impl SparseModelBundleManifest {
    /// Explicitly binds a newly constructed manifest. Does not verify member
    /// contents or touch disk; readers must never call this to repair an input.
    pub fn with_pipeline_digest(mut self, limits: ModelBundleLimits) -> Result<Self> {
        // The excluded field has no authority during explicit construction.
        self.identity.pipeline_digest = Digest::blake3(&[]);
        self.identity.pipeline_digest = self.computed_pipeline_digest(limits)?;
        Ok(self)
    }

    /// Computes from validated bounded metadata, excluding the digest itself.
    /// File contents are independently checked by `open_verified_bundle`.
    pub fn computed_pipeline_digest(&self, limits: ModelBundleLimits) -> Result<Digest> {
        self.validate_shape(limits)?;
        Ok(digest_validated(self))
    }
}

// Called only after validate_shape. Stable tags are wire choices, never Rust
// discriminants. Digests are fixed 64-byte lowercase BLAKE3 hexadecimal text.
pub(super) fn digest_validated(manifest: &SparseModelBundleManifest) -> Digest {
    let mut hash = blake3::Hasher::new();
    hash.update(DOMAIN);
    let identity = &manifest.identity;
    string(&mut hash, identity.provider_id.as_str());
    hash.update(&identity.format.major.to_le_bytes());
    hash.update(&identity.format.minor.to_le_bytes());
    string(&mut hash, &identity.revision);
    for digest in [
        &identity.model_digest,
        &identity.tokenizer_digest,
        &identity.vocabulary_digest,
    ] {
        hash.update(digest.value.as_bytes());
    }
    hash.update(&identity.vocabulary_size.to_le_bytes());
    hash.update(&[match identity.output_transform {
        SparseOutputTransform::SpladeMaxLog1pRelu => 1,
        SparseOutputTransform::BgeM3TokenMax => 2,
    }]);
    let limits = manifest.inference_limits;
    hash.update(&limits.maximum_input_bytes.to_le_bytes());
    hash.update(&limits.maximum_tokens.to_le_bytes());
    hash.update(&limits.maximum_batch_size.to_le_bytes());
    hash.update(&limits.maximum_non_zero.to_le_bytes());
    let onnx = &manifest.onnx;
    string(&mut hash, &onnx.input_ids);
    string(&mut hash, &onnx.attention_mask);
    match &onnx.token_type_ids {
        Some(name) => {
            hash.update(&[1]);
            string(&mut hash, name);
        }
        None => {
            hash.update(&[0]);
        }
    }
    string(&mut hash, &onnx.output);
    hash.update(&[onnx.output_rank]);
    hash.update(&onnx.minimum_opset.to_le_bytes());
    hash.update(&onnx.maximum_opset.to_le_bytes());
    let mut files = [None; 6];
    for file in &manifest.files {
        files[usize::from(role_tag(file.role) - 1)] = Some(file);
    }
    hash.update(&(manifest.files.len() as u16).to_le_bytes());
    for file in files.into_iter().flatten() {
        hash.update(&[role_tag(file.role)]);
        hash.update(&file.bytes.to_le_bytes());
        hash.update(file.digest.value.as_bytes());
    }
    Digest::from_blake3_bytes(*hash.finalize().as_bytes())
}

fn string(hash: &mut blake3::Hasher, value: &str) {
    // All strings are shape-validated to <=4,096 bytes before entering here.
    hash.update(&(value.len() as u32).to_le_bytes());
    hash.update(value.as_bytes());
}

fn role_tag(role: ModelFileRole) -> u8 {
    match role {
        ModelFileRole::Model => 1,
        ModelFileRole::Tokenizer => 2,
        ModelFileRole::Vocabulary => 3,
        ModelFileRole::ModelConfig => 4,
        ModelFileRole::TokenizerConfig => 5,
        ModelFileRole::SpecialTokens => 6,
    }
}

#[cfg(test)]
mod tests;
