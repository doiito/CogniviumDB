//! Adapter for the BGE-M3 two-input export with a tokenizer-embedded vocabulary.
//! Verification of the three files belongs to the encoder owning the ORT session.
use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::{
    FormatVersion,
    sparse::{
        SparseEmbedding, SparseEmbeddingLimits, SparseEntry, SparseInferenceUsage,
        SparseModelIdentity, SparseOutputTransform,
    },
};
use cognivium_types::ProviderId;

mod binary;
pub use binary::BgeM3Precision;

pub const BGE_M3_DIMENSIONS: usize = 1024;
const VOCAB: u32 = 250_002;
const MAX_TOKENS: u32 = 8192;
const PROVIDER: &str = "external.bge-m3";
const DOMAIN: &str = "CogniviumDB.BGE-M3.v1;tokens=cls+right-truncated+eos;pad=right;exclude=0,1,2,3;mask=prefix;pool=max;output=sparse_vecs";

#[derive(Debug, Clone)]
pub struct BgeM3 {
    identity: SparseModelIdentity,
    maximum_tokens: u32,
}

/// An immutable encoding and its originating UTF-8 byte digest. Keep the two
/// together until the write boundary, even for rows of equal byte length.
#[derive(Clone)]
pub struct BgeM3SparseRow {
    embedding: SparseEmbedding,
    source_blake3: [u8; 32],
    dense_blake3: Option<[u8; 32]>,
}

impl BgeM3SparseRow {
    /// Call at the trusted encoder boundary, before rows can be reordered.
    /// A recorded association cannot be replaced, even when the text is equal.
    pub fn bind_dense(mut self, dense: &[f32]) -> Result<Self> {
        let digest = dense_digest(dense)?;
        if self.dense_blake3.is_some_and(|value| value != digest) {
            return Err(invalid("BGE-M3 dense binding mismatch"));
        }
        self.dense_blake3 = Some(digest);
        Ok(self)
    }

    pub fn dense_blake3(&self) -> Option<&[u8; 32]> {
        self.dense_blake3.as_ref()
    }

    pub fn source_blake3(&self) -> &[u8; 32] {
        &self.source_blake3
    }

    pub fn as_embedding(&self) -> &SparseEmbedding {
        &self.embedding
    }

    /// Queries and index-level consumers use a model-bound sparse vector.
    pub fn into_embedding(self) -> SparseEmbedding {
        self.embedding
    }
}

/// Digest the exact vector, including the sign bit on zero. Use portable
/// little-endian bytes independent of the local processor's endianness.
pub fn dense_digest(dense: &[f32]) -> Result<[u8; 32]> {
    if dense.len() != BGE_M3_DIMENSIONS || dense.iter().all(|&v| v == 0.0) {
        return Err(invalid("invalid BGE-M3 dense vector"));
    }
    let mut bytes = [0u8; BGE_M3_DIMENSIONS * 4];
    for (dst, v) in bytes.as_chunks_mut::<4>().0.iter_mut().zip(dense) {
        if !v.is_finite() {
            return Err(invalid("invalid BGE-M3 dense vector"));
        }
        dst.copy_from_slice(&v.to_le_bytes());
    }
    Ok(*blake3::hash(&bytes).as_bytes())
}

impl std::fmt::Debug for BgeM3SparseRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BgeM3SparseRow").finish_non_exhaustive()
    }
}

impl BgeM3 {
    /// SHA-256 pins must come from trusted deployment configuration. The model
    /// digest commits to both files, and the tokenizer includes the vocabulary.
    pub fn from_sha256(
        graph: &str,
        weights: &str,
        tokenizer: &str,
        maximum_tokens: u32,
    ) -> Result<Self> {
        for pin in [graph, weights, tokenizer] {
            if pin.len() != 64
                || !pin
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return Err(invalid("expected three canonical SHA-256 pins"));
            }
        }
        let model =
            Digest::blake3(format!("graph-sha256={graph};weights-sha256={weights}").as_bytes());
        let tokenizer_digest = Digest::blake3(format!("tokenizer-sha256={tokenizer}").as_bytes());
        let identity = SparseModelIdentity {
            provider_id: ProviderId::parse(PROVIDER)?,
            format: FormatVersion { major: 1, minor: 0 },
            revision: format!("bge-m3-v1-{maximum_tokens}"),
            pipeline_digest: pipeline(&model, &tokenizer_digest, maximum_tokens),
            model_digest: model,
            vocabulary_digest: tokenizer_digest.clone(),
            tokenizer_digest,
            vocabulary_size: VOCAB,
            output_transform: SparseOutputTransform::BgeM3TokenMax,
        };
        Self::from_identity(identity)
    }

    pub fn from_identity(identity: SparseModelIdentity) -> Result<Self> {
        identity.validate()?;
        let maximum_tokens = identity
            .revision
            .strip_prefix("bge-m3-v1-")
            .and_then(|v| v.parse::<u32>().ok())
            .ok_or_else(|| invalid("unknown BGE-M3 pipeline"))?;
        if !(2..=MAX_TOKENS).contains(&maximum_tokens)
            || identity.revision != format!("bge-m3-v1-{maximum_tokens}")
            || identity.format != (FormatVersion { major: 1, minor: 0 })
            || identity.provider_id.as_str() != PROVIDER
            || identity.output_transform != SparseOutputTransform::BgeM3TokenMax
            || identity.vocabulary_size != VOCAB
            || identity.vocabulary_digest != identity.tokenizer_digest
            || identity.pipeline_digest
                != pipeline(
                    &identity.model_digest,
                    &identity.tokenizer_digest,
                    maximum_tokens,
                )
        {
            return Err(invalid("inconsistent BGE-M3 identity"));
        }
        Ok(Self {
            identity,
            maximum_tokens,
        })
    }

    pub fn identity(&self) -> &SparseModelIdentity {
        &self.identity
    }
    pub fn maximum_tokens(&self) -> u32 {
        self.maximum_tokens
    }

    /// One padded row of input_ids, attention_mask and sparse_vecs[B,L,1].
    /// The caller charges the same budget for each row of a batch.
    pub fn encode_row(
        &self,
        text: &str,
        ids: &[i64],
        mask: &[i64],
        weights: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<BgeM3SparseRow> {
        budget.check_deadline()?;
        if ids.len() != mask.len()
            || ids.len() != weights.len()
            || ids.len() > self.maximum_tokens as usize
            || text.len() > u32::MAX as usize
        {
            return Err(invalid("invalid BGE-M3 row shape"));
        }
        budget.consume_candidates(ids.len())?;
        let count = mask.iter().take_while(|&&v| v == 1).count();
        if count < 2 || ids[0] != 0 || ids[count - 1] != 2 || mask[count..].iter().any(|&v| v != 0)
        {
            return Err(invalid("invalid BGE-M3 attention mask or delimiters"));
        }
        let mut entries = Vec::with_capacity(count - 2);
        for (i, (&id, &weight)) in ids.iter().zip(weights).enumerate() {
            if !(0..i64::from(VOCAB)).contains(&id) || !weight.is_finite() || weight < 0.0 {
                return Err(invalid("invalid BGE-M3 token or weight"));
            }
            if i < count && id > 3 && weight > 0.0 {
                entries.push(SparseEntry {
                    term_id: id as u32,
                    weight,
                });
            }
        }
        entries.sort_unstable_by(|a, b| {
            a.term_id
                .cmp(&b.term_id)
                .then_with(|| b.weight.total_cmp(&a.weight))
        });
        entries.dedup_by_key(|e| e.term_id);
        budget.check_deadline()?;
        let embedding = SparseEmbedding {
            identity: self.identity.clone(),
            usage: SparseInferenceUsage {
                input_bytes: text.len() as u64,
                token_count: count as u32,
                output_non_zero: entries.len() as u32,
            },
            entries,
        };
        let source_blake3 = *blake3::hash(text.as_bytes()).as_bytes();
        budget.check_deadline()?;
        Ok(BgeM3SparseRow {
            embedding,
            source_blake3,
            dense_blake3: None,
        })
    }

    /// Accept an already aggregated row from a trusted encoder. The digest
    /// must travel with the original model input, before any reordering.
    pub fn accept_precomputed(
        &self,
        embedding: SparseEmbedding,
        source_blake3: [u8; 32],
    ) -> Result<BgeM3SparseRow> {
        self.validate(&embedding, self.maximum_tokens)?;
        Ok(BgeM3SparseRow {
            embedding,
            source_blake3,
            dense_blake3: None,
        })
    }

    /// Validate externally aggregated rows too. A BGE-M3 term must occur at
    /// an active non-special position. No vocabulary-wide SPLADE expansion.
    pub fn validate(&self, row: &SparseEmbedding, maximum_non_zero: u32) -> Result<()> {
        row.validate(
            &self.identity,
            SparseEmbeddingLimits {
                maximum_input_bytes: u32::MAX,
                maximum_batch_size: 1,
                maximum_non_zero,
                maximum_tokens: self.maximum_tokens,
            },
        )?;
        if row.usage.token_count < 2
            || row.usage.output_non_zero > row.usage.token_count - 2
            || row.entries.first().is_some_and(|e| e.term_id < 4)
        {
            return Err(invalid(
                "invalid BGE-M3 active token count or special token",
            ));
        }
        Ok(())
    }
}

fn pipeline(model: &Digest, tokenizer: &Digest, maximum_tokens: u32) -> Digest {
    Digest::blake3(
        format!(
            "{DOMAIN};{};{};{maximum_tokens}",
            model.value, tokenizer.value
        )
        .as_bytes(),
    )
}

fn invalid(message: &str) -> StableError {
    StableError::new("BGE_M3_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Deadline;
    use std::time::Duration;
    fn model(maximum: u32) -> BgeM3 {
        BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), maximum).unwrap()
    }
    fn budget(n: usize) -> ResourceBudget {
        ResourceBudget::new(n, 0, Deadline::after(Duration::from_secs(1)))
    }
    #[test]
    fn token_max_follows_ids_mask_and_utf8() {
        let m = model(10);
        let mut b = budget(10);
        let row = m
            .encode_row(
                "中文",
                &[0, 8, 4, 8, 4, 1, 3, 7, 2, 6],
                &[1, 1, 1, 1, 1, 1, 1, 1, 1, 0],
                &[1., 2., 3., 1., 5., 1., 1., 0., 1., 9.],
                &mut b,
            )
            .unwrap();
        assert_eq!(
            row.source_blake3(),
            blake3::hash("中文".as_bytes()).as_bytes()
        );
        let row = row.as_embedding();
        assert_eq!(
            row.entries,
            [
                SparseEntry {
                    term_id: 4,
                    weight: 5.
                },
                SparseEntry {
                    term_id: 8,
                    weight: 2.
                }
            ]
        );
        assert_eq!(row.usage.input_bytes, 6);
        assert_eq!(row.usage.token_count, 9);
        assert_eq!(b.remaining_candidates(), 0);
        m.validate(row, 2).unwrap();
        assert!(m.validate(row, 1).is_err());
        assert!(model(11).validate(row, 2).is_err());
        assert!(
            m.encode_row("", &[0, 2], &[1, 1], &[1., 1.], &mut budget(2))
                .unwrap()
                .as_embedding()
                .entries
                .is_empty()
        );
    }
    #[test]
    fn precomputed_rows_keep_the_original_digest_and_reject_other_models() {
        let model_a = model(8);
        let row = model_a
            .encode_row(
                "档案Ａ",
                &[0, 55, 2],
                &[1; 3],
                &[0., 1., 0.],
                &mut budget(3),
            )
            .unwrap();
        let origin = *row.source_blake3();
        let embedding = row.into_embedding();
        assert!(
            model(7)
                .accept_precomputed(embedding.clone(), origin)
                .is_err()
        );
        let imported = model_a
            .accept_precomputed(embedding.clone(), origin)
            .unwrap();
        assert_eq!(imported.source_blake3(), &origin);
        assert_eq!(imported.as_embedding(), &embedding);
        assert_eq!(format!("{imported:?}"), "BgeM3SparseRow { .. }");
        assert_eq!(imported.into_embedding(), embedding);
    }
    #[test]
    fn bad_shape_mask_id_weight_identity_and_work_fail_closed() {
        let m = model(3);
        for (i, w) in [
            (-1, 0.),
            (250002, 1.),
            (4, f32::NAN),
            (4, f32::INFINITY),
            (4, -1.),
        ] {
            assert!(
                m.encode_row("法", &[0, i, 2], &[1; 3], &[0., w, 0.], &mut budget(3))
                    .is_err()
            );
        }
        for mask in [&[1, 0, 1][..], &[1, 1, 2], &[1, 1], &[]] {
            assert!(
                m.encode_row("法", &[0, 4, 2], mask, &[1.; 3], &mut budget(3))
                    .is_err()
            );
        }
        assert!(
            m.encode_row("法", &[0, 4, 2], &[1; 3], &[1.; 3], &mut budget(2))
                .is_err()
        );
        let mut id = m.identity().clone();
        id.model_digest = Digest::blake3(b"different weights");
        assert!(BgeM3::from_identity(id).is_err());
        assert!(BgeM3::from_sha256("wrong", "", "", 8192).is_err());
    }
}
