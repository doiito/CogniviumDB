//! Borrow the embedding application's existing ORT session and scheduling policy.
//! No additional native runtime, model download or database-owned model copy.
use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_learned_sparse_model::bge_m3::{BGE_M3_DIMENSIONS, BgeM3, BgeM3SparseRow};
use ort::session::{OutputSelector, SessionOutputs};
use tokenizers::{Tokenizer, TruncationParams};

pub struct BgeM3Tokenizer {
    model: BgeM3,
    tokenizer: Tokenizer,
}

pub struct BgeM3Batch<'a> {
    model: &'a BgeM3,
    texts: &'a [&'a str],
    ids: Vec<i64>,
    mask: Vec<i64>,
    stride: usize,
}

pub struct BgeM3Row {
    pub dense: Vec<f32>,
    pub sparse: BgeM3SparseRow,
}

fn invalid(message: &str) -> StableError {
    StableError::new("BGE_M3_CONTRACT", message)
}

impl BgeM3Tokenizer {
    /// The caller must authenticate the three assets against the model's SHA-256 pins.
    pub fn from_verified_bytes(model: BgeM3, bytes: &[u8]) -> Result<Self> {
        let mut tokenizer =
            Tokenizer::from_bytes(bytes).map_err(|_| invalid("invalid BGE-M3 tokenizer"))?;
        if tokenizer.get_vocab_size(true) != model.identity().vocabulary_size as usize
            || ["<s>", "<pad>", "</s>", "<unk>"]
                .iter()
                .enumerate()
                .any(|(i, t)| tokenizer.token_to_id(t) != Some(i as u32))
        {
            return Err(invalid("unexpected BGE-M3 tokenizer vocabulary"));
        }
        tokenizer.with_padding(None);
        tokenizer
            .with_truncation(Some(TruncationParams {
                max_length: model.maximum_tokens() as usize,
                ..Default::default()
            }))
            .map_err(|_| invalid("invalid tokenizer length"))?;
        Ok(Self { model, tokenizer })
    }

    /// One encoding feeds both heads. As with other user-owned ORT sessions,
    /// the caller manages native memory, scheduling and in-flight cancellation.
    pub fn prepare<'a>(
        &'a self,
        texts: &'a [&'a str],
        budget: &mut ResourceBudget,
    ) -> Result<BgeM3Batch<'a>> {
        if texts.is_empty()
            || texts.len() > 32
            || texts
                .iter()
                .try_fold(0usize, |n, t| n.checked_add(t.len()))
                .is_none_or(|n| n > 256 * 1024)
        {
            return Err(invalid("BGE-M3 batch exceeds text bounds"));
        }
        budget.consume_candidates(texts.len())?;
        let mut rows = Vec::with_capacity(texts.len());
        let mut stride = 0;
        for &text in texts {
            budget.check_deadline()?;
            let mut row = self
                .tokenizer
                .encode(text, true)
                .map_err(|_| invalid("BGE-M3 tokenization failed"))?;
            // Keep just the right-truncated first window.
            drop(row.take_overflowing());
            if row.len() < 2 || row.len() > self.model.maximum_tokens() as usize {
                return Err(invalid("BGE-M3 tokenization exceeded its contract"));
            }
            stride = stride.max(row.len());
            rows.push(row);
        }
        let slots = stride * texts.len();
        budget.consume_candidates(slots)?;
        let mut ids = vec![0; slots];
        let mut mask = vec![0; slots];
        for (i, row) in rows.iter().enumerate() {
            for (j, id) in row.get_ids().iter().enumerate() {
                ids[i * stride + j] = i64::from(*id);
                mask[i * stride + j] = 1;
            }
        }
        Ok(BgeM3Batch {
            model: &self.model,
            texts,
            ids,
            mask,
            stride,
        })
    }
}

impl BgeM3Batch<'_> {
    pub fn shape(&self) -> [usize; 2] {
        [self.texts.len(), self.stride]
    }
    pub fn input_ids(&self) -> &[i64] {
        &self.ids
    }
    pub fn attention_mask(&self) -> &[i64] {
        &self.mask
    }

    /// Select precisely the two heads consumed below. No ColBERT result.
    pub fn outputs() -> OutputSelector {
        OutputSelector::no_default()
            .with("dense_vecs")
            .with("sparse_vecs")
    }
    pub fn decode(
        &self,
        outputs: &SessionOutputs<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<BgeM3Row>> {
        budget.check_deadline()?;
        let (ds, dense) = outputs
            .get("dense_vecs")
            .ok_or_else(|| invalid("missing dense_vecs"))?
            .try_extract_tensor::<f32>()
            .map_err(|_| invalid("invalid dense_vecs type"))?;
        let (ss, sparse) = outputs
            .get("sparse_vecs")
            .ok_or_else(|| invalid("missing sparse_vecs"))?
            .try_extract_tensor::<f32>()
            .map_err(|_| invalid("invalid sparse_vecs type"))?;
        let n = self.texts.len();
        if ds.as_ref() != [n as i64, BGE_M3_DIMENSIONS as i64]
            || ss.as_ref() != [n as i64, self.stride as i64, 1]
            || dense.len() != n * BGE_M3_DIMENSIONS
            || sparse.len() != self.ids.len()
        {
            return Err(invalid("BGE-M3 output shape mismatch"));
        }
        budget.consume_candidates(dense.len())?;
        budget.ensure_candidates(sparse.len())?;
        let mut result = Vec::with_capacity(n);
        for (i, row) in dense.as_chunks::<BGE_M3_DIMENSIONS>().0.iter().enumerate() {
            let range = i * self.stride..(i + 1) * self.stride;
            let sparse = self.model.encode_row(
                self.texts[i],
                &self.ids[range.clone()],
                &self.mask[range.clone()],
                &sparse[range],
                budget,
            )?;
            result.push(BgeM3Row {
                dense: row.to_vec(),
                sparse: sparse.bind_dense(row)?,
            });
        }
        budget.check_deadline()?;
        Ok(result)
    }
}

impl std::fmt::Debug for BgeM3Tokenizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BgeM3Tokenizer").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for BgeM3Batch<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BgeM3Batch").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for BgeM3Row {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BgeM3Row").finish_non_exhaustive()
    }
}
