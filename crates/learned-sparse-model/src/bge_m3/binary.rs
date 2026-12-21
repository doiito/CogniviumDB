//! Independent, bounded, one-row storage. Transport and file I/O are charged by
//! the owner. The caller must authorize the parent document before exposing data.
use super::*;
use half::f16;

const MAGIC: &[u8; 8] = b"CGVBGM02";
const HEADER: usize = 88;
const FOOTER: usize = 32;

/// Precision is part of the wire contract and must be specified on both sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BgeM3Precision {
    /// Preserve the original IEEE 754 bits.
    F32 = 0,
    /// Explicit lossy conversion. Reject overflow, an all-zero dense output,
    /// and the disappearance of any active sparse term.
    F16 = 1,
}

impl BgeM3Precision {
    const fn width(self) -> usize {
        match self {
            Self::F32 => 4,
            Self::F16 => 2,
        }
    }
    fn put(self, out: &mut Vec<u8>, value: f32) -> Result<f32> {
        match self {
            Self::F32 => {
                out.extend(value.to_le_bytes());
                Ok(value)
            }
            Self::F16 => {
                let half = f16::from_f32(value);
                if !half.is_finite() {
                    return Err(invalid("BGE-M3 f16 overflow"));
                }
                out.extend(half.to_le_bytes());
                Ok(half.to_f32())
            }
        }
    }
    fn get(self, bytes: &mut &[u8]) -> Result<f32> {
        match self {
            Self::F32 => Ok(f32::from_le_bytes(take(bytes)?)),
            Self::F16 => Ok(f16::from_le_bytes(take(bytes)?).to_f32()),
        }
    }
    fn size(self, count: usize, delta: usize) -> usize {
        HEADER + FOOTER + BGE_M3_DIMENSIONS * self.width() + count * (delta + self.width())
    }
}

fn malformed() -> StableError {
    invalid("invalid BGE-M3 binary row")
}
fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (prefix, tail) = bytes.split_first_chunk::<N>().ok_or_else(malformed)?;
    *bytes = tail;
    Ok(*prefix)
}

fn delta(bytes: &mut &[u8]) -> Result<u32> {
    // The vocabulary fits in 18 bits. A zero final digit would encode
    // a duplicate ID or a non-minimal delta.
    let mut n = 0;
    for shift in [0, 7, 14] {
        let [b] = take(bytes)?;
        n |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return if b == 0 { Err(malformed()) } else { Ok(n) };
        }
    }
    Err(malformed())
}

impl BgeM3 {
    /// Maximum block size accepted by this pipeline, including checksum.
    pub fn maximum_pair_bytes(&self, precision: BgeM3Precision) -> usize {
        precision.size((self.maximum_tokens() - 2) as usize, 3)
    }

    /// Require both heads to have been bound before any reordering.
    pub fn encode_pair(
        &self,
        text: &str,
        dense: &[f32],
        sparse: &BgeM3SparseRow,
        precision: BgeM3Precision,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<u8>> {
        budget.check_deadline()?;
        let row = sparse.as_embedding();
        let count = row.entries.len();
        if dense.len() != BGE_M3_DIMENSIONS
            || count > (self.maximum_tokens() - 2) as usize
            || row.usage.input_bytes != text.len() as u64
        {
            return Err(malformed());
        }
        budget.consume_candidates(BGE_M3_DIMENSIONS + count)?;
        self.validate(row, self.maximum_tokens())?;
        if sparse.source_blake3() != blake3::hash(text.as_bytes()).as_bytes()
            || sparse.dense_blake3() != Some(&dense_digest(dense)?)
        {
            return Err(invalid("BGE-M3 binary input binding mismatch"));
        }
        let pipeline = blake3::Hash::from_hex(&self.identity().pipeline_digest.value)
            .map_err(|_| malformed())?;
        let mut out = Vec::with_capacity(precision.size(count, 3));
        out.extend(MAGIC);
        out.extend([precision as u8, 0, 0, 0]);
        out.extend((text.len() as u32).to_le_bytes());
        out.extend(row.usage.token_count.to_le_bytes());
        out.extend((count as u32).to_le_bytes());
        out.extend(pipeline.as_bytes());
        out.extend(sparse.source_blake3());
        let mut nonzero = false;
        for &v in dense {
            nonzero |= precision.put(&mut out, v)? != 0.;
        }
        if !nonzero {
            return Err(invalid("BGE-M3 dense underflow"));
        }
        let mut previous = 0;
        for entry in &row.entries {
            let mut d = entry.term_id - previous;
            previous = entry.term_id;
            while d >= 128 {
                out.push((d as u8 & 0x7f) | 0x80);
                d >>= 7;
            }
            out.push(d as u8);
            if precision.put(&mut out, entry.weight)? <= 0. {
                return Err(invalid("BGE-M3 weight underflow"));
            }
        }
        let digest = blake3::hash(&out);
        out.extend(digest.as_bytes());
        budget.check_deadline()?;
        Ok(out)
    }

    /// Enforce the requested precision even when the row has a valid checksum.
    pub fn decode_pair(
        &self,
        text: &str,
        bytes: &[u8],
        precision: BgeM3Precision,
        budget: &mut ResourceBudget,
    ) -> Result<(Vec<f32>, BgeM3SparseRow)> {
        budget.check_deadline()?;
        if bytes.len() < precision.size(0, 1) || bytes.len() > self.maximum_pair_bytes(precision) {
            return Err(malformed());
        }
        let (body, checksum) = bytes.split_at(bytes.len() - FOOTER);
        let mut input = body;
        if &take::<8>(&mut input)? != MAGIC || take::<4>(&mut input)? != [precision as u8, 0, 0, 0]
        {
            return Err(malformed());
        }
        let length = u32::from_le_bytes(take(&mut input)?);
        let tokens = u32::from_le_bytes(take(&mut input)?);
        let count = u32::from_le_bytes(take(&mut input)?) as usize;
        if length as usize != text.len()
            || !(2..=self.maximum_tokens()).contains(&tokens)
            || count > (tokens - 2) as usize
            || !(precision.size(count, 1)..=precision.size(count, 3)).contains(&bytes.len())
        {
            return Err(malformed());
        }
        budget.consume_candidates(BGE_M3_DIMENSIONS + count)?;
        let pipeline = take::<32>(&mut input)?;
        let source = take::<32>(&mut input)?;
        if blake3::hash(body).as_bytes() != checksum
            || blake3::Hash::from_bytes(pipeline).to_hex().as_str()
                != self.identity().pipeline_digest.value
            || &source != blake3::hash(text.as_bytes()).as_bytes()
        {
            return Err(malformed());
        }
        let mut dense = Vec::with_capacity(BGE_M3_DIMENSIONS);
        for _ in 0..BGE_M3_DIMENSIONS {
            dense.push(precision.get(&mut input)?);
        }
        let mut entries = Vec::with_capacity(count);
        let mut term_id = 0u32;
        for _ in 0..count {
            term_id = term_id
                .checked_add(delta(&mut input)?)
                .filter(|&n| n < VOCAB)
                .ok_or_else(malformed)?;
            let weight = precision.get(&mut input)?;
            entries.push(SparseEntry { term_id, weight });
        }
        if !input.is_empty() {
            return Err(malformed());
        }
        let embedding = SparseEmbedding {
            identity: self.identity().clone(),
            entries,
            usage: SparseInferenceUsage {
                input_bytes: u64::from(length),
                token_count: tokens,
                output_non_zero: count as u32,
            },
        };
        let sparse = self
            .accept_precomputed(embedding, source)?
            .bind_dense(&dense)?;
        budget.check_deadline()?;
        Ok((dense, sparse))
    }
}

#[cfg(test)]
mod tests;
