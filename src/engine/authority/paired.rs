//! A lossless representation of an explicitly paired projection. Both regions
//! remain inside the original physical row, sharing its MVCC and retention.
use super::format::{AuthorityObject, StoredObject};
use super::*;
use crate::engine::learned_sparse::precomputed::{self, BGE_M3_ATTRIBUTE, BGE_M3_PAIR_ATTRIBUTE};
use cognivium_index_api::sparse::SparseModelIdentity;
use cognivium_learned_sparse_model::bge_m3::{BGE_M3_DIMENSIONS, BgeM3, BgeM3Precision};
use cognivium_storage_api::MutationBatch;
use std::collections::BTreeMap;
pub(super) mod migration;

const MAGIC: &[u8; 8] = b"CGVBGP01";
const HEADER: usize = 56;
const TRAILER: usize = 32;
const MAX_IDENTITY: usize = 2048;
const MAX_RATIO: usize = 8;

pub(super) struct Fields<'a> {
    text: &'a str,
    dense: &'a mut Vec<f32>,
    attrs: &'a mut BTreeMap<String, serde_json::Value>,
}
pub(super) fn claim_fields(value: &mut Claim) -> Fields<'_> {
    Fields {
        text: &value.text,
        dense: &mut value.embedding,
        attrs: &mut value.attributes,
    }
}
pub(super) fn observation_fields(value: &mut Observation) -> Fields<'_> {
    let input = &mut value.input;
    Fields {
        text: &input.text,
        dense: &mut input.embedding,
        attrs: &mut input.attributes,
    }
}

fn corrupt() -> Error {
    corrupt_message("invalid binary BGE-M3 projection")
}

fn work(model: &BgeM3, deadline: Deadline) -> ResourceBudget {
    ResourceBudget::new(
        BGE_M3_DIMENSIONS + model.maximum_tokens() as usize,
        0,
        deadline,
    )
}

fn serialized<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| corrupt())
}

pub(super) fn decode<T: AuthorityObject>(bytes: &[u8]) -> Result<StoredObject<T>> {
    if !bytes.starts_with(MAGIC) {
        return serde_json::from_slice(bytes).map_err(json_corruption);
    }
    unpack(bytes, Deadline::unbounded())
}

struct Parts<'a> {
    logical_len: usize,
    digest: &'a [u8],
    identity: &'a [u8],
    metadata: &'a [u8],
    vectors: &'a [u8],
}

fn split(bytes: &[u8]) -> Result<Parts<'_>> {
    if bytes.len() < HEADER + TRAILER || !bytes.starts_with(MAGIC) {
        return Err(corrupt());
    }
    let (body, tail) = bytes.split_at(bytes.len() - TRAILER);
    let word = |i| u32::from_le_bytes(body[i..i + 4].try_into().expect("fixed header")) as usize;
    let logical_len = word(8);
    let identity = word(12);
    let metadata = word(16);
    let vectors = word(20);
    if identity > MAX_IDENTITY
        || logical_len < bytes.len()
        || logical_len > bytes.len().saturating_mul(MAX_RATIO)
        || HEADER
            .checked_add(identity)
            .and_then(|n| n.checked_add(metadata))
            .and_then(|n| n.checked_add(vectors))
            != Some(body.len())
        || blake3::hash(body).as_bytes() != tail
    {
        return Err(corrupt());
    }
    let (identity, rest) = body[HEADER..].split_at(identity);
    let (metadata, vectors) = rest.split_at(metadata);
    Ok(Parts {
        logical_len,
        digest: &bytes[24..HEADER],
        identity,
        metadata,
        vectors,
    })
}

fn unpack<T: AuthorityObject>(bytes: &[u8], deadline: Deadline) -> Result<StoredObject<T>> {
    let parts = split(bytes)?;
    let identity: SparseModelIdentity =
        serde_json::from_slice(parts.identity).map_err(|_| corrupt())?;
    if serialized(&identity)? != parts.identity {
        return Err(corrupt());
    }
    let model = BgeM3::from_identity(identity).map_err(|_| corrupt())?;
    let mut stored: StoredObject<T> =
        serde_json::from_slice(parts.metadata).map_err(|_| corrupt())?;
    if stored.version != 1 || serialized(&stored)? != parts.metadata {
        return Err(corrupt());
    }
    let fields = stored.object.pair_fields().ok_or_else(corrupt)?;
    if !fields.dense.is_empty() || fields.attrs.contains_key(BGE_M3_ATTRIBUTE) {
        return Err(corrupt());
    }
    let (dense, sparse) = model
        .decode_pair(
            fields.text,
            parts.vectors,
            BgeM3Precision::F32,
            &mut work(&model, deadline),
        )
        .map_err(decode_error)?;
    let data =
        precomputed::render_bound_row(&sparse, &dense, fields.attrs).map_err(|_| corrupt())?;
    fields
        .attrs
        .insert(BGE_M3_ATTRIBUTE.into(), serde_json::Value::String(data));
    *fields.dense = dense;
    let canonical = serialized(&stored)?;
    if canonical.len() != parts.logical_len || blake3::hash(&canonical).as_bytes() != parts.digest {
        return Err(corrupt());
    }
    deadline.check().map_err(storage_error)?;
    Ok(stored)
}

fn decode_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        storage_error(error)
    } else {
        corrupt()
    }
}

fn encode<T: AuthorityObject>(
    bytes: &[u8],
    model: &BgeM3,
    deadline: Deadline,
) -> Result<Option<Vec<u8>>> {
    let mut stored: StoredObject<T> = serde_json::from_slice(bytes).map_err(json_corruption)?;
    if stored.version != 1 {
        return Err(corrupt());
    }
    let fields = stored.object.pair_fields().ok_or_else(corrupt)?;
    if !fields.attrs.contains_key(BGE_M3_PAIR_ATTRIBUTE) {
        return Ok(None);
    }
    let row = precomputed::recover_bound_row(model, fields.text, fields.dense, fields.attrs)?;
    let vectors = model
        .encode_pair(
            fields.text,
            fields.dense,
            &row,
            BgeM3Precision::F32,
            &mut work(model, deadline),
        )
        .map_err(decode_error)?;
    fields.dense.clear();
    fields.attrs.remove(BGE_M3_ATTRIBUTE);
    let identity = serialized(model.identity())?;
    let metadata = serialized(&stored)?;
    let length = (HEADER + TRAILER)
        .checked_add(identity.len())
        .and_then(|n| n.checked_add(metadata.len()))
        .and_then(|n| n.checked_add(vectors.len()))
        .ok_or_else(corrupt)?;
    if length >= bytes.len() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(length);
    out.extend_from_slice(MAGIC);
    for n in [bytes.len(), identity.len(), metadata.len(), vectors.len()] {
        out.extend_from_slice(&u32::try_from(n).map_err(|_| corrupt())?.to_le_bytes());
    }
    out.extend_from_slice(blake3::hash(bytes).as_bytes());
    out.extend_from_slice(&identity);
    out.extend_from_slice(&metadata);
    out.extend_from_slice(&vectors);
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    if serialized(&unpack::<T>(&out, deadline)?)? != bytes {
        return Err(corrupt());
    }
    Ok(Some(out))
}

// This is a negative filter over canonical serde_json output only. A match
// never substitutes for inspecting the actual top-level attribute and proof.
fn may_have_pair(payload: &[u8]) -> bool {
    std::str::from_utf8(payload).is_ok_and(|s| s.contains(BGE_M3_PAIR_ATTRIBUTE))
}

pub(super) fn pack_batch(
    batch: &mut MutationBatch,
    config: &DatabaseConfig,
    memory: &SharedMemoryBudget,
    deadline: Option<Deadline>,
) -> Result<()> {
    let config = config
        .precomputed_sparse
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("missing BGE-M3 model".into()))?;
    let deadline = deadline.unwrap_or_else(Deadline::unbounded);
    let model = BgeM3::from_identity(config.provider.model.clone()).map_err(storage_error)?;
    for row in &mut batch.mutations {
        if row.operation != MutationOperation::Put
            || row.schema_version != 1
            || !matches!(
                row.type_url.as_str(),
                Claim::TYPE_URL | Observation::TYPE_URL
            )
        {
            continue;
        }
        deadline.check().map_err(storage_error)?;
        if !may_have_pair(&row.payload) {
            continue;
        }
        let _scratch = memory
            .reserve(read::retrieval_decoder_bytes(row.payload.len())?)
            .map_err(storage_error)?;
        let encoded = if row.type_url == Claim::TYPE_URL {
            encode::<Claim>(&row.payload, &model, deadline)?
        } else {
            encode::<Observation>(&row.payload, &model, deadline)?
        };
        if let Some(data) = encoded {
            row.payload = data;
        }
    }
    deadline.check().map_err(storage_error)?;
    Ok(())
}

#[cfg(test)]
mod tests;
