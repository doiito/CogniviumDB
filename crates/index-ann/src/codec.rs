use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{VectorBuildSpec, vector_distance_with_spec};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::{DocumentKey, VectorRecord};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VectorTableShape {
    pub records: u64,
    pub tenant_bytes: u64,
    pub resource_bytes: u64,
    pub vector_elements: u64,
}

const MAGIC: &[u8; 8] = b"CGVECT01";
const MAX_STRING_BYTES: usize = 4_096;

pub(crate) fn encode(
    spec: &VectorBuildSpec,
    vectors: &BTreeMap<DocumentKey, VectorRecord>,
) -> Result<Vec<u8>> {
    let mut output = MAGIC.to_vec();
    put_u32(&mut output, spec.dimension);
    put_u64(
        &mut output,
        u64::try_from(vectors.len()).map_err(|_| limit())?,
    );
    for (key, record) in vectors {
        put_string(&mut output, &key.tenant)?;
        put_string(&mut output, &key.id)?;
        put_u64(&mut output, record.source_commit.0);
        for value in &record.vector {
            put_u32(&mut output, value.to_bits());
        }
    }
    Ok(output)
}

pub(crate) fn decode(
    spec: &VectorBuildSpec,
    bytes: &[u8],
    max_documents: u64,
) -> Result<BTreeMap<DocumentKey, VectorRecord>> {
    let mut reader = Reader::new(bytes)?;
    if reader.u32()? != spec.dimension {
        return Err(corrupt());
    }
    let count = reader.u64()?;
    if count > max_documents {
        return Err(corrupt());
    }
    let count = usize::try_from(count).map_err(|_| corrupt())?;
    let dimension = usize::try_from(spec.dimension).map_err(|_| corrupt())?;
    let vector_bytes = dimension.checked_mul(4).ok_or_else(corrupt)?;
    let minimum = vector_bytes
        .checked_add(2 + 1 + 2 + 1 + 8)
        .and_then(|per_record| per_record.checked_mul(count))
        .ok_or_else(corrupt)?;
    if minimum > reader.remaining() {
        return Err(corrupt());
    }
    let mut vectors = BTreeMap::new();
    for _ in 0..count {
        let key = DocumentKey {
            tenant: TenantId::parse(reader.string()?)
                .map_err(|_| corrupt())?
                .as_str()
                .to_owned(),
            id: ResourceId::parse(reader.string()?)
                .map_err(|_| corrupt())?
                .as_str()
                .to_owned(),
        };
        let source_commit = CommitSeq(reader.u64()?);
        let mut vector = Vec::new();
        for _ in 0..dimension {
            vector.push(f32::from_bits(reader.u32()?));
        }
        vector_distance_with_spec(spec.metric_spec()?, &vector, &vector).map_err(|_| corrupt())?;
        if vectors
            .insert(
                key,
                VectorRecord {
                    vector,
                    source_commit,
                },
            )
            .is_some()
        {
            return Err(corrupt());
        }
    }
    reader.finish()?;
    Ok(vectors)
}

pub(crate) fn inspect(
    spec: &VectorBuildSpec,
    bytes: &[u8],
    max_documents: u64,
) -> Result<VectorTableShape> {
    let mut reader = Reader::new(bytes)?;
    if reader.u32()? != spec.dimension {
        return Err(corrupt());
    }
    let count = reader.u64()?;
    if count > max_documents {
        return Err(corrupt());
    }
    let dimension = usize::try_from(spec.dimension).map_err(|_| corrupt())?;
    let vector_bytes = dimension.checked_mul(4).ok_or_else(corrupt)?;
    let mut shape = VectorTableShape {
        records: count,
        vector_elements: count
            .checked_mul(u64::from(spec.dimension))
            .ok_or_else(corrupt)?,
        ..VectorTableShape::default()
    };
    for _ in 0..count {
        shape.tenant_bytes = shape
            .tenant_bytes
            .checked_add(u64::try_from(reader.skip_string()?).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        shape.resource_bytes = shape
            .resource_bytes
            .checked_add(u64::try_from(reader.skip_string()?).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        reader.u64()?;
        reader.take(vector_bytes)?;
    }
    reader.finish()?;
    Ok(shape)
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        return Err(limit());
    }
    put_u16(output, u16::try_from(value.len()).map_err(|_| limit())?);
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < MAGIC.len() || &bytes[..MAGIC.len()] != MAGIC {
            return Err(corrupt());
        }
        Ok(Self {
            bytes,
            position: MAGIC.len(),
        })
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self.position.checked_add(length).ok_or_else(corrupt)?;
        let value = self.bytes.get(self.position..end).ok_or_else(corrupt)?;
        self.position = end;
        Ok(value)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.string_bytes()?.to_vec()).map_err(|_| corrupt())
    }

    fn string_bytes(&mut self) -> Result<&'a [u8]> {
        let length = usize::from(self.u16()?);
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt());
        }
        self.take(length)
    }

    fn skip_string(&mut self) -> Result<usize> {
        self.string_bytes().map(<[u8]>::len)
    }

    fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt())
        }
    }
}

fn limit() -> StableError {
    StableError::new(
        "VECTOR_ARTIFACT_LIMIT",
        "vector artifact exceeds format limit",
    )
}

fn corrupt() -> StableError {
    StableError::new("INDEX_CORRUPT", "vector table artifact is invalid")
}
