use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_types::CommitSeq;

use crate::model::{BaseData, BaseDocument, DocumentKey, IndexedDocument, Posting};

const DOCUMENT_MAGIC: &[u8; 8] = b"CGBMDOC1";
const POSTING_MAGIC: &[u8; 8] = b"CGBMPST1";
const MAX_STRING_BYTES: usize = 4_096;

pub(crate) fn build_base(documents: BTreeMap<DocumentKey, IndexedDocument>) -> BaseData {
    let mut base = BaseData::default();
    for (key, document) in documents {
        let tenant = key.tenant.clone();
        let document_id = key.id.clone();
        base.documents.insert(
            key,
            BaseDocument {
                length: document.length,
                source_commit: document.source_commit,
            },
        );
        let statistics = base.tenant_statistics.entry(tenant.clone()).or_default();
        statistics.0 = statistics.0.saturating_add(1);
        statistics.1 = statistics.1.saturating_add(u64::from(document.length));
        for (term, positions) in document.terms {
            base.postings
                .entry((tenant.clone(), term))
                .or_default()
                .push(Posting {
                    document_id: document_id.clone(),
                    positions,
                });
        }
    }
    base
}

pub(crate) fn encode_documents(base: &BaseData) -> Result<Vec<u8>> {
    let mut output = DOCUMENT_MAGIC.to_vec();
    put_u64(&mut output, length(base.documents.len())?);
    for (key, document) in &base.documents {
        put_string(&mut output, &key.tenant)?;
        put_string(&mut output, &key.id)?;
        put_u32(&mut output, document.length);
        put_u64(&mut output, document.source_commit.0);
    }
    Ok(output)
}

pub(crate) fn encode_postings(base: &BaseData) -> Result<Vec<u8>> {
    let mut output = POSTING_MAGIC.to_vec();
    put_u64(&mut output, length(base.postings.len())?);
    for ((tenant, term), postings) in &base.postings {
        put_string(&mut output, tenant)?;
        put_string(&mut output, term)?;
        put_u64(&mut output, length(postings.len())?);
        for posting in postings {
            put_string(&mut output, &posting.document_id)?;
            put_u32(
                &mut output,
                u32::try_from(posting.positions.len()).map_err(|_| limit_error())?,
            );
            let mut previous = 0_u32;
            for (index, position) in posting.positions.iter().enumerate() {
                let delta = if index == 0 {
                    *position
                } else {
                    position.checked_sub(previous).ok_or_else(corrupt_error)?
                };
                put_u32(&mut output, delta);
                previous = *position;
            }
        }
    }
    Ok(output)
}

pub(crate) fn decode(documents: &[u8], postings: &[u8]) -> Result<BaseData> {
    let mut document_reader = Reader::new(documents, DOCUMENT_MAGIC)?;
    let document_count = document_reader.count()?;
    let mut base = BaseData::default();
    for _ in 0..document_count {
        let key = DocumentKey {
            tenant: document_reader.string()?,
            id: document_reader.string()?,
        };
        let document = BaseDocument {
            length: document_reader.u32()?,
            source_commit: CommitSeq(document_reader.u64()?),
        };
        if document.length == 0 || base.documents.insert(key, document).is_some() {
            return Err(corrupt_error());
        }
    }
    base.tenant_statistics = document_statistics(&base.documents);
    document_reader.finish()?;

    let mut posting_reader = Reader::new(postings, POSTING_MAGIC)?;
    let term_count = posting_reader.count()?;
    for _ in 0..term_count {
        let tenant = posting_reader.string()?;
        let term = posting_reader.string()?;
        if term.is_empty() {
            return Err(corrupt_error());
        }
        let posting_count = posting_reader.count()?;
        let mut values = Vec::new();
        let mut previous_id: Option<String> = None;
        for _ in 0..posting_count {
            let document_id = posting_reader.string()?;
            if previous_id
                .as_ref()
                .is_some_and(|value| value >= &document_id)
            {
                return Err(corrupt_error());
            }
            let position_count = posting_reader.u32()? as usize;
            if position_count == 0 {
                return Err(corrupt_error());
            }
            let mut positions = Vec::new();
            let mut position = 0_u32;
            for index in 0..position_count {
                let delta = posting_reader.u32()?;
                position = if index == 0 {
                    delta
                } else {
                    position.checked_add(delta).ok_or_else(corrupt_error)?
                };
                if positions.last().is_some_and(|value| value >= &position) {
                    return Err(corrupt_error());
                }
                positions.push(position);
            }
            let key = DocumentKey {
                tenant: tenant.clone(),
                id: document_id.clone(),
            };
            let document = base.documents.get(&key).ok_or_else(corrupt_error)?;
            if positions
                .last()
                .is_some_and(|value| *value >= document.length)
            {
                return Err(corrupt_error());
            }
            previous_id = Some(document_id.clone());
            values.push(Posting {
                document_id,
                positions,
            });
        }
        if base.postings.insert((tenant, term), values).is_some() {
            return Err(corrupt_error());
        }
    }
    posting_reader.finish()?;
    Ok(base)
}

pub(crate) fn document_statistics(
    documents: &BTreeMap<DocumentKey, BaseDocument>,
) -> BTreeMap<String, (u64, u64)> {
    let mut statistics = BTreeMap::<String, (u64, u64)>::new();
    for (key, document) in documents {
        let value = statistics.entry(key.tenant.clone()).or_default();
        value.0 = value.0.saturating_add(1);
        value.1 = value.1.saturating_add(u64::from(document.length));
    }
    statistics
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        return Err(limit_error());
    }
    put_u32(
        output,
        u32::try_from(value.len()).map_err(|_| limit_error())?,
    );
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn length(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit_error())
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8], magic: &[u8; 8]) -> Result<Self> {
        if bytes.len() < magic.len() || &bytes[..magic.len()] != magic {
            return Err(corrupt_error());
        }
        Ok(Self {
            bytes,
            position: magic.len(),
        })
    }

    fn count(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| corrupt_error())
    }

    fn u32(&mut self) -> Result<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(
            bytes.try_into().map_err(|_| corrupt_error())?,
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(
            bytes.try_into().map_err(|_| corrupt_error())?,
        ))
    }

    fn string(&mut self) -> Result<String> {
        let length = self.u32()? as usize;
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt_error());
        }
        String::from_utf8(self.take(length)?.to_vec()).map_err(|_| corrupt_error())
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(corrupt_error)?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(corrupt_error)?;
        self.position = end;
        Ok(value)
    }

    fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt_error())
        }
    }
}

fn limit_error() -> StableError {
    StableError::new("INDEX_LIMIT", "BM25 artifact value exceeds format limit")
}

fn corrupt_error() -> StableError {
    StableError::new("INDEX_CORRUPT", "BM25 artifact is structurally invalid")
}
