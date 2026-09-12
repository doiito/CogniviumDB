use std::cmp::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::config::MAX_STRING_BYTES;
use crate::format::{DirectoryEntry, EntryKey, EntryKind, validate_entry};
use crate::model::{IndexedDocument, Posting};

const RECORD_PREFIX_BYTES: usize = 32;
const LIVE_FLAG: u8 = 1;
const TOMBSTONE_FLAG: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunKey {
    Posting {
        tenant: String,
        term: String,
        document_id: String,
    },
    Document {
        tenant: String,
        document_id: String,
    },
    Directory {
        digest: [u8; 32],
        kind: EntryKind,
        tenant: String,
        value: String,
    },
}

impl RunKey {
    fn tag(&self) -> u8 {
        match self {
            Self::Posting { .. } => 1,
            Self::Document { .. } => 2,
            Self::Directory { .. } => 3,
        }
    }

    pub(crate) fn tenant(&self) -> &str {
        match self {
            Self::Posting { tenant, .. }
            | Self::Document { tenant, .. }
            | Self::Directory { tenant, .. } => tenant,
        }
    }

    pub(crate) fn value(&self) -> &str {
        match self {
            Self::Posting { term, .. } => term,
            Self::Document { document_id, .. } => document_id,
            Self::Directory { value, .. } => value,
        }
    }

    pub(crate) fn document_id(&self) -> &str {
        match self {
            Self::Posting { document_id, .. } | Self::Document { document_id, .. } => document_id,
            Self::Directory { value, .. } => value,
        }
    }
}

impl Ord for RunKey {
    fn cmp(&self, other: &Self) -> Ordering {
        if let (
            Self::Directory {
                digest: left_digest,
                kind: left_kind,
                tenant: left_tenant,
                value: left_value,
            },
            Self::Directory {
                digest: right_digest,
                kind: right_kind,
                tenant: right_tenant,
                value: right_value,
            },
        ) = (self, other)
        {
            return left_digest
                .cmp(right_digest)
                .then_with(|| left_kind.cmp(right_kind))
                .then_with(|| left_tenant.cmp(right_tenant))
                .then_with(|| left_value.cmp(right_value));
        }
        self.tag()
            .cmp(&other.tag())
            .then_with(|| self.tenant().cmp(other.tenant()))
            .then_with(|| self.value().cmp(other.value()))
            .then_with(|| self.document_id().cmp(other.document_id()))
    }
}

impl PartialOrd for RunKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunValue {
    Posting(Posting),
    Document {
        source_commit: CommitSeq,
        document: Option<IndexedDocument>,
    },
    Directory(DirectoryEntry),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunRecord {
    pub(crate) key: RunKey,
    pub(crate) value: RunValue,
}

impl RunRecord {
    pub(crate) fn posting(tenant: &str, term: &str, posting: Posting) -> Self {
        Self {
            key: RunKey::Posting {
                tenant: tenant.to_owned(),
                term: term.to_owned(),
                document_id: posting.document_id.clone(),
            },
            value: RunValue::Posting(posting),
        }
    }

    pub(crate) fn document(
        tenant: &str,
        document_id: &str,
        document: Option<IndexedDocument>,
        source_commit: CommitSeq,
    ) -> Self {
        Self {
            key: RunKey::Document {
                tenant: tenant.to_owned(),
                document_id: document_id.to_owned(),
            },
            value: RunValue::Document {
                source_commit,
                document,
            },
        }
    }

    pub(crate) fn directory(entry: DirectoryEntry) -> Self {
        Self {
            key: RunKey::Directory {
                digest: entry.key.digest(),
                kind: entry.key.kind,
                tenant: entry.key.tenant.clone(),
                value: entry.key.value.clone(),
            },
            value: RunValue::Directory(entry),
        }
    }

    pub(crate) fn encoded_bytes(&self) -> Result<usize> {
        validate(self)?;
        let mut bytes = RECORD_PREFIX_BYTES
            .checked_add(self.key.tenant().len())
            .and_then(|value| value.checked_add(self.key.value().len()))
            .and_then(|value| value.checked_add(self.key_document_suffix_bytes()))
            .ok_or_else(|| limit("external record key byte count overflow"))?;
        match &self.value {
            RunValue::Posting(posting) => {
                let mut previous = 0_u32;
                for (index, position) in posting.positions.iter().copied().enumerate() {
                    let delta = if index == 0 {
                        position
                    } else {
                        position - previous
                    };
                    bytes = bytes
                        .checked_add(var_u32_bytes(delta))
                        .ok_or_else(|| limit("external posting byte count overflow"))?;
                    previous = position;
                }
            }
            RunValue::Document {
                document: Some(document),
                ..
            } => {
                bytes = document.terms.keys().try_fold(bytes, |total, term| {
                    total
                        .checked_add(2)
                        .and_then(|value| value.checked_add(term.len()))
                        .ok_or_else(|| limit("external document byte count overflow"))
                })?;
            }
            RunValue::Document { document: None, .. } => {}
            RunValue::Directory(_) => {
                bytes = bytes
                    .checked_add(48)
                    .ok_or_else(|| limit("external directory record byte count overflow"))?;
            }
        }
        Ok(bytes)
    }

    fn key_document_suffix_bytes(&self) -> usize {
        match &self.key {
            RunKey::Posting { document_id, .. } => document_id.len(),
            RunKey::Document { .. } => 0,
            RunKey::Directory { .. } => 0,
        }
    }
}

pub(crate) fn encode(record: &RunRecord, output: &mut Vec<u8>) -> Result<()> {
    let record_bytes = record.encoded_bytes()?;
    let start = output.len();
    put_u32(output, usize_u32(record_bytes, "external record bytes")?);
    output.push(record.key.tag());
    let live = !matches!(record.value, RunValue::Document { document: None, .. });
    output.push(if live { LIVE_FLAG } else { TOMBSTONE_FLAG });
    put_u16(output, 0);
    put_u16(
        output,
        usize_u16(record.key.tenant().len(), "external tenant bytes")?,
    );
    put_u16(
        output,
        usize_u16(record.key.value().len(), "external value bytes")?,
    );
    let document_suffix = match &record.key {
        RunKey::Posting { document_id, .. } => document_id.len(),
        RunKey::Document { .. } | RunKey::Directory { .. } => 0,
    };
    put_u16(
        output,
        usize_u16(document_suffix, "external document ID bytes")?,
    );
    let term_count = match &record.value {
        RunValue::Document {
            document: Some(document),
            ..
        } => document.terms.len(),
        RunValue::Directory(entry) => entry.key.kind as usize,
        _ => 0,
    };
    put_u16(output, usize_u16(term_count, "external term count")?);
    let (commit, length, positions) = match &record.value {
        RunValue::Posting(posting) => (
            posting.source_commit,
            posting.document_length,
            posting.positions.len(),
        ),
        RunValue::Document {
            source_commit,
            document: Some(document),
        } => (*source_commit, document.length, 0),
        RunValue::Document {
            source_commit,
            document: None,
        } => (*source_commit, 0, 0),
        RunValue::Directory(_) => (CommitSeq(0), 0, 0),
    };
    put_u64(output, commit.0);
    put_u32(output, length);
    put_u32(output, usize_u32(positions, "external position count")?);
    output.extend_from_slice(record.key.tenant().as_bytes());
    output.extend_from_slice(record.key.value().as_bytes());
    if let RunKey::Posting { document_id, .. } = &record.key {
        output.extend_from_slice(document_id.as_bytes());
    }
    match &record.value {
        RunValue::Posting(posting) => {
            let mut previous = 0_u32;
            for (index, position) in posting.positions.iter().copied().enumerate() {
                let delta = if index == 0 {
                    position
                } else {
                    position
                        .checked_sub(previous)
                        .ok_or_else(|| corrupt("external posting position underflow"))?
                };
                put_var_u32(output, delta);
                previous = position;
            }
        }
        RunValue::Document {
            document: Some(document),
            ..
        } => {
            for term in document.terms.keys() {
                put_u16(output, usize_u16(term.len(), "external term bytes")?);
                output.extend_from_slice(term.as_bytes());
            }
        }
        RunValue::Document { document: None, .. } => {}
        RunValue::Directory(entry) => {
            put_u64(output, entry.data_start);
            put_u64(output, entry.data_end);
            put_u32(output, entry.page_count);
            put_u32(output, 0);
            put_u64(output, entry.record_count);
            put_u64(output, entry.auxiliary_one);
            put_u64(output, entry.auxiliary_two);
        }
    }
    if output.len().checked_sub(start) != Some(record_bytes) {
        return Err(corrupt("external record encoder length disagrees"));
    }
    Ok(())
}

pub(crate) fn decode(bytes: &[u8], offset: &mut usize, snapshot: CommitSeq) -> Result<RunRecord> {
    let start = *offset;
    let record_bytes = get_u32(bytes, start)? as usize;
    let end = start
        .checked_add(record_bytes)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("external record range is invalid"))?;
    if record_bytes < RECORD_PREFIX_BYTES {
        return Err(corrupt("external record is truncated"));
    }
    let tag = get_u8(bytes, start + 4)?;
    let flags = get_u8(bytes, start + 5)?;
    let reserved = get_u16(bytes, start + 6)?;
    let tenant_bytes = get_u16(bytes, start + 8)? as usize;
    let value_bytes = get_u16(bytes, start + 10)? as usize;
    let document_bytes = get_u16(bytes, start + 12)? as usize;
    let term_count = get_u16(bytes, start + 14)? as usize;
    let commit = CommitSeq(get_u64(bytes, start + 16)?);
    let document_length = get_u32(bytes, start + 24)?;
    let position_count = get_u32(bytes, start + 28)? as usize;
    if reserved != 0 || !matches!(flags, LIVE_FLAG | TOMBSTONE_FLAG) || commit > snapshot {
        return Err(corrupt("external record header is invalid"));
    }
    let mut cursor = start + RECORD_PREFIX_BYTES;
    let tenant = take_string(bytes, &mut cursor, end, tenant_bytes, "tenant")?;
    let value = if tag == 3 && value_bytes == 0 {
        String::new()
    } else {
        take_string(bytes, &mut cursor, end, value_bytes, "value")?
    };
    let record = match tag {
        1 if flags == LIVE_FLAG && term_count == 0 && document_bytes != 0 => {
            let document_id = take_string(bytes, &mut cursor, end, document_bytes, "document ID")?;
            let mut positions = Vec::new();
            positions
                .try_reserve_exact(position_count)
                .map_err(|_| limit("external positions allocation failed"))?;
            let mut previous = 0_u32;
            for index in 0..position_count {
                let delta = read_var_u32(bytes, &mut cursor, end)?;
                let position = if index == 0 {
                    delta
                } else {
                    previous
                        .checked_add(delta)
                        .ok_or_else(|| corrupt("external position overflow"))?
                };
                positions.push(position);
                previous = position;
            }
            RunRecord::posting(
                &tenant,
                &value,
                Posting {
                    document_id,
                    source_commit: commit,
                    document_length,
                    positions,
                },
            )
        }
        2 if document_bytes == 0 && position_count == 0 => {
            let document = if flags == TOMBSTONE_FLAG {
                if document_length != 0 || term_count != 0 {
                    return Err(corrupt("external tombstone fields are non-zero"));
                }
                None
            } else {
                let mut terms = std::collections::BTreeMap::new();
                let mut previous: Option<String> = None;
                for _ in 0..term_count {
                    let length = get_u16(bytes, cursor)? as usize;
                    cursor = cursor
                        .checked_add(2)
                        .ok_or_else(|| corrupt("external term offset overflow"))?;
                    let term = take_string(bytes, &mut cursor, end, length, "term")?;
                    if previous.as_ref().is_some_and(|value| value >= &term) {
                        return Err(corrupt("external document terms are not strictly ordered"));
                    }
                    if terms.insert(term, Vec::new()).is_some() {
                        return Err(corrupt("external document contains duplicate terms"));
                    }
                    previous = terms.last_key_value().map(|(term, _)| term.clone());
                }
                Some(IndexedDocument {
                    length: document_length,
                    source_commit: commit,
                    terms,
                })
            };
            RunRecord::document(&tenant, &value, document, commit)
        }
        3 if flags == LIVE_FLAG
            && document_bytes == 0
            && (1..=3).contains(&term_count)
            && commit == CommitSeq(0)
            && document_length == 0
            && position_count == 0 =>
        {
            let data_start = take_u64(bytes, &mut cursor, end)?;
            let data_end = take_u64(bytes, &mut cursor, end)?;
            let page_count = take_u32(bytes, &mut cursor, end)?;
            if take_u32(bytes, &mut cursor, end)? != 0 {
                return Err(corrupt("external directory reserved field is non-zero"));
            }
            let record_count = take_u64(bytes, &mut cursor, end)?;
            let auxiliary_one = take_u64(bytes, &mut cursor, end)?;
            let auxiliary_two = take_u64(bytes, &mut cursor, end)?;
            let kind = match term_count {
                1 => EntryKind::Tenant,
                2 => EntryKind::Term,
                3 => EntryKind::Document,
                _ => return Err(corrupt("external directory entry kind is invalid")),
            };
            RunRecord::directory(DirectoryEntry {
                key: EntryKey {
                    kind,
                    tenant,
                    value,
                },
                data_start,
                data_end,
                page_count,
                record_count,
                auxiliary_one,
                auxiliary_two,
            })
        }
        _ => return Err(corrupt("external record tag or flags are invalid")),
    };
    if cursor != end {
        return Err(corrupt("external record has trailing bytes"));
    }
    validate(&record)?;
    *offset = end;
    Ok(record)
}

pub(crate) fn key_digest(key: &RunKey) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.paged-fulltext.run-key.v1\0");
    hasher.update(&[key.tag()]);
    for value in [key.tenant(), key.value(), key.document_id()] {
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn validate(record: &RunRecord) -> Result<()> {
    validate_identity(record.key.tenant(), "tenant")?;
    if !matches!(
        record.key,
        RunKey::Directory {
            kind: EntryKind::Tenant,
            ..
        }
    ) {
        validate_identity(record.key.value(), "value")?;
    }
    if TenantId::parse(record.key.tenant().to_owned()).is_err() {
        return Err(corrupt("external tenant is invalid"));
    }
    match (&record.key, &record.value) {
        (RunKey::Posting { document_id, .. }, RunValue::Posting(posting))
            if document_id == &posting.document_id =>
        {
            validate_identity(document_id, "document ID")?;
            validate_live(posting.source_commit, posting.document_length)?;
            if posting.positions.is_empty()
                || posting.positions.windows(2).any(|pair| pair[0] >= pair[1])
                || posting
                    .positions
                    .last()
                    .is_some_and(|position| *position >= posting.document_length)
            {
                return Err(corrupt("external posting positions are invalid"));
            }
        }
        (
            RunKey::Document { document_id, .. },
            RunValue::Document {
                source_commit,
                document: Some(document),
            },
        ) => {
            validate_identity(document_id, "document ID")?;
            validate_live(*source_commit, document.length)?;
            if *source_commit != document.source_commit {
                return Err(corrupt("external document commits disagree"));
            }
            if document.terms.len() > u16::MAX as usize {
                return Err(limit("external document term count exceeds u16"));
            }
            let mut previous: Option<&str> = None;
            for term in document.terms.keys() {
                validate_identity(term, "term")?;
                if previous.is_some_and(|value| value >= term.as_str()) {
                    return Err(corrupt("external document terms are not strictly ordered"));
                }
                previous = Some(term);
            }
        }
        (
            RunKey::Document { document_id, .. },
            RunValue::Document {
                source_commit,
                document: None,
            },
        ) => {
            validate_identity(document_id, "document ID")?;
            if *source_commit == CommitSeq(0) {
                return Err(corrupt("external tombstone commit is zero"));
            }
        }
        (
            RunKey::Directory {
                digest,
                kind,
                tenant,
                value,
            },
            RunValue::Directory(entry),
        ) => {
            validate_entry(entry)?;
            if *digest != entry.key.digest()
                || *kind != entry.key.kind
                || tenant != &entry.key.tenant
                || value != &entry.key.value
            {
                return Err(corrupt("external directory key and value disagree"));
            }
        }
        _ => return Err(corrupt("external record key and value kinds disagree")),
    }
    if !matches!(record.key, RunKey::Directory { .. })
        && ResourceId::parse(record.key.document_id().to_owned()).is_err()
    {
        return Err(corrupt("external document ID is invalid"));
    }
    Ok(())
}

fn validate_live(_commit: CommitSeq, document_length: u32) -> Result<()> {
    if document_length == 0 {
        return Err(corrupt("external live record length is zero"));
    }
    Ok(())
}

fn validate_identity(value: &str, label: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        return Err(corrupt(format!("external {label} length is invalid")));
    }
    Ok(())
}

fn take_string(
    bytes: &[u8],
    cursor: &mut usize,
    end: usize,
    length: usize,
    label: &str,
) -> Result<String> {
    if length == 0 || length > MAX_STRING_BYTES {
        return Err(corrupt(format!("external {label} length is invalid")));
    }
    let next = cursor
        .checked_add(length)
        .filter(|next| *next <= end)
        .ok_or_else(|| corrupt(format!("external {label} range is invalid")))?;
    let value = std::str::from_utf8(&bytes[*cursor..next])
        .map_err(|_| corrupt(format!("external {label} is not UTF-8")))?
        .to_owned();
    *cursor = next;
    Ok(value)
}

fn read_var_u32(bytes: &[u8], cursor: &mut usize, end: usize) -> Result<u32> {
    let mut value = 0_u32;
    for shift in (0..35).step_by(7) {
        if *cursor >= end {
            return Err(corrupt("external varint is truncated"));
        }
        let byte = bytes[*cursor];
        *cursor += 1;
        if shift == 28 && byte > 0x0f {
            return Err(corrupt("external varint overflows u32"));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(corrupt("external varint is unterminated"))
}

fn put_var_u32(output: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

fn var_u32_bytes(mut value: u32) -> usize {
    let mut bytes = 1;
    while value >= 0x80 {
        bytes += 1;
        value >>= 7;
    }
    bytes
}

fn get_u8(bytes: &[u8], offset: usize) -> Result<u8> {
    bytes
        .get(offset)
        .copied()
        .ok_or_else(|| corrupt("external u8 field is truncated"))
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset.saturating_add(2))
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("external u16 field is truncated"))
}

fn get_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset.saturating_add(4))
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("external u32 field is truncated"))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset.saturating_add(8))
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("external u64 field is truncated"))
}

fn take_u32(bytes: &[u8], cursor: &mut usize, end: usize) -> Result<u32> {
    let next = cursor
        .checked_add(4)
        .filter(|next| *next <= end)
        .ok_or_else(|| corrupt("external directory u32 is truncated"))?;
    let value = get_u32(bytes, *cursor)?;
    *cursor = next;
    Ok(value)
}

fn take_u64(bytes: &[u8], cursor: &mut usize, end: usize) -> Result<u64> {
    let next = cursor
        .checked_add(8)
        .filter(|next| *next <= end)
        .ok_or_else(|| corrupt("external directory u64 is truncated"))?;
    let value = get_u64(bytes, *cursor)?;
    *cursor = next;
    Ok(value)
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

fn usize_u16(value: usize, label: &str) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit(format!("{label} exceeds u16")))
}

fn usize_u32(value: usize, label: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("{label} exceeds u32")))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_RUN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn tagged_records_round_trip_and_sort_postings_before_documents() {
        let document = IndexedDocument {
            length: 5,
            source_commit: CommitSeq(7),
            terms: BTreeMap::from([("alpha".to_owned(), vec![]), ("词".to_owned(), vec![])]),
        };
        let posting = Posting {
            document_id: "doc".to_owned(),
            source_commit: CommitSeq(7),
            document_length: 5,
            positions: vec![0, 2, 4],
        };
        let records = [
            RunRecord::posting("tenant", "alpha", posting),
            RunRecord::document("tenant", "doc", Some(document), CommitSeq(7)),
            RunRecord::document("tenant", "gone", None, CommitSeq(7)),
        ];
        assert!(records[0].key < records[1].key);
        for expected in records {
            let mut encoded = Vec::new();
            encode(&expected, &mut encoded).unwrap();
            let mut offset = 0;
            let actual = decode(&encoded, &mut offset, CommitSeq(7)).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(offset, encoded.len());
        }
    }

    #[test]
    fn record_decoder_rejects_crc_independent_shape_damage() {
        let record = RunRecord::posting(
            "tenant",
            "alpha",
            Posting {
                document_id: "doc".to_owned(),
                source_commit: CommitSeq(7),
                document_length: 4,
                positions: vec![1, 3],
            },
        );
        let mut encoded = Vec::new();
        encode(&record, &mut encoded).unwrap();
        encoded[5] = TOMBSTONE_FLAG;
        assert_eq!(
            decode(&encoded, &mut 0, CommitSeq(7)).unwrap_err().code,
            "PAGED_FULLTEXT_RUN_CORRUPT"
        );
    }

    #[test]
    fn directory_records_use_digest_then_exact_key_order() {
        let entries = [
            DirectoryEntry {
                key: EntryKey::tenant("tenant"),
                data_start: 0,
                data_end: 0,
                page_count: 0,
                record_count: 2,
                auxiliary_one: 2,
                auxiliary_two: 8,
            },
            DirectoryEntry {
                key: EntryKey::term("tenant", "alpha"),
                data_start: 96,
                data_end: 200,
                page_count: 1,
                record_count: 2,
                auxiliary_one: 2,
                auxiliary_two: 3,
            },
        ];
        let mut records: Vec<_> = entries.into_iter().map(RunRecord::directory).collect();
        records.sort_by(|left, right| left.key.cmp(&right.key));
        for expected in records {
            let mut encoded = Vec::new();
            encode(&expected, &mut encoded).unwrap();
            let mut offset = 0;
            assert_eq!(
                decode(&encoded, &mut offset, CommitSeq(9)).unwrap(),
                expected
            );
            assert_eq!(offset, encoded.len());
        }
    }
}
