use std::cmp::Ordering;
use std::fmt::Debug;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_index_api::sparse::SparseDocumentKey;
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::posting_page::PagedWeightedPosting;
use crate::term_directory::TermKey;

use super::{corrupt, io_error, limit};

const HEADER_MAGIC: &[u8; 8] = b"CVSPXR01";
const FOOTER_MAGIC: &[u8; 8] = b"CVSPXE01";
const HEADER_BYTES: usize = 96;
const FOOTER_BYTES: usize = 136;
const HEADER_CRC_OFFSET: usize = 88;
const FOOTER_CRC_OFFSET: usize = 128;
const RECORD_PREFIX_BYTES: usize = 4;
const RECORD_CRC_BYTES: usize = 4;
const DOCUMENT_TAG: u8 = 0;
const POSTING_TAG: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunSpec {
    pub(crate) snapshot: CommitSeq,
    pub(crate) config_digest: [u8; 32],
    pub(crate) maximum_tenant_bytes: u32,
    pub(crate) maximum_resource_id_bytes: u32,
}

impl RunSpec {
    pub(crate) fn validate(self) -> Result<Self> {
        if self.maximum_tenant_bytes == 0
            || self.maximum_tenant_bytes > 4_096
            || self.maximum_resource_id_bytes == 0
            || self.maximum_resource_id_bytes > 4_096
        {
            return Err(limit("sparse external run specification is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RunKey {
    Document(SparseDocumentKey),
    Posting(TermKey, ResourceId),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RunValue {
    Document {
        source_commit: CommitSeq,
        sparse_entry_count: u32,
        sparse_digest: Digest,
    },
    Posting(PagedWeightedPosting),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunRecord {
    pub(crate) key: RunKey,
    pub(crate) value: RunValue,
}

impl RunRecord {
    pub(crate) fn encoded_bytes(&self) -> Result<u64> {
        let payload = encode_record_payload(self)?.len() as u64;
        payload
            .checked_add((RECORD_PREFIX_BYTES + RECORD_CRC_BYTES) as u64)
            .ok_or_else(|| limit("sparse run record length overflows"))
    }

    pub(crate) fn owned_memory_bytes(&self) -> Result<u64> {
        let strings = match &self.key {
            RunKey::Document(key) => key
                .tenant
                .as_str()
                .len()
                .checked_add(key.resource_id.as_str().len()),
            RunKey::Posting(key, resource) => key
                .tenant
                .as_str()
                .len()
                .checked_add(resource.as_str().len()),
        }
        .ok_or_else(|| limit("sparse run record memory overflows"))?;
        (strings as u64)
            .checked_add(256)
            .ok_or_else(|| limit("sparse run record memory overflows"))
    }
}

pub(crate) trait RunRecordSource: Debug {
    fn next_record(&mut self) -> Result<Option<RunRecord>>;
}

#[derive(Debug)]
struct VecRecordSource(std::vec::IntoIter<RunRecord>);

impl RunRecordSource for VecRecordSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunSummary {
    pub(crate) records: u64,
    pub(crate) body_bytes: u64,
    pub(crate) file_bytes: u64,
    pub(crate) first_key_digest: [u8; 32],
    pub(crate) last_key_digest: [u8; 32],
    pub(crate) body_digest: [u8; 32],
}

#[derive(Debug)]
pub(crate) struct RunEmitter {
    spec: RunSpec,
    maximum_records: u64,
    source: Option<Box<dyn RunRecordSource>>,
    summary: Option<RunSummary>,
}

impl RunEmitter {
    pub(crate) fn from_records(spec: RunSpec, records: Vec<RunRecord>) -> Result<Self> {
        let maximum_records = records.len() as u64;
        Self::new(
            spec,
            maximum_records,
            Box::new(VecRecordSource(records.into_iter())),
        )
    }

    pub(crate) fn new(
        spec: RunSpec,
        maximum_records: u64,
        source: Box<dyn RunRecordSource>,
    ) -> Result<Self> {
        spec.validate()?;
        if maximum_records == 0 {
            return Err(limit("sparse run cannot declare zero records"));
        }
        Ok(Self {
            spec,
            maximum_records,
            source: Some(source),
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<&RunSummary> {
        self.summary.as_ref()
    }
}

impl ArtifactFileEmitter for RunEmitter {
    fn maximum_bytes(&self) -> u64 {
        maximum_run_bytes(self.spec, self.maximum_records).unwrap_or(u64::MAX)
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("sparse run emitter cannot be consumed twice"));
        }
        let mut source = self
            .source
            .take()
            .ok_or_else(|| corrupt("sparse run emitter source is missing"))?;
        write_all(output, &encode_header(self.spec, self.maximum_records)?)?;
        let mut records = 0_u64;
        let mut body_bytes = 0_u64;
        let mut body_digest = blake3::Hasher::new();
        let mut previous: Option<RunKey> = None;
        let mut first_key_digest = None;
        let mut last_key_digest = None;
        while let Some(record) = source.next_record()? {
            validate_record(self.spec, &record)?;
            if previous.as_ref().is_some_and(|value| value >= &record.key) {
                return Err(corrupt("sparse run records are not strictly increasing"));
            }
            if records >= self.maximum_records {
                return Err(limit("sparse run exceeds its record declaration"));
            }
            let payload = encode_record_payload(&record)?;
            let length = u32::try_from(payload.len())
                .map_err(|_| limit("sparse run payload exceeds u32"))?;
            let mut crc = checksum::Hasher::new();
            crc.update(&length.to_le_bytes());
            crc.update(&payload);
            let crc = crc.finalize().to_le_bytes();
            let length_bytes = length.to_le_bytes();
            for bytes in [length_bytes.as_slice(), payload.as_slice(), crc.as_slice()] {
                write_all(output, bytes)?;
                body_digest.update(bytes);
            }
            let key_digest = digest_key(&record.key)?;
            first_key_digest.get_or_insert(key_digest);
            last_key_digest = Some(key_digest);
            body_bytes = body_bytes
                .checked_add(payload.len() as u64 + 8)
                .ok_or_else(|| limit("sparse run body length overflows"))?;
            records = records
                .checked_add(1)
                .ok_or_else(|| limit("sparse run record count overflows"))?;
            previous = Some(record.key);
        }
        if records == 0 {
            return Err(corrupt("sparse run emitter produced no records"));
        }
        let first_key_digest =
            first_key_digest.ok_or_else(|| corrupt("non-empty sparse run has no first key"))?;
        let last_key_digest =
            last_key_digest.ok_or_else(|| corrupt("non-empty sparse run has no last key"))?;
        let summary = RunSummary {
            records,
            body_bytes,
            file_bytes: (HEADER_BYTES as u64)
                .checked_add(body_bytes)
                .and_then(|value| value.checked_add(FOOTER_BYTES as u64))
                .ok_or_else(|| limit("sparse run file length overflows"))?,
            first_key_digest,
            last_key_digest,
            body_digest: *body_digest.finalize().as_bytes(),
        };
        write_all(output, &encode_footer(&summary))?;
        self.summary = Some(summary);
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct RunReader {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    summary: RunSummary,
    window: Vec<u8>,
    window_start: u64,
    window_length: usize,
    position: u64,
    emitted_records: u64,
    emitted_body_bytes: u64,
    body_digest: blake3::Hasher,
    first_key_digest: Option<[u8; 32]>,
    last_key_digest: Option<[u8; 32]>,
    previous: Option<RunKey>,
    finished: bool,
}

impl RunReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        read_window_bytes: u32,
    ) -> Result<Self> {
        spec.validate()?;
        if read_window_bytes == 0 {
            return Err(limit("sparse run read window is empty"));
        }
        if source.len() < (HEADER_BYTES + FOOTER_BYTES) as u64 {
            return Err(corrupt("sparse run is truncated"));
        }
        let header = read_array::<HEADER_BYTES>(&*source, 0)?;
        let maximum_records = decode_header(&header, spec)?;
        let footer_offset = source.len() - FOOTER_BYTES as u64;
        let footer = read_array::<FOOTER_BYTES>(&*source, footer_offset)?;
        let summary = decode_footer(&footer)?;
        if summary.records == 0
            || summary.records > maximum_records
            || summary.file_bytes != source.len()
            || (HEADER_BYTES as u64)
                .checked_add(summary.body_bytes)
                .and_then(|value| value.checked_add(FOOTER_BYTES as u64))
                != Some(source.len())
        {
            return Err(corrupt("sparse run header and footer disagree"));
        }
        let window_bytes = usize::try_from(read_window_bytes)
            .map_err(|_| limit("sparse run read window exceeds this architecture"))?;
        let mut window = Vec::new();
        window
            .try_reserve_exact(window_bytes)
            .map_err(|_| limit("sparse run read window allocation failed"))?;
        window.resize(window_bytes, 0);
        Ok(Self {
            source,
            spec,
            summary,
            window,
            window_start: HEADER_BYTES as u64,
            window_length: 0,
            position: HEADER_BYTES as u64,
            emitted_records: 0,
            emitted_body_bytes: 0,
            body_digest: blake3::Hasher::new(),
            first_key_digest: None,
            last_key_digest: None,
            previous: None,
            finished: false,
        })
    }

    pub(crate) fn summary(&self) -> &RunSummary {
        &self.summary
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<RunRecord>> {
        if self.emitted_records == self.summary.records {
            self.finish_integrity()?;
            return Ok(None);
        }
        let prefix = self.read_body_array::<RECORD_PREFIX_BYTES>(self.position)?;
        let payload_bytes = u32::from_le_bytes(prefix) as usize;
        if payload_bytes == 0 || payload_bytes as u64 > maximum_record_payload(self.spec)? {
            return Err(corrupt(
                "sparse run record length exceeds its specification",
            ));
        }
        let payload_offset = self.position + RECORD_PREFIX_BYTES as u64;
        let payload = self.read_body_vec(payload_offset, payload_bytes)?;
        let crc_offset = payload_offset + payload_bytes as u64;
        let crc = self.read_body_array::<RECORD_CRC_BYTES>(crc_offset)?;
        let mut hasher = checksum::Hasher::new();
        hasher.update(&prefix);
        hasher.update(&payload);
        if hasher.finalize() != u32::from_le_bytes(crc) {
            return Err(corrupt("sparse run record CRC mismatch"));
        }
        self.body_digest.update(&prefix);
        self.body_digest.update(&payload);
        self.body_digest.update(&crc);
        let record = decode_record_payload(&payload)?;
        validate_record(self.spec, &record)?;
        if self
            .previous
            .as_ref()
            .is_some_and(|value| value >= &record.key)
        {
            return Err(corrupt("sparse run record order is invalid"));
        }
        let key_digest = digest_key(&record.key)?;
        self.first_key_digest.get_or_insert(key_digest);
        self.last_key_digest = Some(key_digest);
        self.previous = Some(record.key.clone());
        let wire_bytes = payload_bytes as u64 + 8;
        self.position = crc_offset + RECORD_CRC_BYTES as u64;
        self.emitted_body_bytes = self
            .emitted_body_bytes
            .checked_add(wire_bytes)
            .ok_or_else(|| corrupt("sparse run iteration bytes overflow"))?;
        self.emitted_records += 1;
        if self.emitted_body_bytes > self.summary.body_bytes {
            return Err(corrupt("sparse run iteration crossed its body"));
        }
        Ok(Some(record))
    }

    fn read_body_array<const N: usize>(&mut self, offset: u64) -> Result<[u8; N]> {
        let mut bytes = [0_u8; N];
        self.read_body_exact(offset, &mut bytes)?;
        Ok(bytes)
    }

    fn read_body_vec(&mut self, offset: u64, length: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| limit("sparse run record allocation failed"))?;
        bytes.resize(length, 0);
        self.read_body_exact(offset, &mut bytes)?;
        Ok(bytes)
    }

    fn read_body_exact(&mut self, mut offset: u64, mut output: &mut [u8]) -> Result<()> {
        let body_start = HEADER_BYTES as u64;
        let body_end = body_start
            .checked_add(self.summary.body_bytes)
            .ok_or_else(|| corrupt("sparse run body boundary overflows"))?;
        let request_end = offset
            .checked_add(output.len() as u64)
            .ok_or_else(|| corrupt("sparse run read boundary overflows"))?;
        if offset < body_start || request_end > body_end {
            return Err(corrupt("sparse run record crosses its body"));
        }
        while !output.is_empty() {
            let window_end = self
                .window_start
                .checked_add(self.window_length as u64)
                .ok_or_else(|| corrupt("sparse run read window overflows"))?;
            if offset < self.window_start || offset >= window_end {
                self.refill_window(offset, body_end)?;
            }
            let window_offset = usize::try_from(offset - self.window_start)
                .map_err(|_| corrupt("sparse run read offset exceeds this architecture"))?;
            let available = self.window_length.saturating_sub(window_offset);
            if available == 0 {
                return Err(corrupt("sparse run read window made no progress"));
            }
            let copied = available.min(output.len());
            output[..copied].copy_from_slice(&self.window[window_offset..window_offset + copied]);
            offset = offset
                .checked_add(copied as u64)
                .ok_or_else(|| corrupt("sparse run read position overflows"))?;
            output = &mut output[copied..];
        }
        Ok(())
    }

    fn refill_window(&mut self, offset: u64, body_end: u64) -> Result<()> {
        let remaining = body_end
            .checked_sub(offset)
            .ok_or_else(|| corrupt("sparse run read window starts past its body"))?;
        let length = self.window.len().min(
            usize::try_from(remaining)
                .map_err(|_| corrupt("sparse run remaining bytes exceed this architecture"))?,
        );
        if length == 0 {
            return Err(corrupt("sparse run read window reached an unexpected EOF"));
        }
        self.source
            .read_exact_at(offset, &mut self.window[..length])
            .map_err(io_error)?;
        self.window_start = offset;
        self.window_length = length;
        Ok(())
    }

    fn finish_integrity(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        if self.emitted_body_bytes != self.summary.body_bytes
            || self.position != (HEADER_BYTES as u64 + self.summary.body_bytes)
            || self.first_key_digest != Some(self.summary.first_key_digest)
            || self.last_key_digest != Some(self.summary.last_key_digest)
            || *self.body_digest.clone().finalize().as_bytes() != self.summary.body_digest
        {
            return Err(corrupt("sparse run body integrity mismatch"));
        }
        Ok(())
    }
}

pub(crate) fn maximum_record_payload(spec: RunSpec) -> Result<u64> {
    let strings = u64::from(spec.maximum_tenant_bytes)
        .checked_add(u64::from(spec.maximum_resource_id_bytes))
        .ok_or_else(|| limit("sparse run string bound overflows"))?;
    strings
        .checked_add(1 + 4 + 4 + 8 + 4 + 64)
        .ok_or_else(|| limit("sparse run record bound overflows"))
}

pub(crate) fn maximum_run_bytes(spec: RunSpec, records: u64) -> Result<u64> {
    maximum_record_payload(spec)?
        .checked_add(8)
        .and_then(|record| record.checked_mul(records))
        .and_then(|body| body.checked_add((HEADER_BYTES + FOOTER_BYTES) as u64))
        .ok_or_else(|| limit("sparse run byte bound overflows"))
}

fn validate_record(spec: RunSpec, record: &RunRecord) -> Result<()> {
    let (tenant, resource) = match &record.key {
        RunKey::Document(key) => (&key.tenant, &key.resource_id),
        RunKey::Posting(key, resource) => (&key.tenant, resource),
    };
    if tenant.as_str().len() > spec.maximum_tenant_bytes as usize
        || resource.as_str().len() > spec.maximum_resource_id_bytes as usize
    {
        return Err(limit("sparse run key exceeds its specification"));
    }
    match (&record.key, &record.value) {
        (
            RunKey::Document(_),
            RunValue::Document {
                source_commit,
                sparse_entry_count: _,
                sparse_digest,
            },
        ) => {
            if *source_commit > spec.snapshot
                || sparse_digest.algorithm != "blake3"
                || sparse_digest.value.len() != 64
                || !sparse_digest
                    .value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(corrupt("sparse run document value is invalid"));
            }
        }
        (RunKey::Posting(_, resource), RunValue::Posting(posting)) => {
            if resource != &posting.resource_id
                || posting.source_commit > spec.snapshot
                || !posting.weight.is_finite()
                || posting.weight <= 0.0
            {
                return Err(corrupt("sparse run posting value is invalid"));
            }
        }
        _ => return Err(corrupt("sparse run key and value tags disagree")),
    }
    Ok(())
}

fn encode_record_payload(record: &RunRecord) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    match (&record.key, &record.value) {
        (
            RunKey::Document(key),
            RunValue::Document {
                source_commit,
                sparse_entry_count,
                sparse_digest,
            },
        ) => {
            output.push(DOCUMENT_TAG);
            put_string(&mut output, key.tenant.as_str())?;
            put_string(&mut output, key.resource_id.as_str())?;
            output.extend_from_slice(&source_commit.0.to_le_bytes());
            output.extend_from_slice(&sparse_entry_count.to_le_bytes());
            output.extend_from_slice(sparse_digest.value.as_bytes());
        }
        (RunKey::Posting(key, resource), RunValue::Posting(posting)) => {
            output.push(POSTING_TAG);
            put_string(&mut output, key.tenant.as_str())?;
            output.extend_from_slice(&key.term_id.to_le_bytes());
            put_string(&mut output, resource.as_str())?;
            output.extend_from_slice(&posting.source_commit.0.to_le_bytes());
            output.extend_from_slice(&posting.weight.to_bits().to_le_bytes());
        }
        _ => return Err(corrupt("sparse run key and value tags disagree")),
    }
    Ok(output)
}

fn decode_record_payload(bytes: &[u8]) -> Result<RunRecord> {
    let mut cursor = Cursor::new(bytes);
    match cursor.u8()? {
        DOCUMENT_TAG => {
            let tenant = parse_tenant(cursor.string()?)?;
            let resource_id = parse_resource(cursor.string()?)?;
            let source_commit = CommitSeq(cursor.u64()?);
            let sparse_entry_count = cursor.u32()?;
            let digest = cursor.take(64)?;
            let value = std::str::from_utf8(digest)
                .map_err(|_| corrupt("sparse run digest is not UTF-8"))?
                .to_owned();
            cursor.finish()?;
            Ok(RunRecord {
                key: RunKey::Document(SparseDocumentKey {
                    tenant,
                    resource_id,
                }),
                value: RunValue::Document {
                    source_commit,
                    sparse_entry_count,
                    sparse_digest: Digest {
                        algorithm: "blake3".into(),
                        value,
                    },
                },
            })
        }
        POSTING_TAG => {
            let tenant = parse_tenant(cursor.string()?)?;
            let term_id = cursor.u32()?;
            let resource_id = parse_resource(cursor.string()?)?;
            let source_commit = CommitSeq(cursor.u64()?);
            let weight = f32::from_bits(cursor.u32()?);
            cursor.finish()?;
            Ok(RunRecord {
                key: RunKey::Posting(TermKey { tenant, term_id }, resource_id.clone()),
                value: RunValue::Posting(PagedWeightedPosting {
                    resource_id,
                    source_commit,
                    weight,
                }),
            })
        }
        _ => Err(corrupt("sparse run record tag is unknown")),
    }
}

fn digest_key(key: &RunKey) -> Result<[u8; 32]> {
    let mut bytes = Vec::new();
    match key {
        RunKey::Document(key) => {
            bytes.push(DOCUMENT_TAG);
            put_string(&mut bytes, key.tenant.as_str())?;
            put_string(&mut bytes, key.resource_id.as_str())?;
        }
        RunKey::Posting(key, resource) => {
            bytes.push(POSTING_TAG);
            put_string(&mut bytes, key.tenant.as_str())?;
            bytes.extend_from_slice(&key.term_id.to_le_bytes());
            put_string(&mut bytes, resource.as_str())?;
        }
    }
    Ok(*blake3::hash(&bytes).as_bytes())
}

fn encode_header(spec: RunSpec, maximum_records: u64) -> Result<[u8; HEADER_BYTES]> {
    let mut bytes = [0_u8; HEADER_BYTES];
    bytes[..8].copy_from_slice(HEADER_MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&0_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&spec.snapshot.0.to_le_bytes());
    bytes[20..52].copy_from_slice(&spec.config_digest);
    bytes[52..56].copy_from_slice(&spec.maximum_tenant_bytes.to_le_bytes());
    bytes[56..60].copy_from_slice(&spec.maximum_resource_id_bytes.to_le_bytes());
    bytes[60..68].copy_from_slice(&maximum_records.to_le_bytes());
    let crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    bytes[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn decode_header(bytes: &[u8; HEADER_BYTES], spec: RunSpec) -> Result<u64> {
    let crc = u32::from_le_bytes(
        bytes[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4]
            .try_into()
            .unwrap(),
    );
    if &bytes[..8] != HEADER_MAGIC
        || u16::from_le_bytes(bytes[8..10].try_into().unwrap()) != 1
        || u16::from_le_bytes(bytes[10..12].try_into().unwrap()) != 0
        || u64::from_le_bytes(bytes[12..20].try_into().unwrap()) != spec.snapshot.0
        || bytes[20..52] != spec.config_digest
        || u32::from_le_bytes(bytes[52..56].try_into().unwrap()) != spec.maximum_tenant_bytes
        || u32::from_le_bytes(bytes[56..60].try_into().unwrap()) != spec.maximum_resource_id_bytes
        || bytes[68..HEADER_CRC_OFFSET].iter().any(|byte| *byte != 0)
        || bytes[HEADER_CRC_OFFSET + 4..].iter().any(|byte| *byte != 0)
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != crc
    {
        return Err(corrupt("sparse run header identity or CRC is invalid"));
    }
    let maximum_records = u64::from_le_bytes(bytes[60..68].try_into().unwrap());
    if maximum_records == 0 {
        return Err(corrupt("sparse run record declaration is zero"));
    }
    Ok(maximum_records)
}

fn encode_footer(summary: &RunSummary) -> [u8; FOOTER_BYTES] {
    let mut bytes = [0_u8; FOOTER_BYTES];
    bytes[..8].copy_from_slice(FOOTER_MAGIC);
    bytes[8..16].copy_from_slice(&summary.records.to_le_bytes());
    bytes[16..24].copy_from_slice(&summary.body_bytes.to_le_bytes());
    bytes[24..32].copy_from_slice(&summary.file_bytes.to_le_bytes());
    bytes[32..64].copy_from_slice(&summary.first_key_digest);
    bytes[64..96].copy_from_slice(&summary.last_key_digest);
    bytes[96..128].copy_from_slice(&summary.body_digest);
    let crc = checksum::hash(&bytes[..FOOTER_CRC_OFFSET]);
    bytes[FOOTER_CRC_OFFSET..FOOTER_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn decode_footer(bytes: &[u8; FOOTER_BYTES]) -> Result<RunSummary> {
    let crc = u32::from_le_bytes(
        bytes[FOOTER_CRC_OFFSET..FOOTER_CRC_OFFSET + 4]
            .try_into()
            .unwrap(),
    );
    if &bytes[..8] != FOOTER_MAGIC
        || checksum::hash(&bytes[..FOOTER_CRC_OFFSET]) != crc
        || bytes[FOOTER_CRC_OFFSET + 4..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("sparse run footer identity or CRC is invalid"));
    }
    let records = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let body_bytes = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let file_bytes = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let first_key_digest = bytes[32..64].try_into().unwrap();
    let last_key_digest = bytes[64..96].try_into().unwrap();
    let body_digest = bytes[96..128].try_into().unwrap();
    Ok(RunSummary {
        records,
        body_bytes,
        file_bytes,
        first_key_digest,
        last_key_digest,
        body_digest,
    })
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| limit("sparse run string exceeds u32"))?;
    output.extend_from_slice(&length.to_le_bytes());
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn parse_tenant(bytes: &[u8]) -> Result<TenantId> {
    TenantId::parse(std::str::from_utf8(bytes).map_err(|_| corrupt("tenant is not UTF-8"))?)
        .map_err(|_| corrupt("tenant is invalid"))
}

fn parse_resource(bytes: &[u8]) -> Result<ResourceId> {
    ResourceId::parse(std::str::from_utf8(bytes).map_err(|_| corrupt("resource ID is not UTF-8"))?)
        .map_err(|_| corrupt("resource ID is invalid"))
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(io_error)
}

fn read_array<const N: usize>(source: &dyn ArtifactByteSource, offset: u64) -> Result<[u8; N]> {
    let mut bytes = [0_u8; N];
    source.read_exact_at(offset, &mut bytes).map_err(io_error)?;
    Ok(bytes)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("sparse run cursor overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("sparse run record is truncated"))?;
        self.position = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn string(&mut self) -> Result<&'a [u8]> {
        let length = self.u32()? as usize;
        if length == 0 {
            return Err(corrupt("sparse run string is empty"));
        }
        self.take(length)
    }

    fn finish(self) -> Result<()> {
        if self.position != self.bytes.len() {
            Err(corrupt("sparse run record has trailing bytes"))
        } else {
            Ok(())
        }
    }
}

pub(crate) fn compare_records(left: &RunRecord, right: &RunRecord) -> Ordering {
    left.key.cmp(&right.key)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    use super::*;

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::other("offset exceeds this architecture"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::other("range overflow"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    #[derive(Debug)]
    struct CountingBytesSource {
        bytes: Vec<u8>,
        calls: Arc<AtomicU64>,
    }

    impl ArtifactByteSource for CountingBytesSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, AtomicOrdering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::other("offset exceeds this architecture"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::other("range overflow"))?;
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    fn spec() -> RunSpec {
        RunSpec {
            snapshot: CommitSeq(7),
            config_digest: *blake3::hash(b"config").as_bytes(),
            maximum_tenant_bytes: 32,
            maximum_resource_id_bytes: 64,
        }
    }

    fn records() -> Vec<RunRecord> {
        let tenant = TenantId::parse("tenant-a").unwrap();
        let resource_id = ResourceId::parse("claim-001").unwrap();
        vec![
            RunRecord {
                key: RunKey::Document(SparseDocumentKey {
                    tenant: tenant.clone(),
                    resource_id: resource_id.clone(),
                }),
                value: RunValue::Document {
                    source_commit: CommitSeq(5),
                    sparse_entry_count: 1,
                    sparse_digest: Digest::blake3(b"embedding"),
                },
            },
            RunRecord {
                key: RunKey::Posting(
                    TermKey {
                        tenant,
                        term_id: 17,
                    },
                    resource_id.clone(),
                ),
                value: RunValue::Posting(PagedWeightedPosting {
                    resource_id,
                    source_commit: CommitSeq(5),
                    weight: 0.75,
                }),
            },
        ]
    }

    fn encoded_run() -> Vec<u8> {
        let mut emitter = RunEmitter::from_records(spec(), records()).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        assert_eq!(emitter.summary().unwrap().file_bytes, bytes.len() as u64);
        bytes
    }

    #[test]
    fn run_round_trip_validates_full_body() {
        let expected = records();
        let mut reader =
            RunReader::open(Arc::new(BytesSource(encoded_run())), spec(), 4 * 1024).unwrap();
        assert_eq!(reader.next_record().unwrap(), Some(expected[0].clone()));
        assert_eq!(reader.next_record().unwrap(), Some(expected[1].clone()));
        assert_eq!(reader.next_record().unwrap(), None);
        assert_eq!(reader.next_record().unwrap(), None);
    }

    #[test]
    fn run_rejects_header_footer_and_record_corruption() {
        let mut header = encoded_run();
        header[0] ^= 1;
        let error = RunReader::open(Arc::new(BytesSource(header)), spec(), 4 * 1024).unwrap_err();
        assert_eq!(error.code, "PAGED_SPARSE_EXTERNAL_CORRUPT");

        let mut footer = encoded_run();
        let footer_byte = footer.len() - FOOTER_BYTES;
        footer[footer_byte] ^= 1;
        let error = RunReader::open(Arc::new(BytesSource(footer)), spec(), 4 * 1024).unwrap_err();
        assert_eq!(error.code, "PAGED_SPARSE_EXTERNAL_CORRUPT");

        let mut body = encoded_run();
        body[HEADER_BYTES + RECORD_PREFIX_BYTES] ^= 1;
        let mut reader = RunReader::open(Arc::new(BytesSource(body)), spec(), 4 * 1024).unwrap();
        let error = reader.next_record().unwrap_err();
        assert_eq!(error.code, "PAGED_SPARSE_EXTERNAL_CORRUPT");
    }

    #[test]
    fn sequential_window_coalesces_record_reads() {
        let tenant = TenantId::parse("tenant-a").unwrap();
        let records = (0..1_000)
            .map(|ordinal| RunRecord {
                key: RunKey::Document(SparseDocumentKey {
                    tenant: tenant.clone(),
                    resource_id: ResourceId::parse(format!("claim-{ordinal:06}")).unwrap(),
                }),
                value: RunValue::Document {
                    source_commit: CommitSeq(5),
                    sparse_entry_count: 1,
                    sparse_digest: Digest::blake3(b"embedding"),
                },
            })
            .collect::<Vec<_>>();
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let calls = Arc::new(AtomicU64::new(0));
        let source = Arc::new(CountingBytesSource {
            bytes,
            calls: calls.clone(),
        });
        let mut reader = RunReader::open(source, spec(), 4 * 1024).unwrap();
        let mut count = 0;
        while reader.next_record().unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 1_000);
        assert!(calls.load(AtomicOrdering::Relaxed) < 64);
    }
}
