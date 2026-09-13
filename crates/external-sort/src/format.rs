use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_common::checksum;
use cognivium_common::{Deadline, Result, StableError};

use crate::plan::{
    RECORD_OWNER_ENVELOPE_BYTES, RECORD_PREFIX_CRC_BYTES, RUN_FOOTER_BYTES, RUN_HEADER_BYTES,
};
use crate::{SortPlan, corrupt, invalid, io_error, limit};

const HEADER_MAGIC: &[u8; 8] = b"CGXSRUN1";
const FOOTER_MAGIC: &[u8; 8] = b"CGXSEND1";
const HEADER_BYTES: usize = RUN_HEADER_BYTES as usize;
const FOOTER_BYTES: usize = RUN_FOOTER_BYTES as usize;
const HEADER_CRC_OFFSET: usize = HEADER_BYTES - 4;
const FOOTER_CRC_OFFSET: usize = FOOTER_BYTES - 4;

#[derive(Debug, Clone, Copy)]
struct RunIntegrity {
    records: u64,
    body_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    body_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortRecord {
    pub(crate) key: Vec<u8>,
    pub(crate) value: Vec<u8>,
}

impl SortRecord {
    /// Builds a record with exact-capacity owned fields so caller-side spare
    /// capacity cannot escape the sort plan's memory accounting contract.
    pub fn new(key: Vec<u8>, value: Vec<u8>) -> Result<Self> {
        if key.is_empty() {
            return Err(invalid("sort record key must be nonempty"));
        }
        Ok(Self {
            key: key.into_boxed_slice().into_vec(),
            value: value.into_boxed_slice().into_vec(),
        })
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn into_parts(self) -> (Vec<u8>, Vec<u8>) {
        (self.key, self.value)
    }

    pub fn encoded_bytes(&self) -> Result<u64> {
        u64::try_from(self.key.len())
            .ok()
            .and_then(|key| key.checked_add(self.value.len() as u64))
            .and_then(|bytes| bytes.checked_add(RECORD_PREFIX_CRC_BYTES))
            .ok_or_else(|| limit("sort record encoded size overflows"))
    }

    pub(crate) fn owned_memory_bytes(&self) -> Result<usize> {
        self.key
            .capacity()
            .checked_add(self.value.capacity())
            .and_then(|bytes| bytes.checked_add(RECORD_OWNER_ENVELOPE_BYTES as usize))
            .ok_or_else(|| limit("sort record owned memory overflows"))
    }
}

#[derive(Debug)]
pub struct RunWriter<W> {
    inner: W,
    plan: SortPlan,
    expected_records: u64,
    expected_body_bytes: u64,
    written_records: u64,
    written_body_bytes: u64,
    first_key_digest: [u8; 32],
    last_key_digest: [u8; 32],
    previous_key: Option<Vec<u8>>,
    body_digest: blake3::Hasher,
}

impl<W: Write> RunWriter<W> {
    pub fn new(
        mut inner: W,
        plan: SortPlan,
        expected_records: u64,
        expected_body_bytes: u64,
        first_key: &[u8],
        last_key: &[u8],
    ) -> Result<Self> {
        let plan = plan.validate()?;
        if expected_records == 0
            || expected_records > plan.shape.records
            || expected_body_bytes == 0
            || expected_body_bytes > plan.record_encoded_bytes
            || first_key.is_empty()
            || first_key > last_key
            || first_key.len() > plan.shape.maximum_key_bytes as usize
            || last_key.len() > plan.shape.maximum_key_bytes as usize
        {
            return Err(invalid("run writer declaration is outside its sort plan"));
        }
        let first_key_digest = *blake3::hash(first_key).as_bytes();
        let last_key_digest = *blake3::hash(last_key).as_bytes();
        let header = encode_header(
            plan,
            expected_records,
            expected_body_bytes,
            first_key_digest,
            last_key_digest,
        )?;
        inner.write_all(&header).map_err(io_error)?;
        Ok(Self {
            inner,
            plan,
            expected_records,
            expected_body_bytes,
            written_records: 0,
            written_body_bytes: 0,
            first_key_digest,
            last_key_digest,
            previous_key: None,
            body_digest: blake3::Hasher::new(),
        })
    }

    pub fn push(&mut self, record: &SortRecord) -> Result<()> {
        validate_record(self.plan, record)?;
        if self.written_records >= self.expected_records
            || self
                .previous_key
                .as_ref()
                .is_some_and(|previous| previous.as_slice() > record.key.as_slice())
            || (self.written_records == 0
                && blake3::hash(&record.key).as_bytes() != &self.first_key_digest)
        {
            return Err(invalid("run records exceed declaration or are not ordered"));
        }
        let key_len =
            u32::try_from(record.key.len()).map_err(|_| limit("run key length exceeds u32"))?;
        let value_len =
            u32::try_from(record.value.len()).map_err(|_| limit("run value length exceeds u32"))?;
        let mut prefix = [0_u8; 8];
        prefix[..4].copy_from_slice(&key_len.to_le_bytes());
        prefix[4..].copy_from_slice(&value_len.to_le_bytes());
        let mut crc = checksum::Hasher::new();
        crc.update(&prefix);
        crc.update(&record.key);
        crc.update(&record.value);
        let crc = crc.finalize().to_le_bytes();
        for bytes in [
            prefix.as_slice(),
            &record.key,
            &record.value,
            crc.as_slice(),
        ] {
            self.inner.write_all(bytes).map_err(io_error)?;
            self.body_digest.update(bytes);
        }
        self.written_records = self
            .written_records
            .checked_add(1)
            .ok_or_else(|| limit("run record count overflows"))?;
        self.written_body_bytes = self
            .written_body_bytes
            .checked_add(record.encoded_bytes()?)
            .ok_or_else(|| limit("run body byte count overflows"))?;
        if self.written_body_bytes > self.expected_body_bytes {
            return Err(limit("run body exceeds its declaration"));
        }
        self.previous_key = Some(record.key.clone());
        Ok(())
    }

    pub fn finish(mut self) -> Result<W> {
        if self.written_records != self.expected_records
            || self.written_body_bytes != self.expected_body_bytes
            || self
                .previous_key
                .as_deref()
                .map(blake3::hash)
                .map(|digest| *digest.as_bytes())
                != Some(self.last_key_digest)
        {
            return Err(invalid("run writer did not satisfy its declaration"));
        }
        let footer = encode_footer(
            self.written_records,
            self.written_body_bytes,
            self.first_key_digest,
            self.last_key_digest,
            *self.body_digest.finalize().as_bytes(),
        );
        self.inner.write_all(&footer).map_err(io_error)?;
        self.inner.flush().map_err(io_error)?;
        Ok(self.inner)
    }
}

/// Single-pass run writer for spill and merge output. It reserves the fixed
/// header, streams the body, appends the footer, then backfills the header.
#[derive(Debug)]
pub struct StreamingRunWriter<W> {
    inner: W,
    plan: SortPlan,
    records: u64,
    body_bytes: u64,
    first_key_digest: Option<[u8; 32]>,
    last_key_digest: Option<[u8; 32]>,
    previous_key: Option<Vec<u8>>,
    body_digest: blake3::Hasher,
}

impl<W: Write + Seek> StreamingRunWriter<W> {
    pub fn new(mut inner: W, plan: SortPlan) -> Result<Self> {
        let plan = plan.validate()?;
        inner.write_all(&[0_u8; HEADER_BYTES]).map_err(io_error)?;
        Ok(Self {
            inner,
            plan,
            records: 0,
            body_bytes: 0,
            first_key_digest: None,
            last_key_digest: None,
            previous_key: None,
            body_digest: blake3::Hasher::new(),
        })
    }

    pub fn push(&mut self, record: &SortRecord) -> Result<()> {
        validate_record(self.plan, record)?;
        if self.records >= self.plan.shape.records
            || self
                .previous_key
                .as_ref()
                .is_some_and(|previous| previous.as_slice() > record.key.as_slice())
        {
            return Err(invalid("streaming run exceeds its plan or is unordered"));
        }
        let key_len =
            u32::try_from(record.key.len()).map_err(|_| limit("run key length exceeds u32"))?;
        let value_len =
            u32::try_from(record.value.len()).map_err(|_| limit("run value length exceeds u32"))?;
        let mut prefix = [0_u8; 8];
        prefix[..4].copy_from_slice(&key_len.to_le_bytes());
        prefix[4..].copy_from_slice(&value_len.to_le_bytes());
        let mut crc = checksum::Hasher::new();
        crc.update(&prefix);
        crc.update(&record.key);
        crc.update(&record.value);
        let crc = crc.finalize().to_le_bytes();
        for bytes in [
            prefix.as_slice(),
            &record.key,
            &record.value,
            crc.as_slice(),
        ] {
            self.inner.write_all(bytes).map_err(io_error)?;
            self.body_digest.update(bytes);
        }
        let key_digest = *blake3::hash(&record.key).as_bytes();
        self.first_key_digest.get_or_insert(key_digest);
        self.last_key_digest = Some(key_digest);
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("streaming run record count overflows"))?;
        self.body_bytes = self
            .body_bytes
            .checked_add(record.encoded_bytes()?)
            .ok_or_else(|| limit("streaming run body bytes overflow"))?;
        if self.body_bytes > self.plan.record_encoded_bytes {
            return Err(limit("streaming run body exceeds its plan"));
        }
        self.previous_key = Some(record.key.clone());
        Ok(())
    }

    pub fn finish(mut self) -> Result<(W, u64, u64)> {
        let first = self
            .first_key_digest
            .ok_or_else(|| invalid("an empty streaming run cannot be published"))?;
        let last = self
            .last_key_digest
            .expect("first and last are set together");
        let footer = encode_footer(
            self.records,
            self.body_bytes,
            first,
            last,
            *self.body_digest.finalize().as_bytes(),
        );
        self.inner.write_all(&footer).map_err(io_error)?;
        self.inner.flush().map_err(io_error)?;
        self.inner.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let header = encode_header(self.plan, self.records, self.body_bytes, first, last)?;
        self.inner.write_all(&header).map_err(io_error)?;
        self.inner.flush().map_err(io_error)?;
        self.inner.seek(SeekFrom::End(0)).map_err(io_error)?;
        Ok((self.inner, self.records, self.body_bytes))
    }
}

#[derive(Debug)]
pub struct RunReader<R> {
    inner: R,
    plan: SortPlan,
    records: u64,
    body_bytes: u64,
    emitted_records: u64,
    emitted_body_bytes: u64,
}

impl<R: Read + Seek> RunReader<R> {
    pub fn open(inner: R, plan: SortPlan) -> Result<Self> {
        Self::open_with_deadline(inner, plan, None)
    }

    pub fn open_with_deadline(
        mut inner: R,
        plan: SortPlan,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let plan = plan.validate()?;
        let length = inner.seek(SeekFrom::End(0)).map_err(io_error)?;
        if length < RUN_HEADER_BYTES + RUN_FOOTER_BYTES {
            return Err(corrupt("run is shorter than its fixed framing"));
        }
        inner.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut header = [0_u8; HEADER_BYTES];
        inner.read_exact(&mut header).map_err(io_error)?;
        let (records, body_bytes, first, last) = decode_header(&header, plan)?;
        let expected_length = RUN_HEADER_BYTES
            .checked_add(body_bytes)
            .and_then(|bytes| bytes.checked_add(RUN_FOOTER_BYTES))
            .ok_or_else(|| corrupt("run file length overflows"))?;
        if length != expected_length {
            return Err(corrupt("run length disagrees with its header"));
        }
        inner
            .seek(SeekFrom::Start(RUN_HEADER_BYTES + body_bytes))
            .map_err(io_error)?;
        let mut footer = [0_u8; FOOTER_BYTES];
        inner.read_exact(&mut footer).map_err(io_error)?;
        let (body_digest, first_digest, last_digest) =
            decode_footer(&footer, records, body_bytes, first, last)?;
        verify_body(
            &mut inner,
            plan,
            RunIntegrity {
                records,
                body_bytes,
                first_key_digest: first_digest,
                last_key_digest: last_digest,
                body_digest,
            },
            deadline,
        )?;
        inner
            .seek(SeekFrom::Start(RUN_HEADER_BYTES))
            .map_err(io_error)?;
        Ok(Self {
            inner,
            plan,
            records,
            body_bytes,
            emitted_records: 0,
            emitted_body_bytes: 0,
        })
    }

    pub fn record_count(&self) -> u64 {
        self.records
    }

    pub fn next_record(&mut self) -> Result<Option<SortRecord>> {
        if self.emitted_records == self.records {
            if self.emitted_body_bytes != self.body_bytes {
                return Err(corrupt("run iteration ended at the wrong body offset"));
            }
            return Ok(None);
        }
        let (record, encoded) = read_record(&mut self.inner, self.plan)?;
        self.emitted_records += 1;
        self.emitted_body_bytes = self
            .emitted_body_bytes
            .checked_add(encoded)
            .ok_or_else(|| corrupt("run iteration byte count overflows"))?;
        if self.emitted_body_bytes > self.body_bytes {
            return Err(corrupt("run iteration crossed the declared body"));
        }
        Ok(Some(record))
    }

    pub fn into_inner(self) -> R {
        self.inner
    }
}

fn encode_header(
    plan: SortPlan,
    records: u64,
    body_bytes: u64,
    first: [u8; 32],
    last: [u8; 32],
) -> Result<[u8; HEADER_BYTES]> {
    let mut bytes = [0_u8; HEADER_BYTES];
    bytes[..8].copy_from_slice(HEADER_MAGIC);
    bytes[8..10].copy_from_slice(&plan.format_major.to_le_bytes());
    bytes[10..12].copy_from_slice(&plan.format_minor.to_le_bytes());
    bytes[12..16].copy_from_slice(&0_u32.to_le_bytes());
    bytes[16..48].copy_from_slice(&plan.digest_bytes()?);
    bytes[48..56].copy_from_slice(&records.to_le_bytes());
    bytes[56..64].copy_from_slice(&body_bytes.to_le_bytes());
    // Bind both fences compactly in the header; full values are in the footer.
    bytes[64..70].copy_from_slice(&first[..6]);
    bytes[70..76].copy_from_slice(&last[..6]);
    let crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    bytes[HEADER_CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn decode_header(
    bytes: &[u8; HEADER_BYTES],
    plan: SortPlan,
) -> Result<(u64, u64, [u8; 6], [u8; 6])> {
    if &bytes[..8] != HEADER_MAGIC
        || u16_at(bytes, 8)? != plan.format_major
        || u16_at(bytes, 10)? != plan.format_minor
        || u32_at(bytes, 12)? != 0
        || bytes[16..48] != plan.digest_bytes()?
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != u32_at(bytes, HEADER_CRC_OFFSET)?
    {
        return Err(corrupt(
            "run header identity, flags, plan or CRC is invalid",
        ));
    }
    let records = u64_at(bytes, 48)?;
    let body_bytes = u64_at(bytes, 56)?;
    if records == 0
        || records > plan.shape.records
        || body_bytes == 0
        || body_bytes > plan.record_encoded_bytes
    {
        return Err(corrupt("run header counts exceed the sort plan"));
    }
    let mut first = [0_u8; 6];
    let mut last = [0_u8; 6];
    first.copy_from_slice(&bytes[64..70]);
    last.copy_from_slice(&bytes[70..76]);
    Ok((records, body_bytes, first, last))
}

fn encode_footer(
    records: u64,
    body_bytes: u64,
    first: [u8; 32],
    last: [u8; 32],
    body_digest: [u8; 32],
) -> [u8; FOOTER_BYTES] {
    let mut bytes = [0_u8; FOOTER_BYTES];
    bytes[..8].copy_from_slice(FOOTER_MAGIC);
    bytes[8..16].copy_from_slice(&body_bytes.to_le_bytes());
    bytes[16..24].copy_from_slice(&records.to_le_bytes());
    bytes[24..56].copy_from_slice(&first);
    bytes[56..88].copy_from_slice(&last);
    bytes[88..120].copy_from_slice(&body_digest);
    let crc = checksum::hash(&bytes[..FOOTER_CRC_OFFSET]);
    bytes[FOOTER_CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn decode_footer(
    bytes: &[u8; FOOTER_BYTES],
    records: u64,
    body_bytes: u64,
    first_prefix: [u8; 6],
    last_prefix: [u8; 6],
) -> Result<([u8; 32], [u8; 32], [u8; 32])> {
    if &bytes[..8] != FOOTER_MAGIC
        || u64_at(bytes, 8)? != body_bytes
        || u64_at(bytes, 16)? != records
        || bytes[24..30] != first_prefix
        || bytes[56..62] != last_prefix
        || bytes[120..124] != [0; 4]
        || checksum::hash(&bytes[..FOOTER_CRC_OFFSET]) != u32_at(bytes, FOOTER_CRC_OFFSET)?
    {
        return Err(corrupt(
            "run footer identity, counts, fences or CRC is invalid",
        ));
    }
    let mut digest = [0_u8; 32];
    digest.copy_from_slice(&bytes[88..120]);
    let mut first = [0_u8; 32];
    first.copy_from_slice(&bytes[24..56]);
    let mut last = [0_u8; 32];
    last.copy_from_slice(&bytes[56..88]);
    Ok((digest, first, last))
}

fn verify_body<R: Read + Seek>(
    inner: &mut R,
    plan: SortPlan,
    integrity: RunIntegrity,
    deadline: Option<Deadline>,
) -> Result<()> {
    inner
        .seek(SeekFrom::Start(RUN_HEADER_BYTES))
        .map_err(io_error)?;
    let mut digest = blake3::Hasher::new();
    let mut consumed = 0_u64;
    let mut previous: Option<Vec<u8>> = None;
    let mut first = None;
    let mut last = None;
    for _ in 0..integrity.records {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let (record, encoded, exact) = read_record_bytes(inner, plan)?;
        consumed = consumed
            .checked_add(encoded)
            .ok_or_else(|| corrupt("run verification byte count overflows"))?;
        if consumed > integrity.body_bytes
            || previous
                .as_ref()
                .is_some_and(|key| key.as_slice() > record.key.as_slice())
        {
            return Err(corrupt(
                "run records are unordered or cross the body boundary",
            ));
        }
        digest.update(&exact);
        first.get_or_insert_with(|| *blake3::hash(&record.key).as_bytes());
        last = Some(*blake3::hash(&record.key).as_bytes());
        previous = Some(record.key);
    }
    if consumed != integrity.body_bytes
        || digest.finalize().as_bytes() != &integrity.body_digest
        || first != Some(integrity.first_key_digest)
        || last != Some(integrity.last_key_digest)
    {
        return Err(corrupt("run body count, digest or fences are invalid"));
    }
    Ok(())
}

fn read_record<R: Read>(inner: &mut R, plan: SortPlan) -> Result<(SortRecord, u64)> {
    let (record, encoded, _) = read_record_bytes(inner, plan)?;
    Ok((record, encoded))
}

fn read_record_bytes<R: Read>(inner: &mut R, plan: SortPlan) -> Result<(SortRecord, u64, Vec<u8>)> {
    let mut prefix = [0_u8; 8];
    inner.read_exact(&mut prefix).map_err(io_error)?;
    let key_len = u32_at(&prefix, 0)? as usize;
    let value_len = u32_at(&prefix, 4)? as usize;
    if key_len == 0
        || key_len > plan.shape.maximum_key_bytes as usize
        || value_len > plan.shape.maximum_value_bytes as usize
    {
        return Err(corrupt("run record lengths exceed the sort plan"));
    }
    let payload_len = key_len
        .checked_add(value_len)
        .ok_or_else(|| corrupt("run record payload length overflows"))?;
    let exact_len = payload_len
        .checked_add(RECORD_PREFIX_CRC_BYTES as usize)
        .ok_or_else(|| corrupt("run record encoded length overflows"))?;
    let mut exact = Vec::new();
    exact
        .try_reserve_exact(exact_len)
        .map_err(|_| limit("run record allocation failed"))?;
    exact.extend_from_slice(&prefix);
    exact.resize(8 + payload_len + 4, 0);
    inner.read_exact(&mut exact[8..]).map_err(io_error)?;
    let crc_offset = 8 + payload_len;
    if checksum::hash(&exact[..crc_offset]) != u32_at(&exact, crc_offset)? {
        return Err(corrupt("run record CRC is invalid"));
    }
    let key = exact[8..8 + key_len].to_vec();
    let value = exact[8 + key_len..crc_offset].to_vec();
    Ok((SortRecord { key, value }, exact_len as u64, exact))
}

fn validate_record(plan: SortPlan, record: &SortRecord) -> Result<()> {
    if record.key.is_empty()
        || record.key.len() > plan.shape.maximum_key_bytes as usize
        || record.value.len() > plan.shape.maximum_value_bytes as usize
        || record.encoded_bytes()? > plan.record_encoded_bytes
    {
        return Err(invalid("sort record exceeds its frozen plan"));
    }
    Ok(())
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    let value = bytes
        .get(offset..offset + 2)
        .ok_or_else(|| corrupt("run u16 is truncated"))?;
    Ok(u16::from_le_bytes(value.try_into().map_err(array_error)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    let value = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| corrupt("run u32 is truncated"))?;
    Ok(u32::from_le_bytes(value.try_into().map_err(array_error)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    let value = bytes
        .get(offset..offset + 8)
        .ok_or_else(|| corrupt("run u64 is truncated"))?;
    Ok(u64::from_le_bytes(value.try_into().map_err(array_error)?))
}

fn array_error(_error: std::array::TryFromSliceError) -> StableError {
    corrupt("run integer has the wrong width")
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::{DuplicatePolicy, SortPolicy, SourceShape};

    #[test]
    fn public_record_constructor_normalizes_owned_capacity() {
        let mut key = Vec::with_capacity(4096);
        key.extend_from_slice(b"key");
        let mut value = Vec::with_capacity(8192);
        value.extend_from_slice(b"value");
        let record = SortRecord::new(key, value).unwrap();
        assert_eq!(record.key(), b"key");
        assert_eq!(record.value(), b"value");
        assert_eq!(record.key.capacity(), record.key.len());
        assert_eq!(record.value.capacity(), record.value.len());
        assert_eq!(record.into_parts(), (b"key".to_vec(), b"value".to_vec()));
        assert_eq!(
            SortRecord::new(Vec::new(), Vec::new()).unwrap_err().code,
            "EXTERNAL_SORT_INVALID"
        );
    }

    fn records() -> Vec<SortRecord> {
        vec![
            SortRecord {
                key: b"a".to_vec(),
                value: b"one".to_vec(),
            },
            SortRecord {
                key: b"b".to_vec(),
                value: vec![7; 257],
            },
            SortRecord {
                key: b"z".to_vec(),
                value: Vec::new(),
            },
        ]
    }

    fn plan(records: &[SortRecord]) -> SortPlan {
        let shape = SourceShape {
            records: records.len() as u64,
            key_bytes: records.iter().map(|record| record.key.len() as u64).sum(),
            value_bytes: records.iter().map(|record| record.value.len() as u64).sum(),
            maximum_key_bytes: records
                .iter()
                .map(|record| record.key.len() as u32)
                .max()
                .unwrap_or(0),
            maximum_value_bytes: records
                .iter()
                .map(|record| record.value.len() as u32)
                .max()
                .unwrap_or(0),
        };
        SortPlan::build(
            shape,
            SortPolicy {
                duplicate_policy: DuplicatePolicy::Identical,
                ..SortPolicy::default()
            },
        )
        .unwrap()
    }

    fn encode(records: &[SortRecord], plan: SortPlan) -> Vec<u8> {
        let body = records
            .iter()
            .map(SortRecord::encoded_bytes)
            .sum::<Result<u64>>()
            .unwrap();
        let mut writer = RunWriter::new(
            Vec::new(),
            plan,
            records.len() as u64,
            body,
            &records[0].key,
            &records.last().unwrap().key,
        )
        .unwrap();
        for record in records {
            writer.push(record).unwrap();
        }
        writer.finish().unwrap()
    }

    #[test]
    fn run_round_trip_is_deterministic_and_framed() {
        let records = records();
        let plan = plan(&records);
        let first = encode(&records, plan);
        assert_eq!(first, encode(&records, plan));
        assert_eq!(
            blake3::hash(&first).to_hex().to_string(),
            "e1bc78793750571ec7d12cb6f98075cb5d5126fdab905d045a46bd749f40a71b"
        );
        assert_eq!(first.len() as u64, plan.maximum_final_bytes);
        let mut reader = RunReader::open(Cursor::new(first), plan).unwrap();
        assert_eq!(reader.record_count(), 3);
        let mut actual = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            actual.push(record);
        }
        assert_eq!(actual, records);

        let cursor = Cursor::new(Vec::new());
        let mut streaming = StreamingRunWriter::new(cursor, plan).unwrap();
        for record in &records {
            streaming.push(record).unwrap();
        }
        let (cursor, count, body_bytes) = streaming.finish().unwrap();
        assert_eq!(count, records.len() as u64);
        assert_eq!(body_bytes, plan.record_encoded_bytes);
        assert_eq!(cursor.into_inner(), encode(&records, plan));
    }

    #[test]
    fn every_integrity_layer_fails_before_records_are_returned() {
        let records = records();
        let plan = plan(&records);
        let valid = encode(&records, plan);
        let cases = [0, 12, 40, HEADER_BYTES, HEADER_BYTES + 8, valid.len() - 9];
        for offset in cases {
            let mut damaged = valid.clone();
            damaged[offset] ^= 0x5a;
            assert!(RunReader::open(Cursor::new(damaged), plan).is_err());
        }
        assert!(RunReader::open(Cursor::new(&valid[..valid.len() - 1]), plan).is_err());
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(RunReader::open(Cursor::new(trailing), plan).is_err());
    }

    #[test]
    fn writer_rejects_order_shape_and_incomplete_declarations() {
        let mut records = records();
        let plan = plan(&records);
        records.swap(0, 1);
        let body = records
            .iter()
            .map(SortRecord::encoded_bytes)
            .sum::<Result<u64>>()
            .unwrap();
        let mut writer =
            RunWriter::new(Vec::new(), plan, records.len() as u64, body, b"b", b"z").unwrap();
        writer.push(&records[0]).unwrap();
        assert!(writer.push(&records[1]).is_err());

        let writer = RunWriter::new(Vec::new(), plan, 3, body, b"a", b"z").unwrap();
        assert!(writer.finish().is_err());
    }
}
